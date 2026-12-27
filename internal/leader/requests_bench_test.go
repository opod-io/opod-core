package leader

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/models"
	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/pkg/adminapi"
	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// BenchmarkLeaderRequests is how many chats one leader carries by the number
// of workers behind it: whole requests over HTTP — the key check, admission,
// the pick, the dispatch and the answer — against workers that answer at once,
// while every worker heartbeats on its 5 s tick. The client and the fake
// worker share this machine's CPUs with the leader, so the figure is a floor
// for the leader, and the shape over the worker counts is what to read.
//
//	go test ./internal/leader -run '^$' -bench LeaderRequests -benchtime 5s
func BenchmarkLeaderRequests(b *testing.B) {
	for _, n := range []int{1, 8, 64, 500, 2000} {
		b.Run(fmt.Sprintf("workers=%d", n), func(b *testing.B) { benchRequests(b, n, 0, false) })
	}
	// Prompts of 24 KiB, all but the last line shared with other requests, under
	// a policy that turns every routing signal on.
	for _, n := range []int{8, 64, 500, 2000} {
		b.Run(fmt.Sprintf("long/workers=%d", n), func(b *testing.B) { benchRequests(b, n, 0, true) })
	}
	// The same 64 machines as 16 gangs of four parts.
	b.Run("gangs=16x4", func(b *testing.B) { benchRequests(b, 64, 4, false) })
}

// benchRequests drives chats through a leader with n workers; parts > 0 makes
// them gangs of that many parts instead of whole-model workers. long sends long
// prompts to workers that report their cache blocks.
func benchRequests(b *testing.B, n, parts int, long bool) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	worker := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == nodeapi.PathTokenize {
			var req nodeapi.TokenizeRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			_ = json.NewEncoder(w).Encode(nodeapi.TokenizeResponse{Tokens: benchTokens(req.Messages)})
			return
		}
		if r.URL.Path == nodeapi.PathLoad {
			_ = json.NewEncoder(w).Encode(nodeapi.EngineLoad{KVUsedPct: 20})
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	})}
	defer worker.Close()
	var dialled atomic.Int64
	worker.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			dialled.Add(1)
		}
	}
	listen := func() string { // every worker has its own address
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			b.Fatal(err)
		}
		go func() { _ = worker.Serve(l) }()
		return l.Addr().String()
	}

	cfg := config.Default()
	cfg.Listen = ":0"
	cfg.Auth.RequireKeys = true
	st, err := store.OpenSQLite(":memory:") // a managed leader's store
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	key, rec, err := auth.Generate("bench", "user", "")
	if err != nil {
		b.Fatal(err)
	}
	if err := st.APIKeys().Create(ctx, rec); err != nil {
		b.Fatal(err)
	}
	srv := NewServer(cfg, st, &stubLeaderEngine{}, []models.Entry{}, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	systems := []string{"hi"}
	if long {
		srv.applyPolicySnapshot(&PolicySnapshot{Revision: "bench", Routing: adminapi.PolicyRouting{KVWeight: 1, KVSaturationPct: 95,
			PrefixAffinity: true, PrefixBlockWeight: 0.1, TokenWeight: 1, SlowFactor: 3}})
		systems = nil
		for i := range 64 {
			systems = append(systems, strings.Repeat(fmt.Sprintf("system prompt %02d. ", i), 24<<10/18))
		}
	}
	beats := make([]HeartbeatRequest, n)
	for i := range beats {
		id, addr := fmt.Sprintf("w%04d", i), listen()
		beats[i] = HeartbeatRequest{ID: id, LoadedModels: []string{"m"}, Slots: 1 << 20}
		if parts > 0 {
			beats[i].LoadedModels = []string{}
			role := "rpc"
			if i%parts == 0 {
				role = "coordinator"
			}
			if err := st.Shards().Create(ctx, store.Shard{ID: id, ModelID: "m", GangID: fmt.Sprintf("g%d", i/parts), Role: role,
				NodeID: id, Address: addr, Status: "ready", CreatedAt: time.Now(), LastSeen: time.Now()}); err != nil {
				b.Fatal(err)
			}
		}
		if _, err := srv.RegisterNode(ctx, RegisterRequest{ID: id, Hostname: id, Address: addr}, Caller{Admin: true}, "tok"); err != nil {
			b.Fatal(err)
		}
		if long {
			held := benchTokens([]nodeapi.TokenizeMessage{{Content: systems[i%len(systems)]}})
			beats[i].Load = &nodeapi.EngineLoad{KVUsedPct: float64(i % 50)}
			beats[i].KVBlocks = &nodeapi.KVBlocks{Seq: 1, BlockSize: 16, Stored: nodeapi.BlockHashes("", held, 16)}
		}
		if err := srv.HeartbeatNode(ctx, beats[i], Caller{Admin: true}); err != nil {
			b.Fatal(err)
		}
		beats[i].KVBlocks = nil // said once
	}
	srv.StartLoadPuller(ctx)
	ts := httptest.NewServer(srv.routes())
	defer ts.Close()

	var beating sync.WaitGroup
	beating.Add(1)
	go func() {
		defer beating.Done()
		tick := time.NewTicker(5 * time.Second / time.Duration(n))
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				_ = srv.HeartbeatNode(ctx, beats[i%n], Caller{Admin: true})
			}
		}
	}()

	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 1024}}
	var mu sync.Mutex
	var took []time.Duration
	var sent atomic.Int64
	b.SetParallelism(8)
	b.ReportAllocs()
	var before, after syscall.Rusage
	time.Sleep(time.Second) // the first pulls
	dialled.Store(0)
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &before)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var mine []time.Duration
		for pb.Next() {
			i := sent.Add(1)
			body := fmt.Sprintf(`{"model":"m","messages":[{"role":"system","content":%q},{"role":"user","content":"line %d"}]}`, systems[i%int64(len(systems))], i)
			req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+key)
			at := time.Now()
			resp, err := client.Do(req)
			if err != nil {
				b.Error(err)
				return
			}
			answer, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				b.Errorf("%d %s", resp.StatusCode, answer)
				return
			}
			mine = append(mine, time.Since(at))
		}
		mu.Lock()
		took = append(took, mine...)
		mu.Unlock()
	})
	b.StopTimer()
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &after)
	cancel()
	beating.Wait()
	if len(took) > 0 {
		sort.Slice(took, func(i, j int) bool { return took[i] < took[j] })
		b.ReportMetric(float64(len(took))/b.Elapsed().Seconds(), "req/s")
		// What a request costs, client and worker included: unlike the rate it
		// holds on a machine that is busy with something else.
		cpu := time.Duration(after.Utime.Nano() + after.Stime.Nano() - before.Utime.Nano() - before.Stime.Nano())
		b.ReportMetric(float64(dialled.Load())/b.Elapsed().Seconds(), "dials/s")
		b.ReportMetric(float64(cpu.Microseconds())/1000/float64(len(took)), "cpu-ms/req")
		b.ReportMetric(float64(took[len(took)/2].Microseconds())/1000, "p50-ms")
		b.ReportMetric(float64(took[len(took)*99/100].Microseconds())/1000, "p99-ms")
	}
}

// benchTokens is a tokenizer: one token per four bytes.
func benchTokens(ms []nodeapi.TokenizeMessage) (out []int) {
	for _, m := range ms {
		for i := 0; i+4 <= len(m.Content); i += 4 {
			out = append(out, int(binary.BigEndian.Uint32([]byte(m.Content[i:i+4]))))
		}
	}
	return out
}
