package leader

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/models"
	"github.com/opod-io/opod-core/internal/store"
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
		b.Run(fmt.Sprintf("workers=%d", n), func(b *testing.B) { benchRequests(b, n, 0) })
	}
	// The same 64 machines as 16 gangs of four parts.
	b.Run("gangs=16x4", func(b *testing.B) { benchRequests(b, 64, 4) })
}

// benchRequests drives chats through a leader with n workers; parts > 0 makes
// them gangs of that many parts instead of whole-model workers.
func benchRequests(b *testing.B, n, parts int) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	}))
	defer worker.Close()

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
	beats := make([]HeartbeatRequest, n)
	addr := strings.TrimPrefix(worker.URL, "http://")
	for i := range beats {
		id := fmt.Sprintf("w%04d", i)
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
		if err := srv.HeartbeatNode(ctx, beats[i], Caller{Admin: true}); err != nil {
			b.Fatal(err)
		}
	}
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
	b.SetParallelism(8)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var mine []time.Duration
		for pb.Next() {
			req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
			req.Header.Set("Authorization", "Bearer "+key)
			at := time.Now()
			resp, err := client.Do(req)
			if err != nil {
				b.Error(err)
				return
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				b.Errorf("%d %s", resp.StatusCode, body)
				return
			}
			mine = append(mine, time.Since(at))
		}
		mu.Lock()
		took = append(took, mine...)
		mu.Unlock()
	})
	b.StopTimer()
	cancel()
	beating.Wait()
	if len(took) > 0 {
		sort.Slice(took, func(i, j int) bool { return took[i] < took[j] })
		b.ReportMetric(float64(len(took))/b.Elapsed().Seconds(), "req/s")
		b.ReportMetric(float64(took[len(took)/2].Microseconds())/1000, "p50-ms")
		b.ReportMetric(float64(took[len(took)*99/100].Microseconds())/1000, "p99-ms")
	}
}
