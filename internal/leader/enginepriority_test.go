package leader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/scheduler"
	"github.com/opod-io/opod-core/internal/store"
)

// T33.3: with routing.engineScheduling "priority" each request reaches the
// engine with its class as `priority` (critical -1, standard 0, sheddable 1),
// over whatever the caller sent; with "fcfs" the leader adds nothing.
func TestTheClassReachesTheEngineAsPriority(t *testing.T) {
	for _, mode := range []string{"priority", "fcfs"} {
		t.Run(mode, func(t *testing.T) {
			var mu sync.Mutex
			got := map[string]any{}
			worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var b map[string]any
				_ = json.NewDecoder(r.Body).Decode(&b)
				mu.Lock()
				if msgs, ok := b["messages"].([]any); ok && len(msgs) > 0 {
					got[msgs[0].(map[string]any)["content"].(string)] = b["priority"]
				}
				mu.Unlock()
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
			}))
			defer worker.Close()
			ctx := context.Background()
			st, err := store.OpenSQLite(":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			if err := st.Nodes().Upsert(ctx, store.Node{ID: "w1", Hostname: "w1", Address: strings.TrimPrefix(worker.URL, "http://"), WorkerToken: "tok",
				State: store.NodeStateReady, LastHeartbeat: time.Now(), HardwareJSON: `{"Engine":"vllm"}`}); err != nil {
				t.Fatal(err)
			}
			if err := st.Placements().Upsert(ctx, store.Placement{NodeID: "w1", ModelID: "qwen", Status: "ready", LastSeen: time.Now()}); err != nil {
				t.Fatal(err)
			}
			cfg := config.Default()
			cfg.Listen = ":0"
			cfg.Auth.AdminToken = "endpoint-admin-token"
			log := slog.New(slog.NewTextHandler(io.Discard, nil))
			srv := NewServer(cfg, st, &stubLeaderEngine{}, nil, log, scheduler.New(st, nil, log, ""))
			srv.plan.modelID, srv.plan.present = "qwen", true
			hash := func(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }
			keys := map[string]string{"critical": "sk-test-c", "standard": "sk-test-s", "sheddable": "sk-test-b"}
			var snap []SnapshotKey
			for class, plain := range keys {
				snap = append(snap, SnapshotKey{ID: class, Name: class, Hash: hash(plain), Team: "t", Class: class})
			}
			if err := srv.applyAuthSnapshot(ctx, &AuthSnapshot{Revision: "a1", RequireKeys: true, Keys: snap}); err != nil {
				t.Fatal(err)
			}
			srv.applyPolicySnapshot(&PolicySnapshot{Revision: "p1", Routing: PolicyRouting{EngineScheduling: mode},
				Admission: PolicyAdmission{Classes: []PolicyAdmissionClass{{Name: "critical"}, {Name: "standard"}, {Name: "sheddable"}}}})
			ts := httptest.NewServer(srv.routes())
			defer ts.Close()
			for class, plain := range keys {
				req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions",
					bytes.NewBufferString(`{"model":"qwen","priority":-100,"messages":[{"role":"user","content":"`+class+`"}]}`))
				req.Header.Set("Authorization", "Bearer "+plain)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				b, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("%s: %d %s", class, resp.StatusCode, b)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			want := map[string]any{"critical": float64(-1), "standard": float64(0), "sheddable": float64(1)}
			for class := range keys {
				if mode == "priority" && got[class] != want[class] {
					t.Errorf("%s: priority %v, want %v (the caller's -100 never passes)", class, got[class], want[class])
				}
				if mode == "fcfs" && got[class] != float64(-100) {
					t.Errorf("fcfs: the leader leaves the body alone, got %v", got[class])
				}
			}
		})
	}
}
