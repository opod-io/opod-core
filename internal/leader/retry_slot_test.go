package leader

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/store"
)

// retryLeader is a leader with one worker of `slots` slots that refuses a chat
// saying "bad" and answers any other. It returns the leader's URL and how many
// chats the worker refused.
func retryLeader(t *testing.T, slots int, adm PolicyAdmission) (*Server, string, *atomic.Int64) {
	t.Helper()
	srv := slottedLeader(t, slots, adm)
	refused := new(atomic.Int64)
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "bad") {
			refused.Add(1)
			http.Error(w, `{"error":{"message":"refused by the engine","type":"invalid_request_error"}}`, http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(worker.Close)
	if err := srv.store.Nodes().Upsert(context.Background(), store.Node{ID: "w1", Hostname: "w1", State: "ready",
		Address: strings.TrimPrefix(worker.URL, "http://"), WorkerToken: "wtok", LastHeartbeat: time.Now()}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.routes())
	t.Cleanup(ts.Close)
	return srv, ts.URL, refused
}

// chatWith posts one chat with one retry after backoff ("" = none).
func chatWith(ctx context.Context, url, text, backoff string) (int, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"`+text+`"}]}`))
	if err != nil {
		return 0, "", err
	}
	if backoff != "" {
		req.Header.Set("X-Opod-Num-Retries", "1")
		req.Header.Set("X-Opod-Retry-Backoff-Ms", backoff)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), err
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("never: " + what)
		}
	}
}

type chatAnswer struct {
	code int
	body string
	err  error
}

// The cell's drill (PLAN T10.45, 2026-12-25): more requests wait to retry than
// the worker has slots, its engine idle. They hold no slot, so a chat is served
// at once; each then gets its slot back and its one more try.
func TestRequestsWaitingToRetryHoldNoSlot(t *testing.T) {
	srv, url, refused := retryLeader(t, 1, PolicyAdmission{HoldMs: 60000})
	const n = 4 // the pool lets 1 + frontReady in
	out := make(chan chatAnswer, n)
	for range n {
		go func() {
			code, body, err := chatWith(context.Background(), url, "bad", "1500")
			out <- chatAnswer{code, body, err}
		}()
	}
	eventually(t, "every request refused once and waiting, holding no slot", func() bool { return refused.Load() == n && inUse(srv) == 0 })
	if code, body, err := chatWith(context.Background(), url, "hi", ""); err != nil || code != http.StatusOK {
		t.Fatalf("a chat beside them: %d %s %v", code, body, err)
	}
	if got := refused.Load(); got != n {
		t.Fatalf("the chat waited for a retry: %d refusals, want still %d", got, n)
	}
	for range n {
		if a := <-out; a.err != nil || a.code != http.StatusBadRequest || !strings.Contains(a.body, "refused by the engine") {
			t.Fatalf("a refused request: %+v", a)
		}
	}
	if got := refused.Load(); got != 2*n {
		t.Fatalf("%d tries, want %d", got, 2*n)
	}
	eventually(t, "no slot in use at the end", func() bool { return inUse(srv) == 0 })
}

// A retry that gets no slot: the caller hears the engine's refusal, not the
// gate's, the worker is not asked again, and no slot is lost or given twice —
// also when the caller leaves while it queues for the slot.
func TestARetryThatGetsNoSlot(t *testing.T) {
	for _, leaves := range []bool{false, true} {
		hold := 200
		if leaves {
			hold = 60000
		}
		srv, url, refused := retryLeader(t, 1, PolicyAdmission{HoldMs: hold})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		out := make(chan chatAnswer, 1)
		go func() {
			code, body, err := chatWith(ctx, url, "bad", "300")
			out <- chatAnswer{code, body, err}
		}()
		eventually(t, "refused once and waiting", func() bool { return refused.Load() == 1 && inUse(srv) == 0 })
		// Others take every slot meanwhile.
		rels := []func(){fillReady(t, srv, classStandard, "x"), admitNow(t, srv, classStandard, "x")}
		if leaves {
			waitHeld(t, srv, 1)
			cancel()
		}
		a := <-out
		if !leaves && (a.code != http.StatusBadRequest || !strings.Contains(a.body, "refused by the engine")) {
			t.Fatalf("want the engine's refusal, got %+v", a)
		}
		waitHeld(t, srv, 0)
		if n := inUse(srv); refused.Load() != 1 || n != 1+frontReady {
			t.Fatalf("leaves=%v: %d tries (want 1), %d slots in use (want %d)", leaves, refused.Load(), n, 1+frontReady)
		}
		for _, rel := range rels {
			rel()
		}
		eventually(t, "no slot in use at the end", func() bool { return inUse(srv) == 0 })
	}
}
