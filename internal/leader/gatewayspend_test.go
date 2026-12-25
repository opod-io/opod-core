package leader

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/store"
)

func gwServer(t *testing.T) (*Server, store.Store) {
	t.Helper()
	cfg := config.Default()
	cfg.Listen = ":0"
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return NewServer(cfg, st, &deadEngine{&stubLeaderEngine{}}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), nil), st
}

// T11.1 / ADR-063 — usage is PUSHED to the leader at-least-once, so a
// gateway's retry after a half-written response must not bill twice. The
// dedup key is the id the GATEWAY minted, because only the gateway knows that
// two pushes are the same request.
func TestPushedUsageIsDeduplicatedByTheGatewaysRowID(t *testing.T) {
	srv, _ := gwServer(t)
	push := func(body string) map[string]any {
		t.Helper()
		rec := httptest.NewRecorder()
		srv.pushUsage(rec, httptest.NewRequest(http.MethodPost, "/admin/v1/usage/push", strings.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("push: %d %s", rec.Code, rec.Body.String())
		}
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return out
	}
	rows := `{"gateway":"gw-a","rows":[
	  {"id":"r1","api_key_id":"k1","model":"m","prompt_tokens":10,"completion_tokens":5,"outcome":"ok"},
	  {"id":"r2","api_key_id":"k1","model":"m","prompt_tokens":20,"completion_tokens":5,"outcome":"ok"}]}`

	if got := push(rows); got["accepted"] != float64(2) || got["duplicate"] != float64(0) {
		t.Fatalf("first push takes both rows: %v", got)
	}
	// The same push again — a retry after a response the gateway never saw.
	if got := push(rows); got["accepted"] != float64(0) || got["duplicate"] != float64(2) {
		t.Fatalf("a retry must be recognised, not billed again: %v", got)
	}
	// 40 tokens, once: a retry must not have doubled the record.
	sum := 0
	for _, u := range srv.usage.Records() {
		sum += u.PromptTokens + u.CompletionTokens
	}
	if sum != 40 {
		t.Errorf("tokens recorded = %d, want 40 (a retry doubled the bill)", sum)
	}
	// A row with no id is the caller's own risk, and is taken rather than
	// silently dropped.
	if got := push(`{"gateway":"gw-a","rows":[{"api_key_id":"k1","prompt_tokens":1,"outcome":"ok"}]}`); got["accepted"] != float64(1) {
		t.Errorf("a row with no id is accepted (at-least-once is the caller's choice): %v", got)
	}
}

// T32.47: a door's row keeps its cached tokens, class and operation into the
// leader's queue, so a record served through a door says as much as one the
// leader served itself.
func TestADoorsRowKeepsItsCachedTokensClassAndOperation(t *testing.T) {
	srv, _ := gwServer(t)
	rec := httptest.NewRecorder()
	srv.pushUsage(rec, httptest.NewRequest(http.MethodPost, "/admin/v1/usage/push", strings.NewReader(
		`{"gateway":"gw-a","rows":[{"id":"r1","model":"m","prompt_tokens":900,"cached_tokens":640,"class":"batch","operation":"chat","outcome":"ok"}]}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("push: %d %s", rec.Code, rec.Body.String())
	}
	got := srv.usage.Records()
	if len(got) != 1 || got[0].CachedTokens != 640 || got[0].Class != "batch" || got[0].Operation != "chat" || got[0].Gateway != "gw-a" {
		t.Fatalf("records = %+v", got)
	}
}

// T32.69: a batch whose answer was lost is recorded once however many rows came
// in between. The leader remembered the last 20,000 row ids over all doors, so
// a busy endpoint had forgotten them by the time the retry arrived.
func TestARepeatedBatchIsRecordedOnceHoweverLateItComes(t *testing.T) {
	srv, _ := gwServer(t)
	push := func(gw string, batch int64, ids ...string) (accepted, duplicate float64) {
		t.Helper()
		type row struct {
			ID      string `json:"id"`
			Outcome string `json:"outcome"`
		}
		rows := make([]row, len(ids))
		for i, id := range ids {
			rows[i] = row{ID: id, Outcome: "ok"}
		}
		body, _ := json.Marshal(map[string]any{"gateway": gw, "batch": batch, "rows": rows})
		rec := httptest.NewRecorder()
		srv.pushUsage(rec, httptest.NewRequest(http.MethodPost, "/admin/v1/usage/push", strings.NewReader(string(body))))
		if rec.Code != http.StatusOK {
			t.Fatalf("push: %d %s", rec.Code, rec.Body.String())
		}
		var out map[string]float64
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return out["accepted"], out["duplicate"]
	}
	if a, d := push("gw-a", 7, "a1", "a2"); a != 2 || d != 0 {
		t.Fatalf("first push: accepted %v duplicate %v", a, d)
	}
	for b := range 100 { // 50,000 rows from another door
		ids := make([]string, 500)
		for i := range ids {
			ids[i] = fmt.Sprintf("b%d-%d", b, i)
		}
		push("gw-b", int64(b+1), ids...)
	}
	if a, d := push("gw-a", 7, "a1", "a2"); a != 0 || d != 2 {
		t.Fatalf("the retry: accepted %v duplicate %v, want 0 and 2 — it was billed twice", a, d)
	}
	// Another door's equal number is another batch, and the door's next one is new.
	if a, _ := push("gw-c", 7, "c1"); a != 1 {
		t.Fatal("two doors with the same batch number must not hide each other")
	}
	if a, _ := push("gw-a", 8, "a3"); a != 1 {
		t.Fatal("the door's next batch is taken")
	}
}
