package llamacpp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/opod-io/opod-core/internal/engines"
)

// llama-server refuses a pooled input longer than its micro-batch with a 500
// (server-context.cpp, b12774). The input can never fit, so the driver reports
// the 400 it is, naming the longest input the server takes: one slot's context
// when the micro-batch was rounded up past it (102 slots of 2,048 tokens run a
// micro-batch of 2,142), else the micro-batch. Any other 500 stays a 500 (PLAN
// T24.179).
func TestAPooledInputLongerThanTheMicroBatchIsTheCallers400(t *testing.T) {
	const tooLarge = `{"error":{"code":500,"message":"input (2150 tokens) is too large to process. increase the physical batch size (current batch size: 2142)","type":"server_error"}}`
	const other = `{"error":{"code":500,"message":"the current context does not support logits computation. skipping","type":"server_error"}}`
	for _, tc := range []struct {
		name       string
		body       string
		props      string // /props; "" = the server does not answer it
		wantStatus int
		wantWindow int
	}{
		{"over the micro-batch, rounded past the slot", tooLarge, `{"total_slots":102,"default_generation_settings":{"n_ctx":2048}}`, http.StatusBadRequest, 2048},
		{"over the micro-batch, no /props", tooLarge, "", http.StatusBadRequest, 2142},
		{"another server error", other, "", http.StatusInternalServerError, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/props" {
					if tc.props == "" {
						http.NotFound(w, r)
						return
					}
					_, _ = w.Write([]byte(tc.props))
					return
				}
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			d := New(srv.URL)
			_, rerr := d.Rerank(context.Background(), engines.RerankRequest{Model: "m", Query: "q", Documents: []string{"d"}})
			_, eerr := d.Embed(context.Background(), engines.EmbedRequest{Model: "m", Inputs: []string{"x"}})
			for op, err := range map[string]error{"rerank": rerr, "embed": eerr} {
				var up *engines.UpstreamError
				if !errors.As(err, &up) || up.Status != tc.wantStatus {
					t.Fatalf("%s: got %v, want an upstream error with status %d", op, err, tc.wantStatus)
				}
				if tc.wantStatus != http.StatusBadRequest {
					continue
				}
				var shaped struct {
					Error struct {
						Type    string `json:"type"`
						Message string `json:"message"`
						Tokens  int    `json:"n_prompt_tokens"`
						Window  int    `json:"n_ctx"`
					} `json:"error"`
				}
				if err := json.Unmarshal([]byte(up.Body), &shaped); err != nil {
					t.Fatalf("%s: body %q: %v", op, up.Body, err)
				}
				e := shaped.Error
				if e.Type != "exceed_context_size_error" || e.Tokens != 2150 || e.Window != tc.wantWindow ||
					!strings.Contains(e.Message, fmt.Sprintf("(%d tokens): shorten it", tc.wantWindow)) {
					t.Fatalf("%s: body %+v, want exceed_context_size_error with 2150 tokens against %d", op, e, tc.wantWindow)
				}
				if _, client := engines.ClientStatus(err); !client {
					t.Fatalf("%s: %v is not a client error, so the worker would answer 502", op, err)
				}
			}
		})
	}
}
