package openaicompat

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/opod-io/opod-core/internal/engines"
)

// Chat reads a stream, so it asks for one whatever its caller set. A real
// server answers a request without "stream" with one JSON body, which this
// reader cannot read: the worker's warm-up asked that way, its empty answer
// passed as a success, and once an answer with no end became an error
// (PLAN T10.38) no worker could finish warming up.
func TestChatAlwaysAsksForAStream(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stream bool `json:"stream"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if !req.Stream {
			_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)
			return
		}
		_, _ = io.WriteString(w, `data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	}))
	defer srv.Close()
	ch, err := Client{Driver: "vllm", BaseURL: srv.URL, HTTP: srv.Client()}.Chat(context.Background(), engines.ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	text := ""
	var last engines.StreamEvent
	for ev := range ch {
		text += ev.Delta
		last = ev
	}
	if text != "ok" || !last.Done {
		t.Fatalf("got %q, ended %+v", text, last)
	}
}
