package ollama_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/opod-io/opod-core/internal/engines"
)

// A body that ends with no done:true is an answer cut short, not a silent end.
func TestAStreamWithNoDoneIsBroken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"message":{"content":"half"},"done":false}`+"\n")
	}))
	defer srv.Close()
	ch, err := engines.MustNew("ollama", srv.URL, "").Chat(context.Background(), engines.ChatRequest{Model: "m", Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	var last engines.StreamEvent
	for ev := range ch {
		last = ev
	}
	if last.Done || !errors.Is(last.Err, engines.ErrStreamBroken) {
		t.Fatalf("want a broken stream, got %+v", last)
	}
}
