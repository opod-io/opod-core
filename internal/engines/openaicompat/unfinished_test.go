package openaicompat

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/opod-io/opod-core/internal/engines"
)

// Only a stream that carried its end is a whole answer (PLAN T10.38). A server
// that closed cleanly half way — or before saying anything — used to read as a
// finished answer, because the reader wrote the missing end itself.
func TestAStreamWithNoEndIsBroken(t *testing.T) {
	const half = `data: {"choices":[{"delta":{"content":"half"}}]}` + "\n\n"
	for name, c := range map[string]struct {
		sse   string
		whole bool
	}{
		"nothing at all":                {"", false},
		"text and no finish reason":     {half, false},
		"a null finish reason":          {`data: {"choices":[{"delta":{"content":"half"},"finish_reason":null}]}` + "\n\n", false},
		"a finish reason and no [DONE]": {half + `data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n", true},
		"[DONE] and no finish reason":   {half + "data: [DONE]\n\n", true},
		// vLLM told to stop: a 200, a usage and a [DONE] around part of an answer (T10.46).
		"the engine gave it up":           {half + `data: {"choices":[{"delta":{},"finish_reason":"abort"}]}` + "\n\n" + `data: {"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}` + "\n\ndata: [DONE]\n\n", false},
		"no space after data: (SSE §9.2)": {`data:{"choices":[{"delta":{"content":"half"},"finish_reason":"stop"}]}` + "\n\ndata:[DONE]\n\n", true},
	} {
		text := ""
		var last engines.StreamEvent
		for _, ev := range collect(context.Background(), c.sse, false) {
			text += ev.Delta
			last = ev
		}
		if name != "nothing at all" && text != "half" {
			t.Errorf("%s: text %q", name, text)
		}
		if last.Done != c.whole || errors.Is(last.Err, engines.ErrStreamBroken) == c.whole {
			t.Errorf("%s: ended done=%v err=%v, want whole=%v", name, last.Done, last.Err, c.whole)
		}
	}
}

// The whole-answer call holds the same rule.
func TestAWholeAnswerTheEngineGaveUpIsBroken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"half"},"finish_reason":"abort"}]}`))
	}))
	defer srv.Close()
	c := Client{Driver: "vllm", BaseURL: srv.URL, HTTP: srv.Client()}
	if ans, err := c.ChatOnce(context.Background(), engines.ChatRequest{Model: "m"}); !errors.Is(err, engines.ErrStreamBroken) {
		t.Fatalf("got %+v, %v", ans, err)
	}
}
