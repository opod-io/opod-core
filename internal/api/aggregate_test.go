package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/engines"
)

// deltaStream is a finished stream of n deltas, each `piece`, then a Done event.
func deltaStream(n int, piece string) <-chan engines.StreamEvent {
	ch := make(chan engines.StreamEvent, n+1)
	for i := 0; i < n; i++ {
		ch <- engines.StreamEvent{Delta: piece}
	}
	ch <- engines.StreamEvent{Done: true, Reason: "stop", Usage: &engines.Usage{PromptTokens: 1, CompletionTokens: n, TotalTokens: n + 1}}
	close(ch)
	return ch
}

// The non-streamed answer is every delta in order, nothing dropped and nothing
// doubled — the property the strings.Builder rewrite (PLAN T15.1) must keep.
func TestAggregateResponseIsEveryDeltaInOrder(t *testing.T) {
	h := &Handler{Store: usageTestStore(t), Default: "m"}
	const n = 300
	stream := make(chan engines.StreamEvent, n+1)
	var want strings.Builder
	for i := 0; i < n; i++ {
		piece := fmt.Sprintf("tok%d ", i)
		want.WriteString(piece)
		stream <- engines.StreamEvent{Delta: piece}
	}
	stream <- engines.StreamEvent{Done: true, Reason: "length", Usage: &engines.Usage{PromptTokens: 2, CompletionTokens: n, TotalTokens: n + 2}}
	close(stream)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	h.aggregateResponse(rec, req, stream, "chatcmpl-1", 1, "m", time.Now())
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Choices []struct {
			Message      struct{ Content string } `json:"message"`
			FinishReason string                   `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("body is not JSON: %v\n%s", err, rec.Body.String())
	}
	if len(resp.Choices) != 1 || resp.Choices[0].Message.Content != want.String() {
		t.Fatalf("content is not the deltas in order")
	}
	if resp.Choices[0].FinishReason != "length" || resp.Usage.TotalTokens != n+2 {
		t.Fatalf("finish/usage lost: %+v", resp)
	}
}

// BenchmarkAggregateResponse — B/op is the figure: with `text +=` the
// assembly allocated the sum of every partial answer (quadratic, ~10 MB at
// 2000 tokens of 5 bytes); a Builder allocates about the answer once.
func BenchmarkAggregateResponse(b *testing.B) {
	h := &Handler{Store: usageTestStore(b), Default: "m"}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		stream := deltaStream(2000, "token")
		b.StartTimer()
		h.aggregateResponse(httptest.NewRecorder(), req, stream, "id", 1, "m", time.Now())
	}
}

// A non-streamed answer whose stream broke after its first event is a 502 with
// the break, as it always was: the router replays only a stream that broke
// before any event (router.firstEvent), and this one had started.
func TestAggregateResponseReportsABreakAfterTheFirstEvent(t *testing.T) {
	h := &Handler{Store: usageTestStore(t), Default: "m"}
	stream := make(chan engines.StreamEvent, 2)
	stream <- engines.StreamEvent{Delta: "half an ans"}
	stream <- engines.StreamEvent{Err: engines.StreamBroken("openai", fmt.Errorf("unexpected EOF"))}
	close(stream)
	rec := httptest.NewRecorder()
	h.aggregateResponse(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil), stream, "chatcmpl-1", 1, "m", time.Now())
	if rec.Code != http.StatusBadGateway || !strings.Contains(rec.Body.String(), "stream: unexpected EOF") {
		t.Fatalf("want 502 carrying the break, got %d %s", rec.Code, rec.Body.String())
	}
}

// T33.2: a reasoning model's thinking reaches the caller as
// reasoning_content, in the whole answer and in the stream, and never in content.
func TestReasoningReachesTheCallerAsReasoningContent(t *testing.T) {
	h := &Handler{Store: usageTestStore(t), Default: "m"}
	mk := func() <-chan engines.StreamEvent {
		ch := make(chan engines.StreamEvent, 4)
		ch <- engines.StreamEvent{Reasoning: "17 times 3 "}
		ch <- engines.StreamEvent{Reasoning: "is 51."}
		ch <- engines.StreamEvent{Delta: "51"}
		ch <- engines.StreamEvent{Done: true, Reason: "stop"}
		close(ch)
		return ch
	}
	rec := httptest.NewRecorder()
	h.aggregateResponse(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil), mk(), "chatcmpl-1", 1, "m", time.Now())
	var resp struct {
		Choices []struct {
			Message struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || len(resp.Choices) != 1 {
		t.Fatalf("%v\n%s", err, rec.Body.String())
	}
	if m := resp.Choices[0].Message; m.Content != "51" || m.ReasoningContent != "17 times 3 is 51." {
		t.Fatalf("message %+v", m)
	}
	rec = httptest.NewRecorder()
	h.streamResponse(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil), mk(), "chatcmpl-2", 1, "m", time.Now())
	body := rec.Body.String()
	if !strings.Contains(body, `"reasoning_content":"17 times 3 "`) || !strings.Contains(body, `"content":"51"`) {
		t.Fatalf("stream:\n%s", body)
	}
}
