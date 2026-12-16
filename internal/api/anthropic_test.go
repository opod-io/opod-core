package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/pkg/protocol"
)

// toolEngine answers a sentence and one tool call in fragments, as vLLM
// streams them, then its usage.
type toolEngine struct{ cancelEngine }

func (e *toolEngine) Chat(_ context.Context, _ engines.ChatRequest) (<-chan engines.StreamEvent, error) {
	out := make(chan engines.StreamEvent, 6)
	out <- engines.StreamEvent{Delta: "Let me "}
	out <- engines.StreamEvent{Delta: "check."}
	out <- engines.StreamEvent{ToolCalls: json.RawMessage(`[{"index":0,"id":"call_9","type":"function","function":{"name":"get_weather","arguments":""}}]`)}
	out <- engines.StreamEvent{ToolCalls: json.RawMessage(`[{"index":0,"function":{"arguments":"{\"city\":"}}]`)}
	out <- engines.StreamEvent{ToolCalls: json.RawMessage(`[{"index":0,"function":{"arguments":"\"Paris\"}"}}]`)}
	out <- engines.StreamEvent{Done: true, Reason: "tool_calls", Usage: &engines.Usage{PromptTokens: 12, CompletionTokens: 5, TotalTokens: 17}}
	close(out)
	return out, nil
}

// serveMessages runs a Messages body through the chat handler the way the
// leader does (the translation itself is tested in pkg/protocol): translated in, the answer rewritten on the way out.
func serveMessages(t *testing.T, h *Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	req, perr := protocol.MessagesToChat([]byte(body), false)
	if perr != nil {
		t.Fatal(perr)
	}
	rec := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	r = WithRequestBody(r.WithContext(WithProtocol(r.Context(), ProtocolAnthropic)), req.Chat)
	aw := NewAnthropicWriter(rec, req.Model, req.Thinking)
	h.ChatCompletions(aw, r)
	aw.Finish()
	return rec
}

func TestAnthropicAnswerAggregated(t *testing.T) {
	st, sink := usageTestStore(t), newUsageSink()
	h := &Handler{Engine: &toolEngine{}, Store: st, Usage: sink.add, Default: "m"}
	rec := serveMessages(t, h, `{"model":"m","max_tokens":64,"messages":[{"role":"user","content":"Weather in Paris?"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var msg struct {
		ID         string `json:"id"`
		Type       string `json:"type"`
		Role       string `json:"role"`
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type  string          `json:"type"`
			Text  string          `json:"text"`
			ID    string          `json:"id"`
			Name  string          `json:"name"`
			Input json.RawMessage `json:"input"`
		} `json:"content"`
		Usage struct {
			In  int `json:"input_tokens"`
			Out int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &msg); err != nil {
		t.Fatalf("%v: %s", err, rec.Body)
	}
	if !strings.HasPrefix(msg.ID, "msg_") || msg.Type != "message" || msg.Role != "assistant" || msg.StopReason != "tool_use" {
		t.Errorf("envelope %+v", msg)
	}
	if len(msg.Content) != 2 || msg.Content[0].Text != "Let me check." || msg.Content[1].Type != "tool_use" ||
		msg.Content[1].ID != "call_9" || msg.Content[1].Name != "get_weather" || string(msg.Content[1].Input) != `{"city":"Paris"}` {
		t.Errorf("content %+v", msg.Content)
	}
	if msg.Usage.In != 12 || msg.Usage.Out != 5 {
		t.Errorf("usage %+v", msg.Usage)
	}
	if u := waitForUsage(t, sink); u.Protocol != ProtocolAnthropic {
		t.Errorf("usage row protocol = %q, want anthropic", u.Protocol)
	}
}

func TestAnthropicAnswerStreamed(t *testing.T) {
	h := &Handler{Engine: &toolEngine{}, Store: usageTestStore(t), Default: "m"}
	rec := serveMessages(t, h, `{"model":"m","max_tokens":64,"stream":true,"messages":[{"role":"user","content":"Weather in Paris?"}]}`)
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/event-stream") {
		t.Fatalf("status %d type %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	var types []string
	var deltas, args strings.Builder
	var stop string
	var outTokens int
	for _, ev := range strings.Split(strings.TrimSpace(rec.Body.String()), "\n\n") {
		lines := strings.SplitN(ev, "\n", 2)
		name := strings.TrimPrefix(lines[0], "event: ")
		var data struct {
			Type  string `json:"type"`
			Delta struct {
				Type        string `json:"type"`
				Text        string `json:"text"`
				PartialJSON string `json:"partial_json"`
				StopReason  string `json:"stop_reason"`
			} `json:"delta"`
			Usage struct {
				Out int `json:"output_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(lines[1], "data: ")), &data); err != nil || data.Type != name {
			t.Fatalf("event %q: %v", ev, err)
		}
		types = append(types, name)
		deltas.WriteString(data.Delta.Text)
		args.WriteString(data.Delta.PartialJSON)
		if name == "message_delta" {
			stop, outTokens = data.Delta.StopReason, data.Usage.Out
		}
	}
	want := "message_start ping content_block_start content_block_delta content_block_delta content_block_stop " +
		"content_block_start content_block_delta content_block_delta content_block_stop message_delta message_stop"
	if strings.Join(types, " ") != want {
		t.Errorf("events\n got %s\nwant %s", strings.Join(types, " "), want)
	}
	if deltas.String() != "Let me check." || args.String() != `{"city":"Paris"}` || stop != "tool_use" || outTokens != 5 {
		t.Errorf("text %q args %q stop %q out %d", deltas.String(), args.String(), stop, outTokens)
	}
	if strings.Contains(rec.Body.String(), "[DONE]") || strings.Contains(rec.Body.String(), "chat.completion") {
		t.Errorf("a chat chunk leaked into the Anthropic stream: %s", rec.Body)
	}
}

// thinkingEngine is a reasoning model: its parser splits the thinking out of
// the answer (T33.2), and the chat stream relays it as reasoning_content.
type thinkingEngine struct{ cancelEngine }

func (e *thinkingEngine) Chat(_ context.Context, _ engines.ChatRequest) (<-chan engines.StreamEvent, error) {
	out := make(chan engines.StreamEvent, 4)
	out <- engines.StreamEvent{Reasoning: "Two plus two."}
	out <- engines.StreamEvent{Delta: "4"}
	out <- engines.StreamEvent{Done: true, Reason: "stop", Usage: &engines.Usage{PromptTokens: 9, CompletionTokens: 6, TotalTokens: 15}}
	close(out)
	return out, nil
}

// A caller that asks for thinking (Claude Code sends adaptive thinking every
// turn) gets the engine's reasoning as a thinking block, streamed and not; one
// that does not ask gets the answer alone (GW14).
func TestAnthropicThinkingThroughTheChatPath(t *testing.T) {
	for _, tc := range []struct {
		name, body, want string
		absent           string
	}{
		{"streamed", `{"model":"m","max_tokens":64,"stream":true,"thinking":{"type":"adaptive"},"messages":[{"role":"user","content":"2+2?"}]}`,
			`"delta":{"thinking":"Two plus two.","type":"thinking_delta"}`, ""},
		{"aggregated", `{"model":"m","max_tokens":64,"thinking":{"type":"enabled","budget_tokens":1024},"messages":[{"role":"user","content":"2+2?"}]}`,
			`"content":[{"signature":"","thinking":"Two plus two.","type":"thinking"},{"text":"4","type":"text"}]`, ""},
		{"not asked", `{"model":"m","max_tokens":64,"stream":true,"messages":[{"role":"user","content":"2+2?"}]}`,
			`"text_delta"`, "thinking"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &Handler{Engine: &thinkingEngine{}, Store: usageTestStore(t), Default: "m"}
			rec := serveMessages(t, h, tc.body)
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), tc.want) {
				t.Fatalf("status %d, want %s in\n%s", rec.Code, tc.want, rec.Body)
			}
			if tc.absent != "" && strings.Contains(rec.Body.String(), tc.absent) {
				t.Errorf("%q in an answer that did not ask for it:\n%s", tc.absent, rec.Body)
			}
		})
	}
}

// An error the chat path writes reaches the caller in Anthropic's envelope,
// with Anthropic's type for its status.
func TestAnthropicErrorEnvelope(t *testing.T) {
	for status, typ := range map[int]string{404: "not_found_error", 503: "overloaded_error", 429: "rate_limit_error", 400: "invalid_request_error", 502: "api_error"} {
		rec := httptest.NewRecorder()
		aw := NewAnthropicWriter(rec, "m", false)
		writeJSONError(aw, status, "whatever", "the reason")
		aw.Finish()
		var e struct {
			Type  string `json:"type"`
			Error struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil || rec.Code != status || e.Type != "error" || e.Error.Type != typ || e.Error.Message != "the reason" {
			t.Errorf("%d: code %d body %s", status, rec.Code, rec.Body)
		}
	}
}
