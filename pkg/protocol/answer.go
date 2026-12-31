package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// chatUsage is the chat wire's token count.
type chatUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
}

type chatToolCall struct {
	Index    *int   `json:"index"`
	ID       string `json:"id"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// stopReason is a chat finish_reason as Anthropic's stop_reason.
func stopReason(finish string) string {
	switch finish {
	case "length":
		return "max_tokens"
	case "tool_calls", "function_call":
		return "tool_use"
	default:
		return "end_turn"
	}
}

// toolInput is a call's arguments as the object Anthropic's `input` is. An
// engine whose arguments are not a JSON object has its text kept under
// `arguments` rather than lost.
func toolInput(args string) json.RawMessage {
	trimmed := strings.TrimSpace(args)
	if trimmed == "" {
		return json.RawMessage("{}")
	}
	if strings.HasPrefix(trimmed, "{") && json.Valid([]byte(trimmed)) {
		return json.RawMessage(trimmed)
	}
	raw, _ := json.Marshal(map[string]string{"arguments": args})
	return raw
}

// thinkingBlock is a thinking content block. Its signature is empty: the
// signature is Anthropic's proof that its own model wrote the thinking, and
// no engine here can make one. The field is present because Anthropic's SDKs
// type it as a string; a client that sends the block back has it dropped
// (MessagesToChat), so nothing ever checks it.
func thinkingBlock(text string) map[string]any {
	return map[string]any{"type": "thinking", "thinking": text, "signature": ""}
}

// ChatToMessage translates an aggregated chat answer into a Message. model is
// the fallback when the answer names none; thinking (Request.Thinking) keeps
// the engine's `reasoning_content` as a leading thinking block.
func ChatToMessage(chat []byte, model string, thinking bool) ([]byte, error) {
	var resp struct {
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content          json.RawMessage `json:"content"`
				ReasoningContent string          `json:"reasoning_content"`
				ToolCalls        []chatToolCall  `json:"tool_calls"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage chatUsage `json:"usage"`
	}
	if err := json.Unmarshal(chat, &resp); err != nil {
		return nil, fmt.Errorf("read the chat answer: %w", err)
	}
	content := []map[string]any{}
	finish := ""
	if len(resp.Choices) > 0 {
		c := resp.Choices[0]
		finish = c.FinishReason
		if thinking && c.Message.ReasoningContent != "" {
			content = append(content, thinkingBlock(c.Message.ReasoningContent))
		}
		var text string
		if json.Unmarshal(c.Message.Content, &text) == nil && text != "" {
			content = append(content, map[string]any{"type": "text", "text": text})
		}
		for _, tc := range c.Message.ToolCalls {
			id := tc.ID
			if id == "" {
				id = "toolu_" + randID()
			}
			content = append(content, map[string]any{"type": "tool_use", "id": id, "name": tc.Function.Name, "input": toolInput(tc.Function.Arguments)})
		}
	}
	if resp.Model != "" {
		model = resp.Model
	}
	return json.Marshal(map[string]any{
		"id": "msg_" + randID(), "type": "message", "role": "assistant", "model": model, "content": content,
		"stop_reason": stopReason(finish), "stop_sequence": nil,
		"usage": map[string]int{"input_tokens": resp.Usage.PromptTokens, "output_tokens": resp.Usage.CompletionTokens},
	})
}

// MessagesStream rewrites a chat event stream into Anthropic's events as each
// chunk arrives: message_start and a ping on the first chunk, then
// content_block_start / _delta / _stop for each thinking, text or tool_use
// block, then message_delta (stop reason and usage) and message_stop. An
// error chunk becomes an `error` event and ends the stream.
//
// The chat stream goes in through Write, split anywhere. Close ends it: a
// stream whose finish_reason came without usage waits for a usage-only chunk
// (an OpenAI server sends one when asked to), and Close writes the
// message_delta without it when none came.
type MessagesStream struct {
	w        io.Writer
	model    string
	thinking bool
	buf      bytes.Buffer
	err      error

	started   bool
	finished  bool
	stop      string // a finish_reason waiting for its usage
	open      int    // the open content block's index, -1 when none
	openKind  string // "thinking" | "text" | "tool_use"
	next      int    // the next block index
	toolBlock map[int]int
}

// NewMessagesStream writes Anthropic's events to w. model is the fallback
// when the chat chunks name none; thinking (Request.Thinking) relays the
// engine's `reasoning_content` as thinking blocks, which are otherwise left
// out.
func NewMessagesStream(w io.Writer, model string, thinking bool) *MessagesStream {
	return &MessagesStream{w: w, model: model, thinking: thinking, open: -1, toolBlock: map[int]int{}}
}

// Write takes the next bytes of the chat stream. It returns the first error
// writing to w met.
func (s *MessagesStream) Write(p []byte) (int, error) {
	eachData(&s.buf, p, s.chunk)
	return len(p), s.err
}

// eachData adds p to buf and gives fn the data of each event that is whole.
func eachData(buf *bytes.Buffer, p []byte, fn func(string)) {
	buf.Write(bytes.ReplaceAll(p, []byte("\r"), nil))
	for {
		raw := buf.Bytes()
		end := bytes.Index(raw, []byte("\n\n"))
		if end < 0 {
			return
		}
		event := string(raw[:end])
		buf.Next(end + 2)
		for _, line := range strings.Split(event, "\n") {
			if data, ok := strings.CutPrefix(line, "data:"); ok {
				fn(strings.TrimPrefix(data, " "))
			}
		}
	}
}

// Close ends the stream: it writes the message_delta and message_stop a
// finish_reason is still waiting on. It does not close w.
func (s *MessagesStream) Close() error {
	if s.stop != "" {
		s.end(nil)
	}
	return s.err
}

// Finished says the stream reached message_stop or an error event.
func (s *MessagesStream) Finished() bool { return s.finished }

func (s *MessagesStream) emit(typ string, v map[string]any) {
	v["type"] = typ
	b, _ := json.Marshal(v)
	if _, err := fmt.Fprintf(s.w, "event: %s\ndata: %s\n\n", typ, b); err != nil && s.err == nil {
		s.err = fmt.Errorf("write the %s event: %w", typ, err)
	}
}

// chunk translates one chat stream chunk.
func (s *MessagesStream) chunk(data string) {
	if s.finished {
		return
	}
	if data == "[DONE]" {
		if s.stop != "" {
			s.end(nil)
		}
		return
	}
	var c struct {
		Model   string `json:"model"`
		Choices []struct {
			Delta struct {
				Content          *string        `json:"content"`
				ReasoningContent string         `json:"reasoning_content"`
				ToolCalls        []chatToolCall `json:"tool_calls"`
			} `json:"delta"`
			FinishReason *string `json:"finish_reason"`
		} `json:"choices"`
		Usage *chatUsage `json:"usage"`
		Error *struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(data), &c); err != nil {
		return
	}
	if c.Error != nil {
		s.emit("error", map[string]any{"error": map[string]any{"type": "api_error", "message": c.Error.Message}})
		s.finished = true
		return
	}
	if s.stop != "" {
		// After the finish_reason only the usage is still to come.
		if c.Usage != nil {
			s.end(c.Usage)
		}
		return
	}
	if !s.started {
		s.started = true
		model := s.model
		if c.Model != "" {
			model = c.Model
		}
		s.emit("message_start", map[string]any{"message": map[string]any{
			"id": "msg_" + randID(), "type": "message", "role": "assistant", "model": model, "content": []any{},
			"stop_reason": nil, "stop_sequence": nil, "usage": map[string]int{"input_tokens": 0, "output_tokens": 0},
		}})
		s.emit("ping", map[string]any{})
	}
	if len(c.Choices) == 0 {
		return
	}
	ch := c.Choices[0]
	if t := ch.Delta.ReasoningContent; t != "" && s.thinking {
		if s.openKind != "thinking" {
			s.closeBlock()
			s.openBlock("thinking", thinkingBlock(""))
		}
		s.emit("content_block_delta", map[string]any{"index": s.open, "delta": map[string]any{"type": "thinking_delta", "thinking": t}})
	}
	if t := ch.Delta.Content; t != nil && *t != "" {
		if s.openKind != "text" {
			s.closeBlock()
			s.openBlock("text", map[string]any{"type": "text", "text": ""})
		}
		s.emit("content_block_delta", map[string]any{"index": s.open, "delta": map[string]any{"type": "text_delta", "text": *t}})
	}
	for k, tc := range ch.Delta.ToolCalls {
		idx := k
		if tc.Index != nil {
			idx = *tc.Index
		}
		block, seen := s.toolBlock[idx]
		if !seen {
			s.closeBlock()
			id := tc.ID
			if id == "" {
				id = "toolu_" + randID()
			}
			s.openBlock("tool_use", map[string]any{"type": "tool_use", "id": id, "name": tc.Function.Name, "input": map[string]any{}})
			s.toolBlock[idx] = s.open
		} else if block != s.open {
			// A fragment of a call whose block was closed by a later one:
			// the chat wire allows it, Anthropic's does not; it is dropped
			// rather than written into the wrong block.
			continue
		}
		if tc.Function.Arguments != "" {
			s.emit("content_block_delta", map[string]any{"index": s.open, "delta": map[string]any{"type": "input_json_delta", "partial_json": tc.Function.Arguments}})
		}
	}
	if ch.FinishReason != nil {
		s.closeBlock()
		s.stop = stopReason(*ch.FinishReason)
		if c.Usage != nil {
			s.end(c.Usage)
		}
	}
}

// end writes message_delta with the stop reason and u (nil: no count came)
// and message_stop.
func (s *MessagesStream) end(u *chatUsage) {
	usage := map[string]int{"output_tokens": 0}
	if u != nil {
		usage["input_tokens"], usage["output_tokens"] = u.PromptTokens, u.CompletionTokens
	}
	s.emit("message_delta", map[string]any{"delta": map[string]any{"stop_reason": s.stop, "stop_sequence": nil}, "usage": usage})
	s.emit("message_stop", map[string]any{})
	s.stop, s.finished = "", true
}

func (s *MessagesStream) openBlock(kind string, block map[string]any) {
	s.open, s.openKind = s.next, kind
	s.next++
	s.emit("content_block_start", map[string]any{"index": s.open, "content_block": block})
}

func (s *MessagesStream) closeBlock() {
	if s.open < 0 {
		return
	}
	s.emit("content_block_stop", map[string]any{"index": s.open})
	s.open, s.openKind = -1, ""
}
