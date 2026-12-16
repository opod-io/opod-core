package protocol

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// Request is a Messages request translated for a chat server.
type Request struct {
	// Chat is the chat-completions request body.
	Chat []byte
	// Model is the model the request names ("" when it names none).
	Model string
	// Stream says the caller asked for an event stream.
	Stream bool
	// Thinking says the caller asked for thinking: the engine's reasoning
	// text is then answered as `thinking` blocks. Without it the reasoning is
	// left out, as Anthropic's API leaves it out when thinking is off.
	Thinking bool
}

// refused are top-level fields Anthropic's API serves and a model endpoint
// cannot: each changes the answer, so each is refused by name rather than
// dropped.
var refused = map[string]string{
	"mcp_servers": "MCP servers are run by Anthropic's API, not by a model endpoint",
	"container":   "code-execution containers are run by Anthropic's API, not by a model endpoint",
}

// efforts maps Anthropic's `output_config.effort` onto chat `reasoning_effort`.
// "max" and "xhigh" become "high", the strongest value every OpenAI-compatible
// engine knows. An engine that has no reasoning control ignores the field.
var efforts = map[string]string{"low": "low", "medium": "medium", "high": "high", "xhigh": "high", "max": "high"}

type messagesRequest struct {
	Model         string          `json:"model"`
	Messages      []message       `json:"messages"`
	System        json.RawMessage `json:"system"`
	MaxTokens     *int            `json:"max_tokens"`
	StopSequences []string        `json:"stop_sequences"`
	Stream        bool            `json:"stream"`
	Temperature   *float64        `json:"temperature"`
	TopP          *float64        `json:"top_p"`
	TopK          *int            `json:"top_k"`
	Tools         []tool          `json:"tools"`
	ToolChoice    *struct {
		Type                   string `json:"type"`
		Name                   string `json:"name"`
		DisableParallelToolUse bool   `json:"disable_parallel_tool_use"`
	} `json:"tool_choice"`
	Metadata *struct {
		UserID string `json:"user_id"`
	} `json:"metadata"`
	Thinking *struct {
		Type string `json:"type"`
	} `json:"thinking"`
	OutputConfig *struct {
		Effort string          `json:"effort"`
		Format json.RawMessage `json:"format"`
	} `json:"output_config"`
}

type message struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type block struct {
	Type      string          `json:"type"`
	Text      string          `json:"text"`
	Source    *imageSource    `json:"source"`
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Input     json.RawMessage `json:"input"`
	ToolUseID string          `json:"tool_use_id"`
	Content   json.RawMessage `json:"content"`
	IsError   bool            `json:"is_error"`
}

type imageSource struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type"`
	Data      string `json:"data"`
}

type tool struct {
	Type        string          `json:"type"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"input_schema"`
}

// MessagesToChat translates a Messages request into a chat request. For
// count_tokens (count) max_tokens is not required and the chat request is a
// one-token, unstreamed generation: the engine's own prompt count is the
// answer, with its chat template and the tools in it.
func MessagesToChat(body []byte, count bool) (Request, *Error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(body, &top); err != nil {
		return Request{}, invalid("invalid JSON body: %v", err)
	}
	for k := range top {
		if why, no := refused[k]; no {
			return Request{}, invalid("%s: not supported here — %s", k, why)
		}
	}
	var req messagesRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return Request{}, invalid("invalid JSON body: %v", err)
	}
	thinking := false
	if req.Thinking != nil {
		switch req.Thinking.Type {
		case "enabled", "adaptive":
			thinking = true
		case "disabled", "":
		default:
			return Request{}, invalid("thinking.type: unknown type %q (enabled, adaptive or disabled)", req.Thinking.Type)
		}
	}
	if len(req.Messages) == 0 {
		return Request{}, invalid("messages: at least one message is required")
	}
	if !count && req.MaxTokens == nil {
		return Request{}, invalid("max_tokens: Field required")
	}

	out := map[string]any{"model": req.Model}
	var msgs []map[string]any
	if len(req.System) > 0 && string(req.System) != "null" {
		sys, err := systemText("system", req.System)
		if err != nil {
			return Request{}, err
		}
		if sys != "" {
			msgs = append(msgs, map[string]any{"role": "system", "content": sys})
		}
	}
	for i, m := range req.Messages {
		turn, err := chatTurns(i, m)
		if err != nil {
			return Request{}, err
		}
		msgs = append(msgs, turn...)
	}
	out["messages"] = msgs

	if count {
		out["max_tokens"] = 1
	} else {
		out["max_tokens"] = *req.MaxTokens
		out["stream"] = req.Stream
	}
	if len(req.StopSequences) > 0 {
		out["stop"] = req.StopSequences
	}
	if req.Temperature != nil {
		out["temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		out["top_p"] = *req.TopP
	}
	if req.TopK != nil {
		out["top_k"] = *req.TopK
	}
	if req.Metadata != nil && req.Metadata.UserID != "" {
		out["user"] = req.Metadata.UserID
	}
	if oc := req.OutputConfig; oc != nil {
		if oc.Effort != "" {
			e, ok := efforts[oc.Effort]
			if !ok {
				return Request{}, invalid("output_config.effort: unknown effort %q (low, medium, high, xhigh or max)", oc.Effort)
			}
			out["reasoning_effort"] = e
		}
		if len(oc.Format) > 0 && string(oc.Format) != "null" {
			rf, err := responseFormat(oc.Format)
			if err != nil {
				return Request{}, err
			}
			out["response_format"] = rf
		}
	}
	if len(req.Tools) > 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			if t.Type != "" && t.Type != "custom" {
				return Request{}, invalid("tools: %q is a server tool (type %s), which Anthropic's API runs — only custom tools with an input_schema are served here", t.Name, t.Type)
			}
			if t.Name == "" || len(t.InputSchema) == 0 {
				return Request{}, invalid("tools: each tool needs a name and an input_schema")
			}
			fn := map[string]any{"name": t.Name, "parameters": t.InputSchema}
			if t.Description != "" {
				fn["description"] = t.Description
			}
			tools = append(tools, map[string]any{"type": "function", "function": fn})
		}
		out["tools"] = tools
	}
	if tc := req.ToolChoice; tc != nil {
		switch tc.Type {
		case "auto", "":
			out["tool_choice"] = "auto"
		case "any":
			out["tool_choice"] = "required"
		case "none":
			out["tool_choice"] = "none"
		case "tool":
			if tc.Name == "" {
				return Request{}, invalid("tool_choice: type tool needs a name")
			}
			out["tool_choice"] = map[string]any{"type": "function", "function": map[string]any{"name": tc.Name}}
		default:
			return Request{}, invalid("tool_choice: unknown type %q", tc.Type)
		}
		if tc.DisableParallelToolUse {
			out["parallel_tool_calls"] = false
		}
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return Request{}, invalid("%v", err)
	}
	return Request{Chat: raw, Model: req.Model, Stream: req.Stream && !count, Thinking: thinking}, nil
}

// responseFormat is `output_config.format` as chat's `response_format`.
func responseFormat(raw json.RawMessage) (map[string]any, *Error) {
	var f struct {
		Type   string          `json:"type"`
		Schema json.RawMessage `json:"schema"`
	}
	if err := json.Unmarshal(raw, &f); err != nil || f.Type != "json_schema" || len(f.Schema) == 0 {
		return nil, invalid("output_config.format: only {\"type\":\"json_schema\",\"schema\":{…}} is served here")
	}
	return map[string]any{"type": "json_schema", "json_schema": map[string]any{"name": "output", "schema": f.Schema}}, nil
}

// systemText is a system prompt as one string: a string, or text blocks
// joined.
func systemText(at string, raw json.RawMessage) (string, *Error) {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s, nil
	}
	var blocks []block
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return "", invalid("%s: a string or a list of text blocks", at)
	}
	parts := make([]string, 0, len(blocks))
	for _, b := range blocks {
		if b.Type != "text" {
			return "", invalid("%s: only text blocks are allowed, got %q", at, b.Type)
		}
		parts = append(parts, b.Text)
	}
	return strings.Join(parts, "\n\n"), nil
}

// chatTurns is one Messages turn as chat messages. A system turn is one
// system message, in place. A user turn's tool results become `tool`
// messages, first and in order, as the chat wire requires them right after
// the assistant's calls; the rest of the turn follows as one user message. An
// assistant turn is one message with its text and its calls; its thinking
// blocks are left out, and a turn that had nothing else is left out whole.
func chatTurns(i int, m message) ([]map[string]any, *Error) {
	switch m.Role {
	case "system":
		sys, err := systemText(fmt.Sprintf("messages.%d.content", i), m.Content)
		if err != nil {
			return nil, err
		}
		return []map[string]any{{"role": "system", "content": sys}}, nil
	case "user", "assistant":
	default:
		return nil, invalid("messages.%d.role: must be user, assistant or system, got %q", i, m.Role)
	}
	var s string
	if json.Unmarshal(m.Content, &s) == nil {
		return []map[string]any{{"role": m.Role, "content": s}}, nil
	}
	var blocks []block
	if err := json.Unmarshal(m.Content, &blocks); err != nil {
		return nil, invalid("messages.%d.content: a string or a list of content blocks", i)
	}
	var out []map[string]any
	var parts []map[string]any
	var calls []map[string]any
	var resultImages []map[string]any // images of this turn's tool results
	hasImage := false
	for j, b := range blocks {
		at := fmt.Sprintf("messages.%d.content.%d", i, j)
		switch b.Type {
		case "text":
			parts = append(parts, map[string]any{"type": "text", "text": b.Text})
		case "thinking", "redacted_thinking":
			if m.Role != "assistant" {
				return nil, invalid("%s: %s is allowed in an assistant turn only", at, b.Type)
			}
			// An earlier answer's thinking, signed by the model that wrote
			// it: no engine here can check the signature, and none needs the
			// thinking back to continue, so it is not sent.
		case "image":
			if m.Role != "user" {
				return nil, invalid("%s: an image is allowed in a user turn only", at)
			}
			url, err := imageDataURL(at, b.Source)
			if err != nil {
				return nil, err
			}
			hasImage = true
			parts = append(parts, map[string]any{"type": "image_url", "image_url": map[string]any{"url": url}})
		case "tool_use":
			if m.Role != "assistant" {
				return nil, invalid("%s: tool_use is allowed in an assistant turn only", at)
			}
			args := "{}"
			if len(b.Input) > 0 {
				args = string(b.Input)
			}
			calls = append(calls, map[string]any{"id": b.ID, "type": "function", "function": map[string]any{"name": b.Name, "arguments": args}})
		case "tool_result":
			if m.Role != "user" {
				return nil, invalid("%s: tool_result is allowed in a user turn only", at)
			}
			text, images, err := toolResult(at, b)
			if err != nil {
				return nil, err
			}
			if len(images) > 0 {
				// A `tool` message takes text only on most engines: the images
				// ride the user message that follows the tool messages.
				text = strings.TrimSpace(text + "\n\n" + imageMarker)
				resultImages = append(resultImages, images...)
			}
			out = append(out, map[string]any{"role": "tool", "tool_call_id": b.ToolUseID, "content": text})
		default:
			return nil, invalid("%s: content blocks of type %q are not supported here (text, image, tool_use, tool_result and thinking are)", at, b.Type)
		}
	}
	if m.Role == "assistant" {
		if len(parts) == 0 && len(calls) == 0 {
			return out, nil
		}
		msg := map[string]any{"role": "assistant", "content": joinText(parts)}
		if len(calls) > 0 {
			msg["tool_calls"] = calls
		}
		return append(out, msg), nil
	}
	if len(resultImages) > 0 {
		parts = slices.Concat(resultImages, parts)
		hasImage = true
	}
	if len(parts) > 0 {
		if hasImage {
			out = append(out, map[string]any{"role": "user", "content": parts})
		} else {
			out = append(out, map[string]any{"role": "user", "content": joinText(parts)})
		}
	}
	return out, nil
}

func joinText(parts []map[string]any) string {
	texts := make([]string, 0, len(parts))
	for _, p := range parts {
		if t, ok := p["text"].(string); ok {
			texts = append(texts, t)
		}
	}
	return strings.Join(texts, "\n\n")
}

// imageDataURL is a base64 image block as the data URL the chat wire takes.
func imageDataURL(at string, src *imageSource) (string, *Error) {
	if src == nil || src.Type != "base64" {
		kind := "none"
		if src != nil {
			kind = src.Type
		}
		return "", invalid("%s.source: only base64 images are served here (got %s); send the bytes, not a URL or a file id", at, kind)
	}
	if src.MediaType == "" || src.Data == "" {
		return "", invalid("%s.source: media_type and data are required", at)
	}
	return "data:" + src.MediaType + ";base64," + src.Data, nil
}

// imageMarker ends a tool message whose result had images: it tells the
// model where they went.
const imageMarker = "[image attached below]"

// toolResult is a tool_result's content as the text a `tool` message carries,
// and its base64 images as chat image parts. An error result keeps its text;
// the model reads the words.
func toolResult(at string, b block) (string, []map[string]any, *Error) {
	if len(b.Content) == 0 || string(b.Content) == "null" {
		return "", nil, nil
	}
	var s string
	if json.Unmarshal(b.Content, &s) == nil {
		return s, nil, nil
	}
	var blocks []block
	if err := json.Unmarshal(b.Content, &blocks); err != nil {
		return "", nil, invalid("%s.content: a string or a list of text and image blocks", at)
	}
	texts := make([]string, 0, len(blocks))
	var images []map[string]any
	for k, c := range blocks {
		switch c.Type {
		case "text":
			texts = append(texts, c.Text)
		case "image":
			url, err := imageDataURL(fmt.Sprintf("%s.content.%d", at, k), c.Source)
			if err != nil {
				return "", nil, err
			}
			images = append(images, map[string]any{"type": "image_url", "image_url": map[string]any{"url": url}})
		default:
			return "", nil, invalid("%s.content: only text and images are served inside a tool result here, got %q", at, c.Type)
		}
	}
	return strings.Join(texts, "\n\n"), images, nil
}
