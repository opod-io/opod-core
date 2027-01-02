package protocol

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"
)

// ResponsesRequest is an OpenAI Responses request translated for a chat
// server. It also translates the answer back, because the answer's items
// depend on what the request declared: a call of a tool in a namespace, or of
// a freeform tool, goes back as the item the client knows.
type ResponsesRequest struct {
	// Chat is the chat-completions request body.
	Chat []byte
	// Model is the model the request names ("" when it names none).
	Model string
	// Stream says the caller asked for an event stream.
	Stream bool

	tools map[string]responsesTool
	echo  map[string]json.RawMessage
}

// responsesTool is what a chat function name stands for.
type responsesTool struct {
	namespace, name string
	custom          bool // a freeform tool: its input is text, not JSON arguments
}

// responsesRefused are the fields that need a server with a memory or tools of
// its own: each changes the answer, so each is refused by name.
var responsesRefused = map[string]string{
	"previous_response_id": "responses are not stored here, so send the whole conversation in `input`",
	"conversation":         "conversations are not stored here, so send the whole conversation in `input`",
	"prompt":               "prompt templates are stored by OpenAI's API, not by a model endpoint",
	"background":           "a response is answered while the caller waits",
	"top_logprobs":         "log probabilities are not served on this API",
}

// responsesEfforts maps `reasoning.effort` onto chat `reasoning_effort`, with
// the values every OpenAI-compatible engine knows. "none" sends no effort: an
// engine that knows only three values would refuse it.
var responsesEfforts = map[string]string{"none": "", "minimal": "low", "low": "low", "medium": "medium", "high": "high", "xhigh": "high", "max": "high"}

type responsesItem struct {
	Type      string          `json:"type"`
	Role      string          `json:"role"`
	Content   json.RawMessage `json:"content"`
	CallID    string          `json:"call_id"`
	Namespace string          `json:"namespace"`
	Name      string          `json:"name"`
	Arguments string          `json:"arguments"`
	Input     string          `json:"input"`
	Output    json.RawMessage `json:"output"`
	Tools     json.RawMessage `json:"tools"`
}

type responsesToolDef struct {
	Type        string             `json:"type"`
	Name        string             `json:"name"`
	Description string             `json:"description"`
	Parameters  json.RawMessage    `json:"parameters"`
	Strict      *bool              `json:"strict"`
	Format      json.RawMessage    `json:"format"`
	Tools       []responsesToolDef `json:"tools"`
}

func absent(raw json.RawMessage) bool {
	s := string(bytes.TrimSpace(raw))
	return s == "" || s == "null"
}

// ResponsesToChat translates a Responses request into a chat request.
func ResponsesToChat(body []byte) (ResponsesRequest, *Error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(body, &top); err != nil {
		return ResponsesRequest{}, invalid("invalid JSON body: %v", err)
	}
	for _, k := range slices.Sorted(maps.Keys(responsesRefused)) {
		if v := top[k]; !absent(v) && string(v) != "false" && string(v) != "0" {
			return ResponsesRequest{}, invalid("%s: not supported here — %s", k, responsesRefused[k])
		}
	}
	var req struct {
		Model             string          `json:"model"`
		Input             json.RawMessage `json:"input"`
		Instructions      string          `json:"instructions"`
		Stream            bool            `json:"stream"`
		MaxOutputTokens   *int            `json:"max_output_tokens"`
		Temperature       *float64        `json:"temperature"`
		TopP              *float64        `json:"top_p"`
		User              string          `json:"user"`
		SafetyIdentifier  string          `json:"safety_identifier"`
		ParallelToolCalls *bool           `json:"parallel_tool_calls"`
		ToolChoice        json.RawMessage `json:"tool_choice"`
		Tools             json.RawMessage `json:"tools"`
		Include           []string        `json:"include"`
		Reasoning         *struct {
			Effort string `json:"effort"`
		} `json:"reasoning"`
		Text *struct {
			Format json.RawMessage `json:"format"`
		} `json:"text"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return ResponsesRequest{}, invalid("invalid JSON body: %v", err)
	}
	if slices.Contains(req.Include, "message.output_text.logprobs") {
		return ResponsesRequest{}, invalid("include: not supported here — %s", responsesRefused["top_logprobs"])
	}
	out := ResponsesRequest{Model: req.Model, Stream: req.Stream, tools: map[string]responsesTool{}, echo: top}
	chat := map[string]any{"model": req.Model, "stream": req.Stream}

	msgs, more, perr := responsesInput(req.Instructions, req.Input)
	if perr != nil {
		return ResponsesRequest{}, perr
	}
	chat["messages"] = msgs

	var tools []map[string]any
	for _, raw := range append([]json.RawMessage{req.Tools}, more...) {
		if absent(raw) {
			continue
		}
		var defs []responsesToolDef
		if err := json.Unmarshal(raw, &defs); err != nil {
			return ResponsesRequest{}, invalid("tools: a list of tools: %v", err)
		}
		for _, d := range defs {
			if tools, perr = out.addTool(tools, "", d); perr != nil {
				return ResponsesRequest{}, perr
			}
		}
	}
	if len(tools) > 0 {
		chat["tools"] = tools
	}
	if !absent(req.ToolChoice) {
		choice, err := out.toolChoice(req.ToolChoice)
		if err != nil {
			return ResponsesRequest{}, err
		}
		// Without tools a chat server refuses a tool_choice, and "auto" and
		// "none" then say nothing.
		if len(tools) > 0 {
			chat["tool_choice"] = choice
		} else if choice != "auto" && choice != "none" {
			return ResponsesRequest{}, invalid("tool_choice: a tool is required and the request has none this endpoint serves")
		}
	}
	if req.ParallelToolCalls != nil && len(tools) > 0 {
		chat["parallel_tool_calls"] = *req.ParallelToolCalls
	}
	if req.MaxOutputTokens != nil {
		chat["max_tokens"] = *req.MaxOutputTokens
	}
	if req.Temperature != nil {
		chat["temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		chat["top_p"] = *req.TopP
	}
	if u := req.User + req.SafetyIdentifier; u != "" {
		if req.User != "" {
			u = req.User
		}
		chat["user"] = u
	}
	if req.Reasoning != nil && req.Reasoning.Effort != "" {
		e, ok := responsesEfforts[req.Reasoning.Effort]
		if !ok {
			return ResponsesRequest{}, invalid("reasoning.effort: unknown effort %q (none, minimal, low, medium, high, xhigh or max)", req.Reasoning.Effort)
		}
		if e != "" {
			chat["reasoning_effort"] = e
		}
	}
	if req.Text != nil && !absent(req.Text.Format) {
		rf, err := responsesFormat(req.Text.Format)
		if err != nil {
			return ResponsesRequest{}, err
		}
		if rf != nil {
			chat["response_format"] = rf
		}
	}
	raw, err := json.Marshal(chat)
	if err != nil {
		return ResponsesRequest{}, invalid("%v", err)
	}
	out.Chat = raw
	return out, nil
}

// responsesFormat is `text.format` as chat's `response_format`; nil for text.
func responsesFormat(raw json.RawMessage) (map[string]any, *Error) {
	var f struct {
		Type        string          `json:"type"`
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Schema      json.RawMessage `json:"schema"`
		Strict      *bool           `json:"strict"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, invalid("text.format: %v", err)
	}
	switch f.Type {
	case "text", "":
		return nil, nil
	case "json_object":
		return map[string]any{"type": "json_object"}, nil
	case "json_schema":
		if f.Name == "" || absent(f.Schema) {
			return nil, invalid("text.format: a json_schema needs a name and a schema")
		}
		js := map[string]any{"name": f.Name, "schema": f.Schema}
		if f.Description != "" {
			js["description"] = f.Description
		}
		if f.Strict != nil {
			js["strict"] = *f.Strict
		}
		return map[string]any{"type": "json_schema", "json_schema": js}, nil
	}
	return nil, invalid("text.format: unknown type %q (text, json_object or json_schema)", f.Type)
}

// chatToolName is the function name a chat server gets for a tool: chat has no
// namespaces, so a namespace goes in front of the name.
func chatToolName(namespace, name string) string {
	if namespace == "" {
		return name
	}
	return namespace + "__" + name
}

// addTool adds a declared tool to the chat tools. A web search is left out:
// OpenAI runs it, not the client, and coding agents declare it in every
// request, so refusing it would refuse them; a model that is not offered it
// answers without it. A request that requires it is refused (toolChoice).
func (r *ResponsesRequest) addTool(tools []map[string]any, namespace string, d responsesToolDef) ([]map[string]any, *Error) {
	switch d.Type {
	case "web_search", "web_search_2025_08_26", "web_search_preview", "web_search_preview_2025_03_11":
		return tools, nil
	case "namespace":
		if namespace != "" || d.Name == "" {
			return nil, invalid("tools: a namespace needs a name and stands at the top level")
		}
		var err *Error
		for _, m := range d.Tools {
			if tools, err = r.addTool(tools, d.Name, m); err != nil {
				return nil, err
			}
		}
		return tools, nil
	case "function", "custom":
	default:
		return nil, invalid("tools: a tool of type %q is run by OpenAI's API, not by a model endpoint — only function and custom tools, alone or in a namespace, are served here", d.Type)
	}
	if d.Name == "" {
		return nil, invalid("tools: each %s tool needs a name", d.Type)
	}
	name := chatToolName(namespace, d.Name)
	t := responsesTool{namespace: namespace, name: d.Name, custom: d.Type == "custom"}
	if have, twice := r.tools[name]; twice {
		if have != t {
			return nil, invalid("tools: two different tools are called %q here", name)
		}
		return tools, nil // the input's additional_tools may repeat one
	}
	r.tools[name] = t
	fn := map[string]any{"name": name}
	desc := d.Description
	if d.Type == "custom" {
		// Chat knows JSON arguments only: the text is one string argument, and
		// a grammar that no engine here applies is told to the model in words.
		var f struct {
			Definition string `json:"definition"`
		}
		if !absent(d.Format) && json.Unmarshal(d.Format, &f) == nil && f.Definition != "" {
			desc = strings.TrimSpace(desc + "\n\nThe input follows this grammar:\n" + f.Definition)
		}
		fn["parameters"] = json.RawMessage(`{"type":"object","properties":{"input":{"type":"string"}},"required":["input"]}`)
	} else {
		fn["parameters"] = d.Parameters
		if absent(d.Parameters) {
			fn["parameters"] = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		if d.Strict != nil && *d.Strict {
			fn["strict"] = true
		}
	}
	if desc != "" {
		fn["description"] = desc
	}
	return append(tools, map[string]any{"type": "function", "function": fn}), nil
}

func (r *ResponsesRequest) toolChoice(raw json.RawMessage) (any, *Error) {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if s != "auto" && s != "none" && s != "required" {
			return nil, invalid("tool_choice: unknown choice %q (auto, none, required or a tool)", s)
		}
		return s, nil
	}
	var c struct {
		Type      string `json:"type"`
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	}
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, invalid("tool_choice: %v", err)
	}
	if c.Type != "function" && c.Type != "custom" {
		return nil, invalid("tool_choice: type %q is not served here (function and custom are)", c.Type)
	}
	name := chatToolName(c.Namespace, c.Name)
	if _, ok := r.tools[name]; !ok {
		return nil, invalid("tool_choice: the request declares no tool %q", name)
	}
	return map[string]any{"type": "function", "function": map[string]any{"name": name}}, nil
}

// responsesInput is `instructions` and `input` as chat messages, and the tools
// an item of the input declares. What came before the first turn (the
// instructions, the developer messages) is one system message: many chat
// templates take a system message in first place only. One tool call after
// another, with the text before them, is one assistant message, and the
// results follow it, as the chat wire requires.
func responsesInput(instructions string, raw json.RawMessage) ([]map[string]any, []json.RawMessage, *Error) {
	var msgs []map[string]any
	var tools []json.RawMessage
	var system []string
	if instructions != "" {
		system = append(system, instructions)
	}
	var items []responsesItem
	var s string
	switch {
	case absent(raw):
		return nil, nil, invalid("input: Field required")
	case json.Unmarshal(raw, &s) == nil:
		text, _ := json.Marshal(s)
		items = []responsesItem{{Role: "user", Content: text}}
	default:
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, nil, invalid("input: a string or a list of items: %v", err)
		}
	}
	var images []map[string]any // of the tool results in a row, for the user message after them
	flush := func() {
		if len(images) > 0 {
			msgs = append(msgs, map[string]any{"role": "user", "content": images})
			images = nil
		}
	}
	turns := false // a turn began: system text is a message of its own from here
	for i, it := range items {
		at := fmt.Sprintf("input.%d", i)
		if it.Type == "" && it.Role != "" {
			it.Type = "message"
		}
		switch it.Type {
		case "message":
			parts, hasImage, err := responsesContent(at+".content", it.Role, it.Content)
			if err != nil {
				return nil, nil, err
			}
			switch it.Role {
			case "system", "developer":
				if hasImage {
					return nil, nil, invalid("%s.content: a %s message holds text only", at, it.Role)
				}
				if !turns {
					system = append(system, joinText(parts))
					continue
				}
				flush()
				msgs = append(msgs, map[string]any{"role": "system", "content": joinText(parts)})
			case "user":
				turns = true
				flush()
				m := map[string]any{"role": "user", "content": joinText(parts)}
				if hasImage {
					m["content"] = parts
				}
				msgs = append(msgs, m)
			case "assistant":
				turns = true
				flush()
				msgs = append(msgs, map[string]any{"role": "assistant", "content": joinText(parts)})
			default:
				return nil, nil, invalid("%s.role: must be user, assistant, system or developer, got %q", at, it.Role)
			}
		case "function_call", "custom_tool_call":
			turns = true
			flush()
			args := it.Arguments
			if it.Type == "custom_tool_call" {
				b, _ := json.Marshal(map[string]string{"input": it.Input})
				args = string(b)
			} else if strings.TrimSpace(args) == "" {
				args = "{}"
			}
			call := map[string]any{"id": it.CallID, "type": "function", "function": map[string]any{"name": chatToolName(it.Namespace, it.Name), "arguments": args}}
			if n := len(msgs); n > 0 && msgs[n-1]["role"] == "assistant" {
				calls, _ := msgs[n-1]["tool_calls"].([]map[string]any)
				msgs[n-1]["tool_calls"] = append(calls, call)
			} else {
				msgs = append(msgs, map[string]any{"role": "assistant", "content": "", "tool_calls": []map[string]any{call}})
			}
		case "function_call_output", "custom_tool_call_output":
			turns = true
			text, imgs, err := responsesToolOutput(at+".output", it.Output)
			if err != nil {
				return nil, nil, err
			}
			images = append(images, imgs...)
			msgs = append(msgs, map[string]any{"role": "tool", "tool_call_id": it.CallID, "content": text})
		case "additional_tools":
			tools = append(tools, it.Tools)
		case "reasoning", "web_search_call":
			// An earlier answer's reasoning, and a search OpenAI ran for it: no
			// engine here needs either back to go on.
		default:
			return nil, nil, invalid("%s: items of type %q are not supported here (message, function_call, custom_tool_call, their outputs and reasoning are)", at, it.Type)
		}
	}
	flush()
	if len(msgs) == 0 {
		return nil, nil, invalid("input: at least one user message is required")
	}
	if len(system) > 0 {
		msgs = slices.Insert(msgs, 0, map[string]any{"role": "system", "content": strings.Join(system, "\n\n")})
	}
	return msgs, tools, nil
}

// responsesContent is a message's content as chat parts.
func responsesContent(at, role string, raw json.RawMessage) (parts []map[string]any, hasImage bool, _ *Error) {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return []map[string]any{{"type": "text", "text": s}}, false, nil
	}
	var list []struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		Refusal  string `json:"refusal"`
		ImageURL string `json:"image_url"`
		Detail   string `json:"detail"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, false, invalid("%s: a string or a list of content parts", at)
	}
	for j, p := range list {
		switch p.Type {
		case "input_text", "output_text", "text":
			parts = append(parts, map[string]any{"type": "text", "text": p.Text})
		case "refusal":
			parts = append(parts, map[string]any{"type": "text", "text": p.Refusal})
		case "input_image":
			if role == "assistant" {
				return nil, false, invalid("%s.%d: an image is not allowed in an assistant message", at, j)
			}
			if p.ImageURL == "" {
				return nil, false, invalid("%s.%d: an input_image needs an image_url; files are not stored here", at, j)
			}
			img := map[string]any{"url": p.ImageURL}
			if p.Detail == "low" || p.Detail == "high" || p.Detail == "auto" {
				img["detail"] = p.Detail
			}
			hasImage = true
			parts = append(parts, map[string]any{"type": "image_url", "image_url": img})
		default:
			return nil, false, invalid("%s.%d: content parts of type %q are not supported here (text and input_image are)", at, j, p.Type)
		}
	}
	return parts, hasImage, nil
}

// responsesToolOutput is a call's output as the text of a `tool` message and
// its images, which most engines take in a user message only.
func responsesToolOutput(at string, raw json.RawMessage) (string, []map[string]any, *Error) {
	if absent(raw) {
		return "", nil, nil
	}
	parts, hasImage, err := responsesContent(at, "tool", raw)
	if err != nil || !hasImage {
		return joinText(parts), nil, err
	}
	var images []map[string]any
	for _, p := range parts {
		if p["type"] == "image_url" {
			images = append(images, p)
		}
	}
	return strings.TrimSpace(joinText(parts) + "\n\n" + imageMarker), images, nil
}

// ── the answer ──────────────────────────────────────────────────────────────

type responsesChatUsage struct {
	chatUsage
	PromptDetails struct {
		Cached int `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	CompletionDetails struct {
		Reasoning int `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
}

func (u *responsesChatUsage) responses() any {
	if u == nil {
		return nil
	}
	return map[string]any{
		"input_tokens": u.PromptTokens, "input_tokens_details": map[string]int{"cached_tokens": u.PromptDetails.Cached},
		"output_tokens": u.CompletionTokens, "output_tokens_details": map[string]int{"reasoning_tokens": u.CompletionDetails.Reasoning},
		"total_tokens": u.PromptTokens + u.CompletionTokens,
	}
}

// object is the response object around the output items. It repeats the
// request's settings, as OpenAI's does; the SDKs type them as present.
func (r ResponsesRequest) object(id string, at time.Time, status string, output []map[string]any, usage *responsesChatUsage) map[string]any {
	o := map[string]any{"instructions": nil, "max_output_tokens": nil, "metadata": map[string]any{}, "parallel_tool_calls": true, "temperature": nil,
		"text": map[string]any{"format": map[string]any{"type": "text"}}, "tool_choice": "auto", "tools": []any{}, "top_p": nil, "reasoning": nil, "truncation": "disabled", "user": nil}
	for k := range o {
		if v := r.echo[k]; !absent(v) {
			o[k] = v
		}
	}
	if output == nil {
		output = []map[string]any{}
	}
	maps.Copy(o, map[string]any{"id": id, "object": "response", "created_at": at.Unix(), "status": status, "background": false, "error": nil, "incomplete_details": nil,
		"model": r.Model, "output": output, "previous_response_id": nil, "store": false, "usage": usage.responses()})
	return o
}

// finishStatus is a chat finish_reason as a response's status and, when it is
// not complete, the reason.
func finishStatus(finish string) (status, reason string) {
	switch finish {
	case "length":
		return "incomplete", "max_output_tokens"
	case "content_filter":
		return "incomplete", "content_filter"
	}
	return "completed", ""
}

// lastStatus is item i's status: an answer that was cut was cut in its last item.
func lastStatus(i, n int, status string) string {
	if i == n-1 {
		return status
	}
	return "completed"
}

// responsesOut is one output item.
type responsesOut struct {
	kind   string // "reasoning" | "message" | "function_call" | "custom_tool_call"
	id     string
	text   strings.Builder // what it holds: the reasoning, the text or the arguments
	callID string
	tool   responsesTool
	index  int
	closed bool
}

func (r ResponsesRequest) callItem(tc chatToolCall) *responsesOut {
	o := &responsesOut{kind: "function_call", callID: tc.ID, tool: responsesTool{name: tc.Function.Name}}
	if t, ok := r.tools[tc.Function.Name]; ok {
		o.tool = t
	}
	if o.callID == "" {
		o.callID = "call_" + randID()
	}
	o.id = "fc_" + randID()
	if o.tool.custom {
		o.kind, o.id = "custom_tool_call", "ctc_"+randID()
	}
	return o
}

// input is a freeform tool's text, out of the one argument it was sent as. A
// model that wrote the text itself, with no JSON around it, is taken at its word.
func (o *responsesOut) input() string {
	var a struct {
		Input *string `json:"input"`
	}
	if json.Unmarshal([]byte(o.text.String()), &a) == nil && a.Input != nil {
		return *a.Input
	}
	return o.text.String()
}

// json is the item; open is one that is still being written.
func (o *responsesOut) json(open bool, status string) map[string]any {
	m := map[string]any{"type": o.kind, "id": o.id, "status": status}
	text := o.text.String()
	if open {
		text = ""
		m["status"] = "in_progress"
	}
	switch o.kind {
	case "reasoning":
		delete(m, "status")
		m["summary"], m["encrypted_content"] = []any{}, nil
		if !open {
			m["content"] = []any{map[string]any{"type": "reasoning_text", "text": text}}
		}
	case "message":
		m["role"], m["content"] = "assistant", []any{}
		if !open {
			m["content"] = []any{textPart(text)}
		}
	default:
		m["call_id"], m["name"] = o.callID, o.tool.name
		if o.tool.namespace != "" {
			m["namespace"] = o.tool.namespace
		}
		if o.kind == "custom_tool_call" {
			m["input"] = ""
			if !open {
				m["input"] = o.input()
			}
		} else {
			if !open && strings.TrimSpace(text) == "" {
				text = "{}"
			}
			m["arguments"] = text
		}
	}
	return m
}

func textPart(text string) map[string]any {
	return map[string]any{"type": "output_text", "text": text, "annotations": []any{}, "logprobs": []any{}}
}

// Answer translates an aggregated chat answer into a response. The engine's
// reasoning is a leading `reasoning` item.
func (r ResponsesRequest) Answer(chat []byte) ([]byte, error) {
	var resp struct {
		Created int64 `json:"created"`
		Choices []struct {
			Message struct {
				Content          *string        `json:"content"`
				ReasoningContent string         `json:"reasoning_content"`
				ToolCalls        []chatToolCall `json:"tool_calls"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage *responsesChatUsage `json:"usage"`
	}
	if err := json.Unmarshal(chat, &resp); err != nil {
		return nil, fmt.Errorf("read the chat answer: %w", err)
	}
	if len(resp.Choices) == 0 {
		return nil, errors.New("the chat answer has no choice")
	}
	c := resp.Choices[0]
	status, reason := finishStatus(c.FinishReason)
	var items []*responsesOut
	add := func(o *responsesOut, text string) {
		o.text.WriteString(text)
		items = append(items, o)
	}
	if t := c.Message.ReasoningContent; t != "" {
		add(&responsesOut{kind: "reasoning", id: "rs_" + randID()}, t)
	}
	if t := c.Message.Content; t != nil && *t != "" {
		add(&responsesOut{kind: "message", id: "msg_" + randID()}, *t)
	}
	for _, tc := range c.Message.ToolCalls {
		add(r.callItem(tc), tc.Function.Arguments)
	}
	out := make([]map[string]any, len(items))
	for i, o := range items {
		out[i] = o.json(false, lastStatus(i, len(items), status))
	}
	at := time.Now()
	if resp.Created > 0 {
		at = time.Unix(resp.Created, 0)
	}
	o := r.object("resp_"+randID(), at, status, out, resp.Usage)
	if reason != "" {
		o["incomplete_details"] = map[string]string{"reason": reason}
	}
	return json.Marshal(o)
}

// ResponsesStream rewrites a chat event stream into the Responses events as
// each chunk arrives: response.created and response.in_progress first, then
// for each item response.output_item.added, its deltas and
// response.output_item.done, and at the end response.completed,
// response.incomplete or response.failed, with the usage.
//
// The chat stream goes in through Write, split anywhere. Close ends it, as on
// MessagesStream: it writes the end a finish_reason is still waiting on.
type ResponsesStream struct {
	req ResponsesRequest
	w   io.Writer
	buf bytes.Buffer
	err error
	id  string
	at  time.Time
	seq int

	started, finished bool
	finish            string // a finish_reason waiting for its usage
	items             []*responsesOut
	open              *responsesOut // the reasoning or message item being written
	calls             map[int]*responsesOut
}

// NewStream writes the Responses events to w.
func (r ResponsesRequest) NewStream(w io.Writer) *ResponsesStream {
	return &ResponsesStream{req: r, w: w, id: "resp_" + randID(), at: time.Now(), calls: map[int]*responsesOut{}}
}

// Write takes the next bytes of the chat stream. It returns the first error
// writing to w met.
func (s *ResponsesStream) Write(p []byte) (int, error) {
	eachData(&s.buf, p, s.chunk)
	return len(p), s.err
}

// Close ends the stream: it writes the end a finish_reason is still waiting
// on. It does not close w.
func (s *ResponsesStream) Close() error {
	if s.finish != "" && !s.finished {
		s.end(nil)
	}
	return s.err
}

// Fail ends the stream with response.failed: the answer broke off, and the
// status line is long gone.
func (s *ResponsesStream) Fail(code, message string) error {
	if !s.finished {
		s.start()
		s.finished = true
		o := s.req.object(s.id, s.at, "failed", nil, nil)
		o["error"] = map[string]string{"code": code, "message": message}
		s.emit("response.failed", map[string]any{"response": o})
	}
	return s.err
}

// Finished says the stream reached its last event.
func (s *ResponsesStream) Finished() bool { return s.finished }

func (s *ResponsesStream) emit(typ string, v map[string]any) {
	v["type"], v["sequence_number"] = typ, s.seq
	s.seq++
	b, _ := json.Marshal(v)
	if _, err := fmt.Fprintf(s.w, "event: %s\ndata: %s\n\n", typ, b); err != nil && s.err == nil {
		s.err = fmt.Errorf("write the %s event: %w", typ, err)
	}
}

func (s *ResponsesStream) start() {
	if s.started {
		return
	}
	s.started = true
	s.emit("response.created", map[string]any{"response": s.req.object(s.id, s.at, "in_progress", nil, nil)})
	s.emit("response.in_progress", map[string]any{"response": s.req.object(s.id, s.at, "in_progress", nil, nil)})
}

func (s *ResponsesStream) chunk(data string) {
	if s.finished {
		return
	}
	if data == "[DONE]" {
		_ = s.Close() // the error is kept in s.err
		return
	}
	var c struct {
		Choices []struct {
			Delta struct {
				Content          string         `json:"content"`
				ReasoningContent string         `json:"reasoning_content"`
				ToolCalls        []chatToolCall `json:"tool_calls"`
			} `json:"delta"`
			FinishReason *string `json:"finish_reason"`
		} `json:"choices"`
		Usage *responsesChatUsage `json:"usage"`
		Error *struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(data), &c); err != nil {
		return
	}
	if c.Error != nil {
		_ = s.Fail("server_error", c.Error.Message)
		return
	}
	if s.finish != "" { // only the usage is still to come
		if c.Usage != nil {
			s.end(c.Usage)
		}
		return
	}
	s.start()
	if len(c.Choices) == 0 {
		return
	}
	ch := c.Choices[0]
	if t := ch.Delta.ReasoningContent; t != "" {
		s.text("reasoning", "rs_", t)
	}
	if t := ch.Delta.Content; t != "" {
		s.text("message", "msg_", t)
	}
	for k, tc := range ch.Delta.ToolCalls {
		idx := k
		if tc.Index != nil {
			idx = *tc.Index
		}
		o := s.calls[idx]
		if o == nil {
			s.close(s.open, "completed")
			o = s.req.callItem(tc)
			s.calls[idx] = o
			s.add(o)
		}
		if a := tc.Function.Arguments; a != "" {
			o.text.WriteString(a)
			if o.kind == "function_call" { // a freeform input is known when its JSON is whole
				s.emit("response.function_call_arguments.delta", map[string]any{"item_id": o.id, "output_index": o.index, "delta": a})
			}
		}
	}
	if ch.FinishReason != nil {
		s.finish = cmp.Or(*ch.FinishReason, "stop")
		if c.Usage != nil {
			s.end(c.Usage)
		}
	}
}

// text adds to the reasoning or message item, and opens one when another kind is open.
func (s *ResponsesStream) text(kind, prefix, t string) {
	if s.open == nil || s.open.kind != kind {
		s.close(s.open, "completed")
		s.open = &responsesOut{kind: kind, id: prefix + randID()}
		s.add(s.open)
		if kind == "message" {
			s.emit("response.content_part.added", map[string]any{"item_id": s.open.id, "output_index": s.open.index, "content_index": 0, "part": textPart("")})
		}
	}
	o := s.open
	o.text.WriteString(t)
	ev := map[string]any{"item_id": o.id, "output_index": o.index, "content_index": 0, "delta": t}
	if kind == "message" {
		ev["logprobs"] = []any{}
		s.emit("response.output_text.delta", ev)
		return
	}
	s.emit("response.reasoning_text.delta", ev)
}

func (s *ResponsesStream) add(o *responsesOut) {
	o.index = len(s.items)
	s.items = append(s.items, o)
	s.emit("response.output_item.added", map[string]any{"output_index": o.index, "item": o.json(true, "")})
}

// close ends an item, once.
func (s *ResponsesStream) close(o *responsesOut, status string) {
	if o == nil || o.closed {
		return
	}
	o.closed = true
	if s.open == o {
		s.open = nil
	}
	item := o.json(false, status)
	at := func(v map[string]any) map[string]any {
		v["item_id"], v["output_index"] = o.id, o.index
		return v
	}
	switch o.kind {
	case "reasoning":
		s.emit("response.reasoning_text.done", at(map[string]any{"content_index": 0, "text": o.text.String()}))
	case "message":
		s.emit("response.output_text.done", at(map[string]any{"content_index": 0, "text": o.text.String(), "logprobs": []any{}}))
		s.emit("response.content_part.done", at(map[string]any{"content_index": 0, "part": textPart(o.text.String())}))
	case "function_call":
		s.emit("response.function_call_arguments.done", at(map[string]any{"name": o.tool.name, "arguments": item["arguments"]}))
	case "custom_tool_call":
		s.emit("response.custom_tool_call_input.delta", at(map[string]any{"delta": item["input"]}))
		s.emit("response.custom_tool_call_input.done", at(map[string]any{"input": item["input"]}))
	}
	s.emit("response.output_item.done", map[string]any{"output_index": o.index, "item": item})
}

func (s *ResponsesStream) end(u *responsesChatUsage) {
	status, reason := finishStatus(s.finish)
	out := make([]map[string]any, len(s.items))
	for i, o := range s.items {
		st := lastStatus(i, len(s.items), status)
		s.close(o, st)
		out[i] = o.json(false, st)
	}
	s.finished = true
	o := s.req.object(s.id, s.at, status, out, u)
	if reason != "" {
		o["incomplete_details"] = map[string]string{"reason": reason}
	}
	s.emit("response."+status, map[string]any{"response": o})
}
