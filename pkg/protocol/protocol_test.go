package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
)

// chatShape is the part of a chat request the tests read.
type chatShape struct {
	Messages []struct {
		Role       string          `json:"role"`
		Content    json.RawMessage `json:"content"`
		ToolCalls  json.RawMessage `json:"tool_calls"`
		ToolCallID string          `json:"tool_call_id"`
	} `json:"messages"`
	MaxTokens         int             `json:"max_tokens"`
	Stream            bool            `json:"stream"`
	Stop              []string        `json:"stop"`
	TopK              int             `json:"top_k"`
	User              string          `json:"user"`
	Tools             json.RawMessage `json:"tools"`
	ToolChoice        json.RawMessage `json:"tool_choice"`
	ParallelToolCalls *bool           `json:"parallel_tool_calls"`
	ReasoningEffort   string          `json:"reasoning_effort"`
	ResponseFormat    json.RawMessage `json:"response_format"`
}

func translate(t *testing.T, body string) (Request, chatShape) {
	t.Helper()
	req, perr := MessagesToChat([]byte(body), false)
	if perr != nil {
		t.Fatalf("translate: %v", perr)
	}
	var got chatShape
	if err := json.Unmarshal(req.Chat, &got); err != nil {
		t.Fatal(err)
	}
	return req, got
}

func roles(c chatShape) string {
	var r []string
	for _, m := range c.Messages {
		r = append(r, m.Role)
	}
	return strings.Join(r, ",")
}

// A Messages request with every translated field becomes the chat request an
// OpenAI-shaped client would have sent (T19.3).
func TestRequestTranslates(t *testing.T) {
	req, got := translate(t, `{
		"model":"m","max_tokens":64,"stream":true,"temperature":0.2,"top_p":0.9,"top_k":40,
		"stop_sequences":["END"],"metadata":{"user_id":"u-7"},
		"system":[{"type":"text","text":"Be brief."},{"type":"text","text":"Use tools."}],
		"tools":[{"name":"get_weather","description":"Weather now","input_schema":{"type":"object","properties":{"city":{"type":"string"}}}}],
		"tool_choice":{"type":"any","disable_parallel_tool_use":true},
		"messages":[
			{"role":"user","content":[{"type":"text","text":"What is this, and the weather?"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"iVBORw0"}}]},
			{"role":"assistant","content":[{"type":"text","text":"Checking."},{"type":"tool_use","id":"toolu_1","name":"get_weather","input":{"city":"Paris"}}]},
			{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":[{"type":"text","text":"18C"}]},{"type":"text","text":"Thanks"}]}
		]}`)
	if req.Model != "m" || !req.Stream || req.Thinking {
		t.Fatalf("model=%q stream=%v thinking=%v", req.Model, req.Stream, req.Thinking)
	}
	if roles(got) != "system,user,assistant,tool,user" {
		t.Fatalf("roles %s in %s", roles(got), req.Chat)
	}
	if string(got.Messages[0].Content) != `"Be brief.\n\nUse tools."` {
		t.Errorf("system = %s", got.Messages[0].Content)
	}
	if !strings.Contains(string(got.Messages[1].Content), `"url":"data:image/png;base64,iVBORw0"`) {
		t.Errorf("image part = %s", got.Messages[1].Content)
	}
	if !strings.Contains(string(got.Messages[2].ToolCalls), `"id":"toolu_1"`) || !strings.Contains(string(got.Messages[2].ToolCalls), `"arguments":"{\"city\":\"Paris\"}"`) {
		t.Errorf("tool call = %s", got.Messages[2].ToolCalls)
	}
	if got.Messages[3].ToolCallID != "toolu_1" || string(got.Messages[3].Content) != `"18C"` {
		t.Errorf("tool result = %+v", got.Messages[3])
	}
	if got.MaxTokens != 64 || !got.Stream || got.Stop[0] != "END" || got.TopK != 40 || got.User != "u-7" {
		t.Errorf("scalars = %+v", got)
	}
	if !strings.Contains(string(got.Tools), `"parameters":{"type":"object"`) || string(got.ToolChoice) != `"required"` || got.ParallelToolCalls == nil || *got.ParallelToolCalls {
		t.Errorf("tools %s choice %s parallel %v", got.Tools, got.ToolChoice, got.ParallelToolCalls)
	}

	// count_tokens: no max_tokens needed, a one-token unstreamed generation.
	cnt, perr := MessagesToChat([]byte(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`), true)
	if perr != nil || cnt.Stream || !strings.Contains(string(cnt.Chat), `"max_tokens":1`) || strings.Contains(string(cnt.Chat), `"stream"`) {
		t.Fatalf("count: %v stream=%v %s", perr, cnt.Stream, cnt.Chat)
	}
}

// What a model endpoint cannot serve, and what would change the answer, is
// refused in Anthropic's envelope, naming the field — never dropped.
func TestRequestRefusals(t *testing.T) {
	msgs := `"messages":[{"role":"user","content":"hi"}]`
	for name, tc := range map[string]struct{ body, names string }{
		"no max_tokens":         {`{"model":"m",` + msgs + `}`, "max_tokens"},
		"mcp_servers":           {`{"model":"m","max_tokens":5,"mcp_servers":[],` + msgs + `}`, "mcp_servers"},
		"container":             {`{"model":"m","max_tokens":5,"container":"c-1",` + msgs + `}`, "container"},
		"web search":            {`{"model":"m","max_tokens":5,"tools":[{"type":"web_search_20250305","name":"web_search"}],` + msgs + `}`, "web_search_20250305"},
		"code execution":        {`{"model":"m","max_tokens":5,"tools":[{"type":"code_execution_20250825","name":"code_execution"}],` + msgs + `}`, "code_execution_20250825"},
		"computer":              {`{"model":"m","max_tokens":5,"tools":[{"type":"computer_20250124","name":"computer","display_width_px":1024,"display_height_px":768}],` + msgs + `}`, "computer_20250124"},
		"bash":                  {`{"model":"m","max_tokens":5,"tools":[{"type":"bash_20250124","name":"bash"}],` + msgs + `}`, "bash_20250124"},
		"text editor":           {`{"model":"m","max_tokens":5,"tools":[{"type":"text_editor_20250728","name":"str_replace_based_edit_tool"}],` + msgs + `}`, "text_editor_20250728"},
		"tool with no schema":   {`{"model":"m","max_tokens":5,"tools":[{"name":"x"}],` + msgs + `}`, "input_schema"},
		"image by url":          {`{"model":"m","max_tokens":5,"messages":[{"role":"user","content":[{"type":"image","source":{"type":"url","url":"https://x/y.png"}}]}]}`, "base64"},
		"document":              {`{"model":"m","max_tokens":5,"messages":[{"role":"user","content":[{"type":"document","source":{"type":"text","data":"x"}}]}]}`, "document"},
		"no messages":           {`{"model":"m","max_tokens":5,"messages":[]}`, "messages"},
		"unknown role":          {`{"model":"m","max_tokens":5,"messages":[{"role":"tool","content":"hi"}]}`, "role"},
		"tool_use in user":      {`{"model":"m","max_tokens":5,"messages":[{"role":"user","content":[{"type":"tool_use","id":"t","name":"n","input":{}}]}]}`, "tool_use"},
		"thinking in user":      {`{"model":"m","max_tokens":5,"messages":[{"role":"user","content":[{"type":"thinking","thinking":"x","signature":"s"}]}]}`, "thinking"},
		"unknown thinking type": {`{"model":"m","max_tokens":5,"thinking":{"type":"deep"},` + msgs + `}`, "thinking.type"},
		"unknown effort":        {`{"model":"m","max_tokens":5,"output_config":{"effort":"extreme"},` + msgs + `}`, "output_config.effort"},
		"unservable format":     {`{"model":"m","max_tokens":5,"output_config":{"format":{"type":"regex"}},` + msgs + `}`, "output_config.format"},
		"image in system turn":  {`{"model":"m","max_tokens":5,"messages":[{"role":"system","content":[{"type":"image"}]},{"role":"user","content":"hi"}]}`, "messages.0.content"},
		"tool result image url": {`{"model":"m","max_tokens":5,"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":[{"type":"image","source":{"type":"url","url":"https://x/y.png"}}]}]}]}`, "content.0.content.0.source"},
		"tool result document":  {`{"model":"m","max_tokens":5,"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":[{"type":"document"}]}]}]}`, "tool result"},
	} {
		_, perr := MessagesToChat([]byte(tc.body), false)
		if perr == nil || perr.Status != http.StatusBadRequest || perr.Type != "invalid_request_error" || !strings.Contains(perr.Message, tc.names) {
			t.Errorf("%s: %+v, want a 400 invalid_request_error naming %q", name, perr, tc.names)
		}
	}
}

// What Claude Code sends every turn is served (GW14): each row is one field
// it sends, and what the chat request carries for it.
func TestClaudeCodeFieldsAreServed(t *testing.T) {
	msgs := `"messages":[{"role":"user","content":"hi"}]`
	for _, tc := range []struct {
		name, body string
		check      func(t *testing.T, req Request, c chatShape)
	}{
		{"thinking adaptive", `{"model":"m","max_tokens":5,"thinking":{"type":"adaptive"},` + msgs + `}`,
			func(t *testing.T, req Request, _ chatShape) {
				if !req.Thinking {
					t.Error("adaptive thinking: Request.Thinking is false")
				}
			}},
		{"thinking enabled with a budget", `{"model":"m","max_tokens":5,"thinking":{"type":"enabled","budget_tokens":1024},` + msgs + `}`,
			func(t *testing.T, req Request, _ chatShape) {
				if !req.Thinking || strings.Contains(string(req.Chat), "budget") {
					t.Errorf("thinking=%v chat %s", req.Thinking, req.Chat)
				}
			}},
		{"thinking disabled", `{"model":"m","max_tokens":5,"thinking":{"type":"disabled"},` + msgs + `}`,
			func(t *testing.T, req Request, _ chatShape) {
				if req.Thinking {
					t.Error("disabled thinking: Request.Thinking is true")
				}
			}},
		{"output_config effort low", `{"model":"m","max_tokens":5,"output_config":{"effort":"low"},` + msgs + `}`,
			func(t *testing.T, _ Request, c chatShape) {
				if c.ReasoningEffort != "low" {
					t.Errorf("reasoning_effort %q", c.ReasoningEffort)
				}
			}},
		{"output_config effort max", `{"model":"m","max_tokens":5,"output_config":{"effort":"max"},` + msgs + `}`,
			func(t *testing.T, _ Request, c chatShape) {
				if c.ReasoningEffort != "high" {
					t.Errorf("reasoning_effort %q", c.ReasoningEffort)
				}
			}},
		{"output_config format", `{"model":"m","max_tokens":5,"output_config":{"format":{"type":"json_schema","schema":{"type":"object"}}},` + msgs + `}`,
			func(t *testing.T, _ Request, c chatShape) {
				if string(c.ResponseFormat) != `{"json_schema":{"name":"output","schema":{"type":"object"}},"type":"json_schema"}` {
					t.Errorf("response_format %s", c.ResponseFormat)
				}
			}},
		{"context_management", `{"model":"m","max_tokens":5,"context_management":{"edits":[{"type":"clear_tool_uses_20250919"}]},` + msgs + `}`,
			func(t *testing.T, req Request, _ chatShape) {
				if strings.Contains(string(req.Chat), "context_management") || strings.Contains(string(req.Chat), "edits") {
					t.Errorf("context_management reached the chat request: %s", req.Chat)
				}
			}},
		{"system turn in place", `{"model":"m","max_tokens":5,"system":"S","messages":[{"role":"user","content":"a"},{"role":"system","content":[{"type":"text","text":"mode"}]},{"role":"user","content":"b"}]}`,
			func(t *testing.T, _ Request, c chatShape) {
				if roles(c) != "system,user,system,user" || string(c.Messages[2].Content) != `"mode"` {
					t.Errorf("roles %s, turn %s", roles(c), c.Messages[2].Content)
				}
			}},
		{"signed thinking in history", `{"model":"m","max_tokens":5,"messages":[{"role":"user","content":"a"},{"role":"assistant","content":[{"type":"thinking","thinking":"secret","signature":"sig"},{"type":"redacted_thinking","data":"xyz"},{"type":"text","text":"answer"}]},{"role":"user","content":"b"}]}`,
			func(t *testing.T, req Request, c chatShape) {
				if roles(c) != "user,assistant,user" || string(c.Messages[1].Content) != `"answer"` || strings.Contains(string(req.Chat), "secret") || strings.Contains(string(req.Chat), "sig") {
					t.Errorf("roles %s chat %s", roles(c), req.Chat)
				}
			}},
		{"a turn of thinking only", `{"model":"m","max_tokens":5,"messages":[{"role":"user","content":"a"},{"role":"assistant","content":[{"type":"thinking","thinking":"t","signature":"s"}]},{"role":"user","content":"b"}]}`,
			func(t *testing.T, _ Request, c chatShape) {
				if roles(c) != "user,user" {
					t.Errorf("roles %s", roles(c))
				}
			}},
		{"image in a tool result", `{"model":"m","max_tokens":5,"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"a","name":"Read","input":{}},{"type":"tool_use","id":"b","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":[{"type":"text","text":"shot.png"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"AAA"}}]},{"type":"tool_result","tool_use_id":"b","content":[{"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":"BBB"}}]}]}]}`,
			func(t *testing.T, _ Request, c chatShape) {
				if roles(c) != "assistant,tool,tool,user" {
					t.Fatalf("roles %s", roles(c))
				}
				if string(c.Messages[1].Content) != `"shot.png\n\n[image attached below]"` || string(c.Messages[2].Content) != `"[image attached below]"` {
					t.Errorf("tool messages %s / %s", c.Messages[1].Content, c.Messages[2].Content)
				}
				if string(c.Messages[3].Content) != `[{"image_url":{"url":"data:image/png;base64,AAA"},"type":"image_url"},{"image_url":{"url":"data:image/jpeg;base64,BBB"},"type":"image_url"}]` {
					t.Errorf("user message %s", c.Messages[3].Content)
				}
			}},
		{"cache_control everywhere", `{"model":"m","max_tokens":5,"system":[{"type":"text","text":"S","cache_control":{"type":"ephemeral"}}],"tools":[{"name":"t","input_schema":{"type":"object"},"cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":[{"type":"text","text":"a","cache_control":{"type":"ephemeral","ttl":"1h"}}]}]}`,
			func(t *testing.T, req Request, _ chatShape) {
				if strings.Contains(string(req.Chat), "cache_control") || strings.Contains(string(req.Chat), "ephemeral") {
					t.Errorf("cache_control reached the chat request: %s", req.Chat)
				}
			}},
		{"unknown top-level field", `{"model":"m","max_tokens":5,"frobnicate":1,"service_tier":"auto",` + msgs + `}`,
			func(t *testing.T, req Request, _ chatShape) {
				if strings.Contains(string(req.Chat), "frobnicate") || strings.Contains(string(req.Chat), "service_tier") {
					t.Errorf("an unknown field reached the chat request: %s", req.Chat)
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, c := translate(t, tc.body)
			tc.check(t, req, c)
		})
	}
}

// A request as Claude Code sends it — system blocks with cache_control,
// adaptive thinking, effort, context management, tools, a tool round trip, a
// system turn and a signed thinking block in the history — translates with no
// error into the chat request the engine needs.
func TestClaudeCodeRequestFixture(t *testing.T) {
	body, err := os.ReadFile("testdata/claude-code-request.json")
	if err != nil {
		t.Fatal(err)
	}
	req, got := translate(t, string(body))
	if req.Model != "qwen3-coder" || !req.Stream || !req.Thinking {
		t.Fatalf("model=%q stream=%v thinking=%v", req.Model, req.Stream, req.Thinking)
	}
	if roles(got) != "system,user,assistant,tool,tool,user,system,user" {
		t.Fatalf("roles %s in %s", roles(got), req.Chat)
	}
	if !strings.HasPrefix(string(got.Messages[0].Content), `"You are Claude Code`) {
		t.Errorf("system = %s", got.Messages[0].Content)
	}
	if string(got.Messages[2].Content) != `"Let me read it."` || !strings.Contains(string(got.Messages[2].ToolCalls), `"id":"toolu_01A"`) {
		t.Errorf("assistant = %s calls %s", got.Messages[2].Content, got.Messages[2].ToolCalls)
	}
	if got.Messages[3].ToolCallID != "toolu_01A" || !strings.Contains(string(got.Messages[3].Content), "package main") {
		t.Errorf("tool result = %+v", got.Messages[3])
	}
	// The second result is a screenshot: its tool message says so, and the
	// image rides the user message right after it.
	if got.Messages[4].ToolCallID != "toolu_01B" || string(got.Messages[4].Content) != `"[image attached below]"` {
		t.Errorf("image tool result = %+v", got.Messages[4])
	}
	if string(got.Messages[5].Content) != `[{"image_url":{"url":"data:image/png;base64,iVBORw0KGgo="},"type":"image_url"}]` {
		t.Errorf("image user message = %s", got.Messages[5].Content)
	}
	if string(got.Messages[6].Content) != `"The user switched to plan mode."` {
		t.Errorf("system turn = %s", got.Messages[6].Content)
	}
	if got.ReasoningEffort != "high" || got.MaxTokens != 32000 || !got.Stream || !strings.HasPrefix(got.User, "user_") {
		t.Errorf("scalars %+v", got)
	}
	var tools []struct {
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if err := json.Unmarshal(got.Tools, &tools); err != nil || len(tools) != 2 || tools[0].Function.Name != "Read" || tools[1].Function.Name != "Bash" {
		t.Errorf("tools %s", got.Tools)
	}
	for _, leaked := range []string{"cache_control", "signature", "I should read main.go", "context_management", "metadata", "thinking"} {
		if strings.Contains(string(req.Chat), leaked) {
			t.Errorf("%q reached the chat request: %s", leaked, req.Chat)
		}
	}
}

func TestChatToMessage(t *testing.T) {
	chat := []byte(`{"model":"m2","choices":[{"message":{"content":"Let me check.","reasoning_content":"Paris, so weather.",
		"tool_calls":[{"id":"call_9","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]},
		"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":12,"completion_tokens":5}}`)
	type answer struct {
		ID         string `json:"id"`
		Type       string `json:"type"`
		Model      string `json:"model"`
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type      string          `json:"type"`
			Text      string          `json:"text"`
			Thinking  string          `json:"thinking"`
			Signature *string         `json:"signature"`
			ID        string          `json:"id"`
			Input     json.RawMessage `json:"input"`
		} `json:"content"`
		Usage struct {
			In  int `json:"input_tokens"`
			Out int `json:"output_tokens"`
		} `json:"usage"`
	}
	read := func(thinking bool) answer {
		raw, err := ChatToMessage(chat, "m", thinking)
		if err != nil {
			t.Fatal(err)
		}
		var a answer
		if err := json.Unmarshal(raw, &a); err != nil {
			t.Fatal(err)
		}
		return a
	}
	a := read(true)
	if !strings.HasPrefix(a.ID, "msg_") || a.Type != "message" || a.Model != "m2" || a.StopReason != "tool_use" || a.Usage.In != 12 || a.Usage.Out != 5 {
		t.Errorf("envelope %+v", a)
	}
	if len(a.Content) != 3 || a.Content[0].Type != "thinking" || a.Content[0].Thinking != "Paris, so weather." || a.Content[0].Signature == nil ||
		a.Content[1].Text != "Let me check." || a.Content[2].ID != "call_9" || string(a.Content[2].Input) != `{"city":"Paris"}` {
		t.Errorf("content %+v", a.Content)
	}
	if a := read(false); len(a.Content) != 2 || a.Content[0].Type != "text" {
		t.Errorf("thinking off: content %+v", a.Content)
	}
	if _, err := ChatToMessage([]byte("not json"), "m", false); err == nil {
		t.Error("a broken answer translated")
	}
}

// event is one Anthropic event as the stream tests read it.
type event struct {
	name string
	data map[string]any
}

func events(t *testing.T, out string) []event {
	t.Helper()
	var evs []event
	for _, raw := range strings.Split(strings.TrimSpace(out), "\n\n") {
		lines := strings.SplitN(raw, "\n", 2)
		if len(lines) != 2 {
			t.Fatalf("event %q", raw)
		}
		var d map[string]any
		if err := json.Unmarshal([]byte(strings.TrimPrefix(lines[1], "data: ")), &d); err != nil {
			t.Fatalf("event %q: %v", raw, err)
		}
		name := strings.TrimPrefix(lines[0], "event: ")
		if d["type"] != name {
			t.Fatalf("event %q: type %v", raw, d["type"])
		}
		evs = append(evs, event{name, d})
	}
	return evs
}

// summary is one line per event: its name, then what tells it apart.
func summary(evs []event) string {
	var lines []string
	for _, e := range evs {
		s := e.name
		if b, ok := e.data["content_block"].(map[string]any); ok {
			s += " " + b["type"].(string)
			if b["type"] == "thinking" {
				if _, has := b["signature"]; !has {
					s += " (no signature field)"
				}
			}
		}
		if d, ok := e.data["delta"].(map[string]any); ok {
			for _, k := range []string{"text", "thinking", "partial_json", "stop_reason"} {
				if v, ok := d[k].(string); ok {
					s += " " + v
				}
			}
		}
		if i, ok := e.data["index"].(float64); ok {
			s += " #" + string(rune('0'+int(i)))
		}
		if u, ok := e.data["usage"].(map[string]any); ok && e.name == "message_delta" {
			b, _ := json.Marshal(u)
			s += " " + string(b)
		}
		lines = append(lines, s)
	}
	return strings.Join(lines, "\n")
}

// chatStream is a reasoning model's answer as a chat server streams it:
// thinking, then text, then one tool call in fragments, then the finish with
// usage and [DONE].
const chatStream = `data: {"model":"m2","choices":[{"index":0,"delta":{"role":"assistant"}}]}

data: {"choices":[{"index":0,"delta":{"reasoning_content":"Weather "}}]}

data: {"choices":[{"index":0,"delta":{"reasoning_content":"needs a tool."}}]}

data: {"choices":[{"index":0,"delta":{"content":"Let me "}}]}

data: {"choices":[{"index":0,"delta":{"content":"check."}}]}

data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_9","type":"function","function":{"name":"get_weather","arguments":""}}]}}]}

data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":"}}]}}]}

data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"Paris\"}"}}]}}]}

data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":12,"completion_tokens":5,"total_tokens":17}}

data: [DONE]

`

func TestMessagesStream(t *testing.T) {
	want := `message_start
ping
content_block_start thinking #0
content_block_delta Weather  #0
content_block_delta needs a tool. #0
content_block_stop #0
content_block_start text #1
content_block_delta Let me  #1
content_block_delta check. #1
content_block_stop #1
content_block_start tool_use #2
content_block_delta {"city": #2
content_block_delta "Paris"} #2
content_block_stop #2
message_delta tool_use {"input_tokens":12,"output_tokens":5}
message_stop`
	// Fed one byte at a time, so no event arrives whole.
	var out bytes.Buffer
	s := NewMessagesStream(&out, "m", true)
	for i := range len(chatStream) {
		if _, err := s.Write([]byte{chatStream[i]}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil || !s.Finished() {
		t.Fatalf("close: %v finished=%v", err, s.Finished())
	}
	evs := events(t, out.String())
	if got := summary(evs); got != want {
		t.Errorf("events\n got:\n%s\nwant:\n%s", got, want)
	}
	if m := evs[0].data["message"].(map[string]any); m["model"] != "m2" || !strings.HasPrefix(m["id"].(string), "msg_") {
		t.Errorf("message_start %v", m)
	}
	if tu := evs[10].data["content_block"].(map[string]any); tu["id"] != "call_9" || tu["name"] != "get_weather" {
		t.Errorf("tool_use block %v", tu)
	}
	if strings.Contains(out.String(), "[DONE]") || strings.Contains(out.String(), "reasoning_content") {
		t.Errorf("a chat chunk leaked into the Anthropic stream: %s", out.String())
	}

	// Thinking off: the reasoning is left out and the blocks renumber.
	out.Reset()
	s = NewMessagesStream(&out, "m", false)
	_, _ = s.Write([]byte(chatStream))
	_ = s.Close()
	if got := summary(events(t, out.String())); strings.Contains(got, "thinking") || !strings.Contains(got, "content_block_start text #0") {
		t.Errorf("thinking off:\n%s", got)
	}
}

// An OpenAI server sends the usage in a chunk of its own after the finish
// (stream_options.include_usage): the message_delta waits for it. A stream
// with no usage at all still ends, on [DONE] or on Close.
func TestMessagesStreamUsageAfterTheFinish(t *testing.T) {
	head := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\r\n\r\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"length\"}]}\r\n\r\n"
	for name, tc := range map[string]struct {
		tail, want string
	}{
		"usage chunk": {"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n", `message_delta max_tokens {"input_tokens":3,"output_tokens":1}`},
		"done only":   {"data: [DONE]\n\n", `message_delta max_tokens {"output_tokens":0}`},
		"cut short":   {"", `message_delta max_tokens {"output_tokens":0}`},
	} {
		var out bytes.Buffer
		s := NewMessagesStream(&out, "m", false)
		_, _ = s.Write([]byte(head + tc.tail))
		_ = s.Close()
		got := summary(events(t, out.String()))
		if !strings.HasSuffix(got, tc.want+"\nmessage_stop") || strings.Count(got, "message_stop") != 1 {
			t.Errorf("%s:\n%s", name, got)
		}
	}
}

// An error chunk mid-stream becomes Anthropic's error event and ends it.
func TestMessagesStreamError(t *testing.T) {
	var out bytes.Buffer
	s := NewMessagesStream(&out, "m", false)
	_, _ = s.Write([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {\"error\":{\"type\":\"server_error\",\"message\":\"engine died\"}}\n\n"))
	_ = s.Close()
	evs := events(t, out.String())
	last := evs[len(evs)-1]
	if last.name != "error" || last.data["error"].(map[string]any)["message"] != "engine died" || !s.Finished() {
		t.Errorf("events %s", summary(evs))
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("client gone") }

func TestMessagesStreamReportsAWriteError(t *testing.T) {
	s := NewMessagesStream(failingWriter{}, "m", false)
	if _, err := s.Write([]byte(chatStream)); err == nil || !strings.Contains(err.Error(), "client gone") {
		t.Errorf("err = %v", err)
	}
}

func TestErrorTypeAndBody(t *testing.T) {
	for status, typ := range map[int]string{400: "invalid_request_error", 401: "authentication_error", 403: "permission_error",
		404: "not_found_error", 413: "request_too_large", 429: "rate_limit_error", 500: "api_error", 502: "api_error", 503: "overloaded_error"} {
		if got := ErrorType(status); got != typ {
			t.Errorf("ErrorType(%d) = %q, want %q", status, got, typ)
		}
	}
	if got := string(NewError(404, "no such model").Body()); got != `{"error":{"message":"no such model","type":"not_found_error"},"type":"error"}` {
		t.Errorf("body %s", got)
	}
}
