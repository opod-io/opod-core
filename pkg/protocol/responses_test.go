package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

func responses(t *testing.T, body string) (ResponsesRequest, chatShape) {
	t.Helper()
	req, perr := ResponsesToChat([]byte(body))
	if perr != nil {
		t.Fatalf("translate: %v", perr)
	}
	var got chatShape
	if err := json.Unmarshal(req.Chat, &got); err != nil {
		t.Fatal(err)
	}
	return req, got
}

func functions(t *testing.T, c chatShape) []string {
	t.Helper()
	var ts []struct {
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if len(c.Tools) > 0 {
		if err := json.Unmarshal(c.Tools, &ts); err != nil {
			t.Fatal(err)
		}
	}
	var out []string
	for _, x := range ts {
		out = append(out, x.Function.Name)
	}
	return out
}

// The second request of a turn as Codex CLI 0.180.0 sends it (recorded, its
// texts shortened): a tool call and its result are in the input.
func TestCodexRequest(t *testing.T) {
	raw, err := os.ReadFile("testdata/codex-request.json")
	if err != nil {
		t.Fatal(err)
	}
	req, got := responses(t, string(raw))
	if !req.Stream || req.Model != "local-coder" || roles(got) != "system,user,user,assistant,tool" {
		t.Fatalf("model %q stream %v roles %s", req.Model, req.Stream, roles(got))
	}
	if s := string(got.Messages[0].Content); !strings.Contains(s, "coding agent") || !strings.Contains(s, "skills_instructions") {
		t.Errorf("the developer messages are one system message: %s", s)
	}
	fns := functions(t, got)
	for _, want := range []string{"exec_command", "goals__create_goal", "multi_agent_v1__spawn_agent"} {
		if !slices.Contains(fns, want) {
			t.Errorf("no tool %s in %v", want, fns)
		}
	}
	if s := string(req.Chat); strings.Contains(s, "web_search") {
		t.Error("the search OpenAI runs went to the model")
	}
	if m := got.Messages[3]; !strings.Contains(string(m.ToolCalls), `"id":"call_1"`) || got.Messages[4].ToolCallID != "call_1" {
		t.Errorf("the call and its result: %s, %s", m.ToolCalls, got.Messages[4].ToolCallID)
	}
}

func TestResponsesRequestTranslates(t *testing.T) {
	_, got := responses(t, `{"model":"m","instructions":"Be brief.","max_output_tokens":64,"user":"u-7","reasoning":{"effort":"xhigh"},
		"text":{"format":{"type":"json_schema","name":"out","schema":{"type":"object"},"strict":true},"verbosity":"low"},
		"tools":[{"type":"function","name":"look","parameters":{"type":"object"}},{"type":"custom","name":"apply_patch","description":"Edit files.","format":{"type":"grammar","syntax":"lark","definition":"start: patch"}}],
		"tool_choice":{"type":"custom","name":"apply_patch"},"parallel_tool_calls":false,
		"input":[
			{"role":"user","content":"look at both"},
			{"type":"reasoning","summary":[],"encrypted_content":"x"},
			{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Looking."}]},
			{"type":"function_call","call_id":"c1","name":"look","arguments":""},
			{"type":"custom_tool_call","call_id":"c2","name":"apply_patch","input":"*** Begin"},
			{"type":"function_call_output","call_id":"c1","output":[{"type":"input_text","text":"a shot"},{"type":"input_image","image_url":"data:image/png;base64,iVBORw0"}]},
			{"type":"custom_tool_call_output","call_id":"c2","output":"ok"},
			{"role":"developer","content":"Now answer."}]}`)
	if roles(got) != "system,user,assistant,tool,tool,user,system" {
		t.Fatalf("roles %s", roles(got))
	}
	if string(got.Messages[2].Content) != `"Looking."` || !strings.Contains(string(got.Messages[2].ToolCalls), `"arguments":"{\"input\":\"*** Begin\"}"`) || !strings.Contains(string(got.Messages[2].ToolCalls), `"arguments":"{}"`) {
		t.Errorf("text and calls are one assistant message: %s %s", got.Messages[2].Content, got.Messages[2].ToolCalls)
	}
	if !strings.Contains(string(got.Messages[3].Content), imageMarker) || !strings.Contains(string(got.Messages[5].Content), "iVBORw0") {
		t.Errorf("a result's image follows the results: %s %s", got.Messages[3].Content, got.Messages[5].Content)
	}
	if got.MaxTokens != 64 || got.User != "u-7" || got.ReasoningEffort != "high" || *got.ParallelToolCalls || !strings.Contains(string(got.ToolChoice), `"name":"apply_patch"`) {
		t.Errorf("scalars %+v", got)
	}
	if s := string(got.ResponseFormat); !strings.Contains(s, `"name":"out"`) || !strings.Contains(s, `"strict":true`) {
		t.Errorf("response_format %s", s)
	}
	if !strings.Contains(string(got.Tools), "start: patch") {
		t.Errorf("the grammar is told to the model: %s", got.Tools)
	}
}

func TestResponsesRefuses(t *testing.T) {
	for want, body := range map[string]string{
		"previous_response_id": `{"previous_response_id":"resp_1","input":"hi"}`,
		"conversation":         `{"conversation":"c","input":"hi"}`,
		"background":           `{"background":true,"input":"hi"}`,
		"file_search":          `{"input":"hi","tools":[{"type":"file_search"}]}`,
		"mcp":                  `{"input":"hi","tools":[{"type":"mcp","server_url":"https://x"}]}`,
		"tool_choice":          `{"input":"hi","tools":[{"type":"web_search"}],"tool_choice":"required"}`,
		"type \"web_search\"":  `{"input":"hi","tools":[{"type":"web_search"}],"tool_choice":{"type":"web_search"}}`,
		"item_reference":       `{"input":[{"type":"item_reference","id":"x"}]}`,
		"input_file":           `{"input":[{"role":"user","content":[{"type":"input_file","file_id":"f"}]}]}`,
		"called \"a__b\"":      `{"input":"hi","tools":[{"type":"function","name":"a__b"},{"type":"namespace","name":"a","tools":[{"type":"function","name":"b"}]}]}`,
		"input":                `{"model":"m"}`,
		"effort":               `{"input":"hi","reasoning":{"effort":"huge"}}`,
		"include":              `{"input":"hi","include":["message.output_text.logprobs"]}`,
	} {
		if _, err := ResponsesToChat([]byte(body)); err == nil || err.Status != 400 || !strings.Contains(err.Message, want) {
			t.Errorf("%s: %v, want a refusal that names %s", body, err, want)
		}
	}
	// What OpenAI's SDKs send by default is not refused.
	responses(t, `{"input":"hi","previous_response_id":null,"background":false,"store":true,"top_logprobs":0,"truncation":"auto","service_tier":"auto","tool_choice":"auto","tools":[]}`)
}

const responsesTools = `"tools":[{"type":"custom","name":"apply_patch"},{"type":"namespace","name":"goals","tools":[{"type":"function","name":"get_goal"}]}]`

func TestResponsesAnswer(t *testing.T) {
	req, _ := responses(t, `{"model":"alias","input":"hi","temperature":0.5,`+responsesTools+`}`)
	b, err := req.Answer([]byte(`{"created":7,"model":"real","choices":[{"message":{"reasoning_content":"hm","content":"hello","tool_calls":[
		{"id":"c1","function":{"name":"goals__get_goal","arguments":""}},{"id":"c2","function":{"name":"apply_patch","arguments":"{\"input\":\"*** Begin\"}"}}]},"finish_reason":"tool_calls"}],
		"usage":{"prompt_tokens":30,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":10},"completion_tokens_details":{"reasoning_tokens":2}}}`))
	if err != nil {
		t.Fatal(err)
	}
	var r struct {
		Status, Model string
		Temperature   float64
		CreatedAt     int `json:"created_at"`
		Output        []map[string]any
		Usage         json.RawMessage
	}
	if err := json.Unmarshal(b, &r); err != nil {
		t.Fatal(err)
	}
	if r.Status != "completed" || r.Model != "alias" || r.CreatedAt != 7 || r.Temperature != 0.5 || len(r.Output) != 4 {
		t.Fatalf("%s", b)
	}
	if o := r.Output[2]; o["type"] != "function_call" || o["namespace"] != "goals" || o["name"] != "get_goal" || o["arguments"] != "{}" || o["call_id"] != "c1" {
		t.Errorf("a namespaced call %v", o)
	}
	if o := r.Output[3]; o["type"] != "custom_tool_call" || o["name"] != "apply_patch" || o["input"] != "*** Begin" {
		t.Errorf("a freeform call %v", o)
	}
	for _, want := range []string{`"cached_tokens":10`, `"reasoning_tokens":2`, `"total_tokens":35`} {
		if !strings.Contains(string(r.Usage), want) {
			t.Errorf("usage %s has no %s", r.Usage, want)
		}
	}
	if b, _ = req.Answer([]byte(`{"choices":[{"message":{"content":"cut"},"finish_reason":"length"}]}`)); !strings.Contains(string(b), `"incomplete_details":{"reason":"max_output_tokens"}`) || !strings.Contains(string(b), `"status":"incomplete"`) {
		t.Errorf("a cut answer: %s", b)
	}
}

type responsesEvent struct {
	Type     string         `json:"type"`
	Seq      int            `json:"sequence_number"`
	Index    int            `json:"output_index"`
	Delta    string         `json:"delta"`
	Item     map[string]any `json:"item"`
	Response struct {
		Status string           `json:"status"`
		Output []map[string]any `json:"output"`
		Usage  map[string]any   `json:"usage"`
		Error  map[string]any   `json:"error"`
	} `json:"response"`
}

// stream runs a chat stream through, cut into pieces of n bytes, and checks
// what every stream must hold: the numbers count up, each item opened is
// closed once, and the final output is the items that were closed.
func stream(t *testing.T, req ResponsesRequest, chat string, n int) []responsesEvent {
	t.Helper()
	var buf bytes.Buffer
	s := req.NewStream(&buf)
	for b := []byte(chat); len(b) > 0; {
		k := min(n, len(b))
		if _, err := s.Write(b[:k]); err != nil {
			t.Fatal(err)
		}
		b = b[k:]
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	var out []responsesEvent
	open, done := map[int]bool{}, []map[string]any{}
	for i, e := range strings.Split(strings.TrimSpace(buf.String()), "\n\n") {
		name, data, _ := strings.Cut(e, "\ndata: ")
		var ev responsesEvent
		if err := json.Unmarshal([]byte(data), &ev); err != nil {
			t.Fatalf("%v: %s", err, e)
		}
		if name != "event: "+ev.Type || ev.Seq != i {
			t.Errorf("event %d: %s, %s number %d", i, name, ev.Type, ev.Seq)
		}
		switch ev.Type {
		case "response.output_item.added":
			open[ev.Index] = true
		case "response.output_item.done":
			if !open[ev.Index] {
				t.Errorf("item %d ends and is not open", ev.Index)
			}
			delete(open, ev.Index)
			done = append(done, ev.Item)
		}
		out = append(out, ev)
	}
	if last := out[len(out)-1]; last.Type != "response.failed" {
		if len(open) > 0 || len(done) != len(last.Response.Output) {
			t.Errorf("still open %v; %d closed, %d in the output", open, len(done), len(last.Response.Output))
		}
		for _, o := range last.Response.Output {
			if !slices.ContainsFunc(done, func(d map[string]any) bool { return fmt.Sprint(d) == fmt.Sprint(o) }) {
				t.Errorf("the output's item %v is not one that was closed", o)
			}
		}
	}
	return out
}

func TestResponsesStream(t *testing.T) {
	req, _ := responses(t, `{"model":"alias","stream":true,"input":"hi",`+responsesTools+`}`)
	chat := `data: {"choices":[{"delta":{"role":"assistant","content":""}}]}

data: {"choices":[{"delta":{"reasoning_content":"hm"}}]}

data: {"choices":[{"delta":{"content":"hel"}}]}

data: {"choices":[{"delta":{"content":"lo"}}]}

data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"goals__get_goal","arguments":"{\"a\""}},{"index":1,"id":"c2","function":{"name":"apply_patch","arguments":"{\"input\":"}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{"index":1,"function":{"arguments":"\"*** Begin\"}"}},{"index":0,"function":{"arguments":":1}"}}]}}]}

data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}]}

data: {"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":4}}

data: [DONE]

`
	for _, n := range []int{1, 7, len(chat)} {
		evs := stream(t, req, chat, n)
		last := evs[len(evs)-1]
		if evs[0].Type != "response.created" || last.Type != "response.completed" || last.Response.Usage["total_tokens"] != 7.0 || len(last.Response.Output) != 4 {
			t.Fatalf("pieces of %d: %+v", n, last)
		}
		// The two calls came interleaved, and each kept its own arguments.
		if o := last.Response.Output; o[2]["arguments"] != `{"a":1}` || o[2]["namespace"] != "goals" || o[3]["input"] != "*** Begin" {
			t.Errorf("the calls: %v %v", o[2], o[3])
		}
		text := ""
		for _, e := range evs {
			if e.Type == "response.output_text.delta" {
				text += e.Delta
			}
		}
		if text != "hello" {
			t.Errorf("text %q", text)
		}
	}
}

func TestResponsesStreamEnds(t *testing.T) {
	req, _ := responses(t, `{"model":"alias","stream":true,"input":"hi"}`)
	hello := "data: {\"choices\":[{\"delta\":{\"content\":\"hel\"}}]}\n\n"
	for _, c := range []struct{ name, tail, last, status string }{
		{"no usage", "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n", "response.completed", "completed"},
		{"no mark at the end", "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n", "response.completed", "completed"},
		{"cut by the limit", "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":2}}\n\n", "response.incomplete", "incomplete"},
		{"the engine fails", "data: {\"error\":{\"message\":\"out of memory\"}}\n\n", "response.failed", "failed"},
	} {
		evs := stream(t, req, hello+c.tail, 1<<20)
		if last := evs[len(evs)-1]; last.Type != c.last || last.Response.Status != c.status {
			t.Errorf("%s: %+v", c.name, last)
		}
	}
	// A stream that breaks off has no finish_reason: Close invents none, and
	// whoever carries it says so.
	var buf bytes.Buffer
	s := req.NewStream(&buf)
	_, _ = s.Write([]byte(hello))
	if _ = s.Close(); s.Finished() {
		t.Error("a broken stream is finished")
	}
	if _ = s.Fail("server_error", "it stopped"); !s.Finished() || !strings.Contains(buf.String(), "event: response.failed") || !strings.Contains(buf.String(), "it stopped") {
		t.Errorf("%s", buf.String())
	}
}
