// Package openaicompat holds what every OpenAI-wire-compatible driver shares
// — vLLM, MLX-LM, llama-server, Tenstorrent's tt-metal server: request body
// shaping, SSE stream decoding, and the Health/List/Chat request skeletons.
// A driver package embeds Client and adds only what differs (its name, auth,
// a different health route, pull semantics). It never re-implements the wire.
package openaicompat

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/engines"
)

// Client is the reusable OpenAI-compatible HTTP core a driver embeds.
type Client struct {
	// Driver is the canonical engine name, used in errors and span names.
	Driver string
	// BaseURL is the server root without a trailing slash (e.g. http://gpu:8000).
	BaseURL string
	// HTTP performs requests. Streaming — no overall deadline.
	HTTP *http.Client
	// Auth, when non-nil, decorates every request (Bearer token etc.).
	Auth func(*http.Request)
	// NoImages, when set, is why this server cannot take an image: a request
	// carrying one is refused 400 naming `image_url` instead of being answered
	// about nothing (T16.2). Empty forwards images as content parts — the
	// default, because the leader reaches its workers through this client and
	// the worker's own driver is the one that knows.
	NoImages string
	// CacheSalt says this server keys its prefix cache by a request's
	// `cache_salt` (T26.8): vLLM, SGLang and TensorRT-LLM, read on the pinned
	// images. Only then is ChatRequest.CacheSalt sent. False drops it, because
	// a server that does not know the key either ignores it — the cache is
	// shared anyway — or refuses the request. The leader's client for a worker
	// takes the worker's registered engine's answer (TakeCacheSalt).
	CacheSalt bool
}

// ConnectTimeout bounds how long a connection to the engine (or to a worker: a
// leader reaches its workers through this client) may take to be ESTABLISHED.
// It is not a request deadline — responses stream for as long as they take. A
// server on the same machine or the same cluster network accepts in
// milliseconds; one that has not in a few seconds is gone. Go's default
// transport waits 30 s, and an address that no longer exists (a removed pod)
// does not refuse, it hangs: a request picked for such a worker stalled for
// 20–30 s before the router could ask the next worker.
const ConnectTimeout = 3 * time.Second

// IdleConnTimeout is how long a pooled keep-alive connection may sit unused
// before this client closes it. It must stay BELOW the keep-alive timeout of
// every server this client talks to, so the client always retires an idle
// connection first and never writes a request into one the server is closing.
// The engines all close an idle connection after 5 s: llama-server through
// cpp-httplib (CPPHTTPLIB_KEEPALIVE_TIMEOUT_SECOND 5, not overridden by the
// server), vLLM through uvicorn (VLLM_HTTP_TIMEOUT_KEEP_ALIVE 5), SGLang
// through uvicorn (SGLANG_TIMEOUT_KEEP_ALIVE 5). An opod worker — the leader
// reaches its workers through this client too — sets no idle timeout at all.
//
// Go's default is 90 s, and a POST is not retried when the server closes the
// connection under it: a request that took a connection from the pool at the
// moment the engine's 5 s ran out failed with "server closed idle connection"
// and the caller got a 502 for an engine that was fine. Retrying is not the
// fix — from the client's side a connection the server closed before reading
// the request looks the same as one it closed after reading it, and a
// request the engine received must never be sent twice. So the race is
// removed instead: 2 s leaves the engines' 5 s more than half its length as
// margin, and the client's idle clock already starts later than the
// server's (when the body has been read, not when it was written). What is
// still retried is what Go retries by itself: a request none of whose bytes
// reached the connection (GetBody is set, so the body can be replayed).
// The cost is one new connection after a 2 s lull: microseconds on loopback,
// one handshake to a worker under TLS.
const IdleConnTimeout = 2 * time.Second

// MaxIdleConns is how many unused connections one client keeps for its server.
// Go keeps two, so with three or more requests in flight to one worker every
// further request dialled a connection and closed it after one use. A leader
// with one worker ran out of local ports that way in seconds ("can't assign
// requested address", BenchmarkLeaderRequests), and each dial to a worker under
// TLS is a handshake. What a burst leaves behind goes after IdleConnTimeout.
const MaxIdleConns = 1024

// streamingHTTPClient has no overall deadline, a bounded connect and an idle
// timeout below the engines' keep-alive. Everything else is Go's default
// transport. Every request carries its trace on (engines.TraceTransport,
// T32.7): this client is every OpenAI-wire driver's and the leader's client
// for a worker, so the header is set once for all of them.
func streamingHTTPClient() *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DialContext = (&net.Dialer{Timeout: ConnectTimeout, KeepAlive: 30 * time.Second}).DialContext
	tr.IdleConnTimeout = IdleConnTimeout
	tr.MaxIdleConns, tr.MaxIdleConnsPerHost = MaxIdleConns, MaxIdleConns // one client, one server
	return &http.Client{Timeout: 0, Transport: engines.TraceTransport(tr)}
}

// NewClient returns a Client for driver at endpoint. auth may be nil.
func NewClient(driver, endpoint string, auth func(*http.Request)) Client {
	return Client{
		Driver:  driver,
		BaseURL: strings.TrimRight(endpoint, "/"),
		HTTP:    streamingHTTPClient(),
		Auth:    auth,
	}
}

// CloseIdleConnections releases the client's pooled sockets. Every driver owns
// a private transport (streamingHTTPClient clones the default one), so an
// engine the router evicts — a removed node, a torn-down gang, a coordinator
// that moved — kept its idle connections and their reader goroutines alive
// until the idle timeout (90 s when this was written), unbounded in aggregate
// while nodes churned (PLAN T15.16). The router calls this at every eviction
// site.
func (c *Client) CloseIdleConnections() {
	if c.HTTP != nil {
		c.HTTP.CloseIdleConnections()
	}
}

// SignAsNode makes every request authenticate as an opod node: the HMAC
// signature, and never the token itself (engines.NodeSigned). It replaces
// whatever Auth the driver was built with, because a worker's token is the
// key, not an upstream API key.
func (c *Client) SignAsNode(nodeID, token string) {
	c.Auth = func(req *http.Request) {
		auth.SignRequest(req, nodeID, token)
	}
}

// LabelAs renames the engine in this client's errors and span names. The
// leader's client for a worker is the OpenAI-wire driver whatever the worker
// runs behind it, so without this a llama.cpp worker's failure read "vllm
// chat: 502" (engines.Labeled).
func (c *Client) LabelAs(engine string) {
	if engine != "" {
		c.Driver = engine
	}
}

// TakeCacheSalt sets whether this client sends a request's cache salt
// (engines.CacheSalted). The router calls it on its client for a worker with
// the answer for the engine the worker registered.
func (c *Client) TakeCacheSalt(on bool) { c.CacheSalt = on }

// Endpoint satisfies engines.Engine.
func (c Client) Endpoint() string { return c.BaseURL }

func (c Client) applyAuth(req *http.Request) {
	if c.Auth != nil {
		c.Auth(req)
	}
}

// Health returns nil when GET /v1/models answers 200.
func (c Client) Health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/v1/models", nil)
	if err != nil {
		return err
	}
	c.applyAuth(req)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return engines.Unreachable(c.Driver, c.BaseURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return engines.Upstream(c.Driver, "GET /v1/models", resp.StatusCode, nil)
	}
	return nil
}

// List returns the model ids GET /v1/models advertises.
func (c Client) List(ctx context.Context) ([]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/v1/models", nil)
	if err != nil {
		return nil, err
	}
	c.applyAuth(req)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, engines.Unreachable(c.Driver, c.BaseURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, engines.Upstream(c.Driver, "list models", resp.StatusCode, b)
	}
	var body struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("%s list models: decode: %w", c.Driver, err)
	}
	out := make([]string, 0, len(body.Data))
	for _, m := range body.Data {
		out = append(out, m.ID)
	}
	return out, nil
}

// GetJSON GETs one of the engine's own JSON routes (path, e.g. "/version")
// with the client's auth and decodes at most 1 MiB of it into into.
func (c Client) GetJSON(ctx context.Context, path string, into any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+path, nil)
	if err != nil {
		return err
	}
	c.applyAuth(req)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return engines.Unreachable(c.Driver, c.BaseURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return engines.Upstream(c.Driver, "GET "+path, resp.StatusCode, b)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(into); err != nil {
		return fmt.Errorf("%s GET %s: decode: %w", c.Driver, path, err)
	}
	return nil
}

// Chat POSTs an OpenAI chat completion and adapts the streamed SSE response
// into Opod's StreamEvent channel. Synchronous failures return an error and
// a nil channel; once a channel is returned it is always closed.
func (c Client) Chat(ctx context.Context, req engines.ChatRequest) (<-chan engines.StreamEvent, error) {
	ctx, span := engines.StartChatSpan(ctx, c.Driver, req.Model, c.BaseURL, len(req.Messages))
	// span.End() runs in ConsumeStreamWithSpan so the duration covers the
	// full streamed response, not just stream-start.

	if c.NoImages != "" && engines.HasImages(req.Messages) {
		span.End()
		return nil, engines.Unsupported(c.Driver, "image_url", c.NoImages)
	}
	if !c.CacheSalt {
		req.CacheSalt = ""
	}
	req.Stream = true // the answer is read as a stream, so it is asked for as one (ChatOnce asks for a body)
	out := make(chan engines.StreamEvent, 16)
	raw, _ := json.Marshal(BuildChatBody(req))

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/chat/completions", bytes.NewReader(raw))
	if err != nil {
		span.MarkError("new request", err)
		span.End()
		close(out)
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	c.applyAuth(httpReq)

	resp, err := c.HTTP.Do(httpReq)
	if err != nil {
		span.MarkError("http do", err)
		span.End()
		close(out)
		return nil, engines.Unreachable(c.Driver, c.BaseURL, err)
	}
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		span.SetHTTPStatus(resp.StatusCode)
		span.MarkError(resp.Status, nil)
		span.End()
		close(out)
		// An opod worker whose own engine is down says so in a typed answer;
		// that is nothing answered, not the engine's error (FromWorkerAnswer).
		return nil, engines.FromWorkerAnswer(c.Driver, c.BaseURL, "chat", resp.StatusCode, b)
	}
	span.SetHTTPStatus(resp.StatusCode)

	go ConsumeStreamWithSpan(ctx, resp.Body, out, span)
	return out, nil
}

// ChatOnce POSTs one NON-streamed chat completion and returns the answer whole,
// with the server's kv_transfer_params (engines.OneShotChatter). It exists for
// the first step of a prefill/decode handoff (T16.9): vLLM returns
// kv_transfer_params only on a non-streamed answer, and the decode step cannot
// start without them. Every other request keeps streaming through Chat.
func (c Client) ChatOnce(ctx context.Context, req engines.ChatRequest) (engines.ChatAnswer, error) {
	if !c.CacheSalt {
		req.CacheSalt = ""
	}
	req.Stream = false
	raw, _ := json.Marshal(BuildChatBody(req))
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/chat/completions", bytes.NewReader(raw))
	if err != nil {
		return engines.ChatAnswer{}, fmt.Errorf("chat once %s: new request: %w", c.BaseURL, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	c.applyAuth(httpReq)
	resp, err := c.HTTP.Do(httpReq)
	if err != nil {
		return engines.ChatAnswer{}, engines.Unreachable(c.Driver, c.BaseURL, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxOneShotAnswer))
	if err != nil {
		return engines.ChatAnswer{}, fmt.Errorf("chat once %s: read answer: %w", c.BaseURL, err)
	}
	if resp.StatusCode != http.StatusOK {
		return engines.ChatAnswer{}, engines.FromWorkerAnswer(c.Driver, c.BaseURL, "chat", resp.StatusCode, b)
	}
	var ans struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage      *wireUsage      `json:"usage"`
		KVTransfer json.RawMessage `json:"kv_transfer_params"`
	}
	if err := json.Unmarshal(b, &ans); err != nil {
		return engines.ChatAnswer{}, fmt.Errorf("chat once %s: decode answer: %w", c.BaseURL, err)
	}
	out := engines.ChatAnswer{KVTransfer: ans.KVTransfer}
	if len(ans.Choices) > 0 {
		out.Text, out.FinishReason = ans.Choices[0].Message.Content, ans.Choices[0].FinishReason
		if out.FinishReason == engines.FinishAbort {
			return engines.ChatAnswer{}, engines.StreamAborted(c.Driver)
		}
	}
	if ans.Usage != nil {
		out.Usage = ans.Usage.usage()
	}
	return out, nil
}

// SamplingDefaults asks an opod WORKER (not a plain OpenAI server) for the
// served model's own sampling defaults: GET /v1/sampling-defaults (T16.9).
// known is false when the worker could not read them — an older worker that
// lacks the route included — and the caller must then assume nothing.
func (c Client) SamplingDefaults(ctx context.Context, model string) (known bool, repetitionPenalty float64, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/v1/sampling-defaults?model="+url.QueryEscape(model), nil)
	if err != nil {
		return false, 0, fmt.Errorf("sampling defaults %s: new request: %w", c.BaseURL, err)
	}
	c.applyAuth(req)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return false, 0, engines.Unreachable(c.Driver, c.BaseURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, 0, nil
	}
	var ans struct {
		Known             bool    `json:"known"`
		RepetitionPenalty float64 `json:"repetition_penalty"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&ans); err != nil {
		return false, 0, fmt.Errorf("sampling defaults %s: decode: %w", c.BaseURL, err)
	}
	return ans.Known, ans.RepetitionPenalty, nil
}

// maxOneShotAnswer bounds what ChatOnce reads: a prefill step's answer is one
// token and a small kv_transfer_params object, so anything near this is not
// an answer it asked for.
const maxOneShotAnswer = 4 << 20

// NativeName is the OpenAI-family naming rule: these servers load a
// Hugging Face repo or a local weights path; the catalog id is only an alias.
func NativeName(src engines.Source) string {
	if src.Repo != "" {
		return src.Repo
	}
	return src.Path
}

// BuildChatBody shapes an engines.ChatRequest as an OpenAI chat body.
func BuildChatBody(req engines.ChatRequest) map[string]any {
	msgs := make([]map[string]any, 0, len(req.Messages)+1)
	if req.System != "" {
		msgs = append(msgs, map[string]any{"role": "system", "content": req.System})
	}
	for _, m := range req.Messages {
		// Content parts when the message carries images, the text alone
		// otherwise — a text-only body is byte-identical to before (T16.2).
		msg := map[string]any{"role": m.Role, "content": engines.ContentValue(m.Content, m.Images)}
		// The two fields that make tool calling a loop: the assistant turn's
		// own calls, and the id a tool result answers. An engine rejects a
		// tool-role message without the id, so dropping it turns the caller's
		// correct request into what looks like their mistake (T10.8).
		if engines.HasJSON(m.ToolCalls) {
			msg["tool_calls"] = m.ToolCalls
		}
		if m.ToolCallID != "" {
			msg["tool_call_id"] = m.ToolCallID
		}
		msgs = append(msgs, msg)
	}
	body := map[string]any{
		"model":    req.Model,
		"messages": msgs,
		"stream":   req.Stream,
	}
	if req.Temperature != nil {
		body["temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		body["top_p"] = *req.TopP
	}
	if req.MaxTokens != nil {
		body["max_tokens"] = *req.MaxTokens
	}
	if len(req.Stop) > 0 {
		body["stop"] = req.Stop
	}
	// Verbatim: the value is the caller's own JSON and every server behind
	// this shape takes it as written (T10.14). json.RawMessage marshals
	// through without a re-encode, so a schema the next OpenAI revision adds
	// a field to still arrives whole.
	if engines.HasJSON(req.ResponseFormat) {
		body["response_format"] = req.ResponseFormat
	}
	// Tool declarations go down the same way and for the same reason: each
	// function's parameters are a schema the caller wrote (T10.8).
	if engines.HasJSON(req.Tools) {
		body["tools"] = req.Tools
	}
	if engines.HasJSON(req.ToolChoice) {
		body["tool_choice"] = req.ToolChoice
	}
	if req.Stream {
		body["stream_options"] = map[string]bool{"include_usage": true}
	}
	// Everything else the caller sent, LAST and verbatim (T17.1): an engine
	// feature arrives without a change here. The reserved keys are skipped a
	// second time on purpose — whoever filled Extra already dropped them, and
	// this is the place where a slip would override the body we own.
	for k, v := range req.Extra {
		if engines.IsReservedChatKey(k) || !json.Valid(v) {
			continue
		}
		body[k] = v
	}
	// The leader's cache salt (T26.8). Reserved, so no caller's value reached
	// Extra; set after it all the same. Client.Chat has already cleared it
	// for a server that takes none.
	if req.CacheSalt != "" {
		body["cache_salt"] = req.CacheSalt
	}
	// The leader's prefill/decode handoff (T16.9). Reserved like the salt, so
	// a caller's value never reached Extra (T16.18).
	if engines.HasJSON(req.KVTransfer) {
		body["kv_transfer_params"] = req.KVTransfer
	}
	return body
}

// ConsumeStream reads an SSE response from an OpenAI-compatible server and
// translates each chunk into a StreamEvent. It correctly handles servers
// (vLLM, MLX) that send a separate usage-only chunk AFTER the finish_reason
// chunk: the function captures finish_reason but continues reading until
// it sees `[DONE]` or a chunk carrying Usage. A stream that closes with none of
// the three is broken, not finished (engines.StreamUnfinished). It closes body
// and out.
func ConsumeStream(ctx context.Context, body io.ReadCloser, out chan<- engines.StreamEvent) {
	consumeStream(ctx, body, out, nil)
}

// consumeStream is the one loop behind ConsumeStream and
// ConsumeStreamWithSpan: it forwards every event and, when asked, reports the
// final usage to onUsage before the Done event is sent. The span variant used
// to run ConsumeStream in a goroutine behind a second channel only to read
// two integers off the last event — one more hop per token on both sides of
// the leader (~68 ns per token per hop, ~135 µs per 2000-token stream, PLAN
// T15.9). Single close point, as before: every exit path closes out, because
// consumers drain with a bare `for range` and a missed close leaks their
// goroutine permanently.
func consumeStream(ctx context.Context, body io.ReadCloser, out chan<- engines.StreamEvent, onUsage func(*engines.Usage)) {
	defer body.Close()
	defer close(out)
	send := func(ev engines.StreamEvent) bool {
		select {
		case out <- ev:
			return true
		case <-ctx.Done():
			return false
		}
	}

	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	var finishReason string
	var emittedFinal bool

	emitFinal := func(u *engines.Usage) {
		if emittedFinal {
			return
		}
		emittedFinal = true
		if onUsage != nil && u != nil {
			onUsage(u)
		}
		send(engines.StreamEvent{Done: true, Reason: finishReason, Usage: u})
	}

	for sc.Scan() {
		if ctx.Err() != nil {
			return
		}
		line := sc.Text()
		payload, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue
		}
		payload = strings.TrimPrefix(payload, " ") // SSE: one optional space
		if payload == "[DONE]" {
			emitFinal(nil)
			return
		}
		var ev struct {
			Choices []struct {
				// Forwarded whole when the caller asked for it (T17.1).
				Logprobs json.RawMessage `json:"logprobs"`
				Delta    struct {
					Content string `json:"content"`
					// Forwarded whole: the fragments are merged by whoever
					// needs one answer, never here (T10.8, engines.ToolCallAccumulator).
					ToolCalls json.RawMessage `json:"tool_calls"`
					// The engine's reasoning parser's output (T33.2):
					// vLLM v0.33 names it reasoning, SGLang reasoning_content.
					Reasoning        string `json:"reasoning"`
					ReasoningContent string `json:"reasoning_content"`
				} `json:"delta"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
			Usage *wireUsage `json:"usage"`
			// The server's own error, sent in the stream after its 200
			// (vLLM, llama-server, and a worker relaying its engine's).
			Error json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal([]byte(payload), &ev); err != nil {
			send(engines.StreamEvent{Err: fmt.Errorf("decode openai chunk: %w", err)})
			return
		}
		if engines.HasJSON(ev.Error) {
			// The answer ends here, as an error — never as the clean end the
			// close that follows would otherwise synthesize (T8.18: a worker
			// whose engine broke mid-stream answered 200 with an empty body).
			send(engines.StreamEvent{Err: streamError(ev.Error)})
			return
		}
		if len(ev.Choices) > 0 {
			ch := ev.Choices[0]
			// The logprobs ride on the event of the content they describe; a
			// chunk with logprobs and no content (a server may send one) still
			// carries them.
			lp := ch.Logprobs
			if !engines.HasJSON(lp) {
				lp = nil
			}
			if r := ch.Delta.Reasoning + ch.Delta.ReasoningContent; r != "" {
				if !send(engines.StreamEvent{Reasoning: r}) {
					return
				}
			}
			if ch.Delta.Content != "" || lp != nil {
				if !send(engines.StreamEvent{Delta: ch.Delta.Content, Logprobs: lp}) {
					return
				}
			}
			// HasJSON, not len: a server that includes the key with a null or
			// empty value on every delta would otherwise produce one empty
			// fragment event per token — and the first of them would stamp
			// TTFT on protocol rather than on an answer.
			if engines.HasJSON(ch.Delta.ToolCalls) {
				if !send(engines.StreamEvent{ToolCalls: ch.Delta.ToolCalls}) {
					return
				}
			}
			if ch.FinishReason != nil {
				finishReason = *ch.FinishReason
				if finishReason == engines.FinishAbort {
					send(engines.StreamEvent{Err: engines.StreamAborted("openai")})
					return
				}
				// Don't return — wait for the usage-only chunk or [DONE].
				// If the same chunk carries Usage, emit final immediately.
				if ev.Usage != nil {
					emitFinal(ev.Usage.usage())
					return
				}
			}
		}
		if ev.Usage != nil && len(ev.Choices) == 0 {
			emitFinal(ev.Usage.usage())
			return
		}
	}
	if err := sc.Err(); err != nil {
		// A transport failure, typed so the router can tell it from the
		// engine's own error (and, before the first event, ask a sibling).
		send(engines.StreamEvent{Err: engines.StreamBroken("openai", err)})
		return
	}
	if ctx.Err() != nil {
		return
	}
	if finishReason == "" {
		// Closed cleanly, but the server never said the answer was done.
		send(engines.StreamEvent{Err: engines.StreamUnfinished("openai")})
		return
	}
	// The answer finished; only the [DONE] (and the usage) is missing.
	emitFinal(nil)
}

// wireUsage is an OpenAI usage object as a server sends it. The cached count
// is optional: vLLM, SGLang and llama-server put it in prompt_tokens_details
// when they have one, and an opod worker passes it on.
type wireUsage struct {
	PromptTokens        int `json:"prompt_tokens"`
	CompletionTokens    int `json:"completion_tokens"`
	TotalTokens         int `json:"total_tokens"`
	PromptTokensDetails *struct {
		CachedTokens int `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
}

func (u *wireUsage) usage() *engines.Usage {
	out := &engines.Usage{PromptTokens: u.PromptTokens, CompletionTokens: u.CompletionTokens, TotalTokens: u.TotalTokens}
	if d := u.PromptTokensDetails; d != nil {
		out.CachedTokens = d.CachedTokens
	}
	return out
}

// streamError types an error event a server sent in its stream. A worker
// relaying its own engine's transport break marks it engines.StreamBrokenType,
// and it reads back as that break (engines.ErrStreamBroken), so the router
// can still ask a sibling before the first event; anything else is the
// server's own error (engines.ErrStreamErrored). The event is OpenAI-shaped,
// {"error":{"message","type","code"}} — code an integer from llama-server, a
// string from others, and not read — or, from some servers, a bare string.
func streamError(raw json.RawMessage) error {
	var obj struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	}
	var msg string
	if json.Unmarshal(raw, &obj) == nil {
		msg = obj.Message
	} else if json.Unmarshal(raw, &msg) != nil {
		msg = ""
	}
	if msg == "" {
		msg = string(raw)
	}
	if obj.Type == engines.StreamBrokenType {
		return engines.StreamBroken("openai", fmt.Errorf("the server's engine stream broke (%s)", msg))
	}
	return &engines.StreamErroredError{Engine: "openai", Type: obj.Type, Message: msg}
}

// ConsumeStreamWithSpan is ConsumeStream plus the span: it records the
// per-request token counts and ends the span once the stream is drained or
// the context cancels. Spans are no-op when the global TracerProvider isn't
// set (OPOD_OTLP_ENDPOINT unset), so this path has zero overhead in the
// default config. It runs in the caller's goroutine and starts none.
func ConsumeStreamWithSpan(ctx context.Context, body io.ReadCloser, out chan<- engines.StreamEvent, span *engines.ChatSpan) {
	defer span.End()
	var promptTokens, completionTokens, cachedTokens int
	consumeStream(ctx, body, out, func(u *engines.Usage) {
		promptTokens, completionTokens, cachedTokens = u.PromptTokens, u.CompletionTokens, u.CachedTokens
	})
	if span.IsRecording() {
		span.SetTokens(promptTokens, completionTokens)
		span.SetCachedTokens(cachedTokens)
	}
}
