package api

// Anthropic Messages (ADR-092 §1, PLAN T19.3): POST /v1/messages and
// /v1/messages/count_tokens, served by translating to the chat path and back.
// A Messages request becomes a chat request (pkg/protocol), rides the same
// admission, router and usage row as any other, and its answer — aggregated
// or streamed — is rewritten into Anthropic's shapes on the way out by the
// writer below. Every engine serves it, because no engine sees it. What is
// translated, accepted and refused is pkg/protocol's package comment.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/opod-io/opod-core/pkg/protocol"
)

// ProtocolAnthropic is the usage row's protocol for a Messages request.
const ProtocolAnthropic = "anthropic"

type protocolKey struct{}

// WithProtocol names the wire protocol the caller spoke, for the usage row: a
// Messages request is served by the chat handler, which records "openai"
// unless told otherwise.
func WithProtocol(ctx context.Context, protocol string) context.Context {
	return context.WithValue(ctx, protocolKey{}, protocol)
}

func protocolOf(ctx context.Context, fallback string) string {
	if p, ok := ctx.Value(protocolKey{}).(string); ok && p != "" {
		return p
	}
	return fallback
}

// WithRequestBody makes body the request's body for every reader after this
// point — the handler and anything that reads the stash requestBody keeps. A
// translated request must replace the original bytes there: a middleware that
// read the original (the per-key limits read `model`) stashed it, and the chat
// handler reads the stash first.
func WithRequestBody(r *http.Request, body []byte) *http.Request {
	r = r.WithContext(context.WithValue(r.Context(), bodyKey{}, &bufferedBody{bytes: body}))
	r.Body = io.NopCloser(bytes.NewReader(body))
	return r
}

// WriteAnthropicError writes e as Anthropic does: {"type":"error","error":{…}}.
func WriteAnthropicError(w http.ResponseWriter, e *protocol.Error) {
	w.Header().Del("Content-Length")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(e.Status)
	_, _ = w.Write(append(e.Body(), '\n'))
}

// AnthropicWriter sits between the chat handler and the caller and rewrites
// what the handler writes: an error into Anthropic's envelope, an aggregated
// answer into a Message (protocol.ChatToMessage), and a chat stream into
// Anthropic's events as each chunk arrives (protocol.MessagesStream). Headers
// the handler sets — X-Request-Id, X-Opod-* — pass through. Finish must be
// called once the handler returns.
type AnthropicWriter struct {
	w        http.ResponseWriter
	flush    http.Flusher
	model    string
	thinking bool
	status   int
	header   bool // the handler has written its status
	done     bool // Finish has run
	buf      bytes.Buffer
	stream   *protocol.MessagesStream // non-nil when the handler answers with an event stream
}

// NewAnthropicWriter wraps w for a Messages request naming model; thinking
// (protocol.Request.Thinking) relays the engine's reasoning as thinking blocks.
func NewAnthropicWriter(w http.ResponseWriter, model string, thinking bool) *AnthropicWriter {
	f, _ := w.(http.Flusher)
	return &AnthropicWriter{w: w, flush: f, model: model, thinking: thinking, status: http.StatusOK}
}

func (a *AnthropicWriter) Header() http.Header { return a.w.Header() }

func (a *AnthropicWriter) WriteHeader(code int) {
	if a.header {
		return
	}
	a.header, a.status = true, code
	if code < 300 && strings.HasPrefix(a.w.Header().Get("Content-Type"), "text/event-stream") {
		a.stream = protocol.NewMessagesStream(a.w, a.model, a.thinking)
		a.w.Header().Del("Content-Length")
		a.w.WriteHeader(code)
	}
}

func (a *AnthropicWriter) Write(p []byte) (int, error) {
	if !a.header {
		a.WriteHeader(http.StatusOK)
	}
	if a.stream != nil {
		return a.stream.Write(p)
	}
	return a.buf.Write(p)
}

// Flush passes through on a stream; a buffered answer is written by Finish.
func (a *AnthropicWriter) Flush() {
	if a.stream != nil && a.flush != nil {
		a.flush.Flush()
	}
}

// Finish ends the answer: a stream's last events, or the translated error or
// Message that was buffered. The chat handler calls it once its answer is
// complete (deliver), and the route calls it again when the handler returns;
// only the first call writes.
func (a *AnthropicWriter) Finish() {
	if a.done {
		return
	}
	a.done = true
	defer func() {
		if a.flush != nil {
			a.flush.Flush()
		}
	}()
	if a.stream != nil {
		_ = a.stream.Close()
		return
	}
	raw := a.buf.Bytes()
	if a.status >= 300 {
		var e struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		msg := strings.TrimSpace(string(raw))
		if json.Unmarshal(raw, &e) == nil && e.Error.Message != "" {
			msg = e.Error.Message
		}
		WriteAnthropicError(a.w, protocol.NewError(a.status, msg))
		return
	}
	out, err := protocol.ChatToMessage(raw, a.model, a.thinking)
	if err != nil {
		WriteAnthropicError(a.w, &protocol.Error{Status: http.StatusBadGateway, Type: "api_error", Message: "the answer could not be translated: " + err.Error()})
		return
	}
	a.w.Header().Del("Content-Length")
	a.w.Header().Set("Content-Type", "application/json")
	a.w.WriteHeader(a.status)
	_, _ = a.w.Write(out)
}
