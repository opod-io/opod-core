// Package protocol translates between Anthropic's Messages API and the
// OpenAI chat-completions API, in both halves of one exchange: a Messages
// request becomes a chat request (MessagesToChat), and the chat answer —
// aggregated (ChatToMessage) or streamed (MessagesStream) — becomes Anthropic's
// answer. Core's leader serves /v1/messages with it; any program that sits in
// front of a chat-only server can import it to do the same. It is pure
// translation: it opens no connection and uses only the standard library.
//
// What is translated: `system` (a string or text blocks), text and base64
// image blocks, `tool_use` and `tool_result` (a result's base64 images go to
// the user message after the tool messages, as most engines take text only in
// a `tool` message), custom `tools`, `tool_choice`
// (with `disable_parallel_tool_use`), `stop_sequences`, `max_tokens`,
// `temperature`, `top_p`, `top_k`, `metadata.user_id`, `role: "system"` turns
// inside `messages` (a chat system message in place), `thinking` (the
// engine's reasoning text comes back as `thinking` blocks) and
// `output_config` (`effort` → chat `reasoning_effort`, `format` → chat
// `response_format`).
//
// What is accepted and changes nothing: `cache_control` on any block or tool
// (an engine's prefix cache needs no marker), `context_management` (no
// context editing runs here; the client keeps its own context), `thinking`
// and `redacted_thinking` blocks of earlier assistant turns (they carry a
// signature no engine can check, so they are left out of the history), and
// any top-level field this package does not know.
//
// What is refused, 400 in Anthropic's envelope and by name, because it
// changes the answer and a model endpoint cannot serve it: `mcp_servers`,
// `container`, server tools (a tool whose `type` is not `custom`: web search,
// code execution, computer, bash, text editor, …), images by URL or file id,
// and content blocks the chat wire has no form for (`document`, …).
//
// It also translates OpenAI's Responses API, which Codex speaks, onto chat:
// ResponsesToChat, and on its result Answer and NewStream for the way back.
// `instructions` and the developer messages before the first turn are one
// system message; function calls, freeform (`custom`) tools and tools in a
// namespace go to the model as functions and come back as the items the client
// declared; the engine's reasoning is a `reasoning` item; `max_output_tokens`,
// `reasoning.effort` and `text.format` have their chat fields. Nothing is
// stored, so `previous_response_id`, `conversation`, `prompt`, `background`
// and item references are refused by name, and so are the tools OpenAI runs.
// One of those is left out instead: `web_search`, which coding agents declare
// in every request. A request that requires it (`tool_choice`) is refused.
package protocol

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
)

// Error is a refusal or a failure in Anthropic's terms: the HTTP status, the
// error type Anthropic names for it, and the message.
type Error struct {
	Status  int
	Type    string
	Message string
}

func (e *Error) Error() string { return e.Message }

// Body is e as Anthropic writes it: {"type":"error","error":{"type":…,"message":…}}.
func (e *Error) Body() []byte {
	b, _ := json.Marshal(map[string]any{"type": "error", "error": map[string]any{"type": e.Type, "message": e.Message}})
	return b
}

// NewError is an Error with Anthropic's type for status.
func NewError(status int, message string) *Error {
	return &Error{Status: status, Type: ErrorType(status), Message: message}
}

func invalid(format string, args ...any) *Error {
	return &Error{Status: http.StatusBadRequest, Type: "invalid_request_error", Message: fmt.Sprintf(format, args...)}
}

// ErrorType is Anthropic's error type for an HTTP status.
func ErrorType(status int) string {
	switch {
	case status == http.StatusUnauthorized:
		return "authentication_error"
	case status == http.StatusForbidden:
		return "permission_error"
	case status == http.StatusNotFound:
		return "not_found_error"
	case status == http.StatusRequestEntityTooLarge:
		return "request_too_large"
	case status == http.StatusTooManyRequests:
		return "rate_limit_error"
	case status == http.StatusServiceUnavailable:
		return "overloaded_error"
	case status >= 500:
		return "api_error"
	default:
		return "invalid_request_error"
	}
}

// randID is a random hex id for a message or a tool call that has none.
func randID() string {
	buf := make([]byte, 9)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}
