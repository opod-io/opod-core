// Package api implements the public HTTP surface: the OpenAI-compatible
// routes (/v1/models, /v1/chat/completions, /v1/embeddings), /v1/rerank, which
// returned with ADR-084, and Anthropic Messages, translated to the chat path
// (anthropic.go, ADR-092 §1). Audio left core with ADR-022 (2026-09-07).
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/opod-io/opod-core/internal/router"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/models"
	"github.com/opod-io/opod-core/internal/store"
	usagelog "github.com/opod-io/opod-core/internal/usage" // api has a wire type named usage
)

// Handler holds dependencies for the OpenAI-compatible routes.
type Handler struct {
	Engine  engines.Engine
	Store   store.Store
	Catalog []models.Entry
	Default string // default model when request.model is "" or "auto"

	// HeartbeatMaxAge is the liveness bound GET /v1/models applies to a
	// worker (the owner's router.heartbeat_max_age_seconds); 0 =
	// store.DefaultHeartbeatMaxAge.
	HeartbeatMaxAge time.Duration
	// WakesByDesign names models this endpoint answers for even with nothing
	// awake — a plan whose floor is zero: a request for one gets the waking
	// 503 + Retry-After, which is how it wakes, so it stays listed. nil = none.
	WakesByDesign func() []string
	// Usage takes every finished request's record: the leader's queue
	// (internal/usage, feature usage_push), or on a gateway replica the push
	// to the leader, which is the single place a record is kept (ADR-063).
	// nil = recorded nowhere; the request metrics still fire.
	Usage func(rec usagelog.Record)
	// OnTTFT sees the time to the first token of every streamed answer that
	// finished well, with the request's context. The leader keeps a rolling
	// window of them for /loadz (T16.3); nil = nobody is counting.
	OnTTFT func(ctx context.Context, ttft time.Duration)
	// Unavailable says why nothing can take a new request for model right
	// now, or "" when something can — the leader's own gate (capacity.go),
	// asked again when a request it let through found no worker left
	// (capacityGone). nil = no such answer: a standalone engine's error
	// stands as it is.
	Unavailable func(ctx context.Context, model string) string

	policy atomic.Pointer[Policy] // request-path policy, swapped by the owner (see policy.go)
}

// ---- /v1/models ----

type modelObj struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	OwnedBy string `json:"owned_by"`
}

type modelList struct {
	Object string     `json:"object"`
	Data   []modelObj `json:"data"`
}

// ListModels handles GET /v1/models.
func (h *Handler) ListModels(w http.ResponseWriter, r *http.Request) {
	installed, err := h.Store.Models().List(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "store_error", err.Error())
		return
	}
	out := modelList{Object: "list"}
	seen := map[string]bool{}
	for _, m := range installed {
		seen[m.CatalogID] = true
		out.Data = append(out.Data, modelObj{
			ID:      m.CatalogID,
			Object:  "model",
			Created: m.InstalledAt.Unix(),
			OwnedBy: "opod",
		})
	}
	// Models resident only on workers (heartbeat placements) are listed too —
	// otherwise a router-only leader advertises nothing. Listed is what a
	// request can be answered for NOW, by the rule the router routes by
	// (store.Node.TakesNewWork): a model held only by drained or lost workers
	// is not, because picking it from this list would be a 503. A model that
	// is merely asleep stays: a sleeping placement on a live worker, and a
	// model the owner says wakes by design — asking for it is how it wakes.
	maxAge, now := h.HeartbeatMaxAge, time.Now()
	if maxAge <= 0 {
		maxAge = store.DefaultHeartbeatMaxAge
	}
	if nodes, err := h.Store.Nodes().List(r.Context()); err == nil {
		takes := make(map[string]bool, len(nodes))
		for _, n := range nodes {
			takes[n.ID] = n.TakesNewWork(maxAge, now)
		}
		// A sharded model is served by its whole gang: one part on a node
		// that takes no new work takes the model off the list, and so does a
		// model none of whose gangs has a ready coordinator — a vLLM or SGLang
		// head reads "starting" until its API answers, minutes after the
		// create (PLAN T32.58), and listing it then promised a 503.
		gangDown := map[string]bool{}
		if shards, err := h.Store.Shards().List(r.Context()); err == nil {
			coordReady := map[string]bool{}
			for _, sh := range shards {
				if sh.NodeID != "" && sh.NodeID != "local" && !takes[sh.NodeID] {
					gangDown[sh.ModelID] = true
				}
				if sh.Role == "coordinator" && sh.Status == "ready" {
					coordReady[sh.ModelID] = true
				}
			}
			for _, sh := range shards {
				if !coordReady[sh.ModelID] {
					gangDown[sh.ModelID] = true
				}
			}
		}
		for _, n := range nodes {
			if !takes[n.ID] {
				continue
			}
			ps, err := h.Store.Placements().GetByNode(r.Context(), n.ID)
			if err != nil {
				continue
			}
			for _, p := range ps {
				if seen[p.ModelID] || gangDown[p.ModelID] || !listedStatus(p.Status) {
					continue
				}
				seen[p.ModelID] = true
				out.Data = append(out.Data, modelObj{ID: p.ModelID, Object: "model", Created: p.LastSeen.Unix(), OwnedBy: "opod"})
			}
		}
	}
	if h.WakesByDesign != nil {
		for _, id := range h.WakesByDesign() {
			if id != "" && !seen[id] {
				seen[id] = true
				out.Data = append(out.Data, modelObj{ID: id, Object: "model", Created: now.Unix(), OwnedBy: "opod"})
			}
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// listedStatus: a placement that serves now ("ready"; "" on rows from before
// statuses) or wakes on demand ("sleeping"). A placement the leader is
// draining, one still loading and a failed one are not listed.
func listedStatus(status string) bool {
	return status == "" || status == "ready" || status == "sleeping"
}

// ---- /v1/chat/completions ----

type chatRequest struct {
	Model       string        `json:"model"`
	Messages    []chatMessage `json:"messages"`
	Stream      bool          `json:"stream,omitempty"`
	Temperature *float32      `json:"temperature,omitempty"`
	TopP        *float32      `json:"top_p,omitempty"`
	MaxTokens   *int          `json:"max_tokens,omitempty"`
	Stop        []string      `json:"stop,omitempty"`
	// ResponseFormat asks for a shaped answer — {"type":"json_object"} or a
	// full json_schema. Carried verbatim to the engine (T10.14).
	ResponseFormat json.RawMessage `json:"response_format,omitempty"`
	// Tools declares the functions the model may call and ToolChoice how
	// freely. Both verbatim to the engine; the model's calls come back in
	// `tool_calls` and the CALLER runs the function (T10.8).
	Tools      json.RawMessage `json:"tools,omitempty"`
	ToolChoice json.RawMessage `json:"tool_choice,omitempty"`
	// Opod is the namespaced bag for per-request routing overrides —
	// fallbacks, retry count, retry backoff. Nested rather than top-level
	// so we don't risk shadowing future OpenAI fields. Equivalent
	// `X-Opod-*` headers work too; body wins on conflict.
	Opod *opodExtras `json:"opod,omitempty"`
}

// chatRequestKeys are the keys a decode into chatRequest consumes. Every other
// key of the body — `user`, `seed`, `logprobs`, `top_k`, … — is carried to the
// engine untouched (engines.ChatRequest.Extra, PLAN T17.1). `opod` is in this
// set because it is a field above: the routing bag is ours and never reaches
// an engine.
var chatRequestKeys = engines.JSONFieldNames(chatRequest{})

// opodExtras is the optional `opod.*` block carried inside an
// otherwise OpenAI/Anthropic-shaped request. Each field is mirrored by
// a header for clients that can only inject headers (curl one-liners,
// proxy-rewrites).
type opodExtras struct {
	Fallbacks      []string `json:"fallbacks,omitempty"`
	NumRetries     int      `json:"num_retries,omitempty"`
	RetryBackoffMS int      `json:"retry_backoff_ms,omitempty"`
	// Sort reorders the candidate chain by a metric: latency |
	// throughput. The `:nitro` model-name suffix is a shortcut for
	// throughput; this explicit field wins over the suffix when both
	// are present.
	Sort  string `json:"sort,omitempty"`
	Cache *struct {
		Namespace string `json:"namespace,omitempty"`
	} `json:"cache,omitempty"`
}

type chatMessage struct {
	Role string `json:"role"`
	// Content is either a JSON string (text-only) or a JSON array of content
	// parts per the OpenAI multimodal spec, e.g.
	//   [{"type":"text","text":"…"},
	//    {"type":"image_url","image_url":{"url":"data:image/png;base64,…"}}]
	// Parsed by toEngineMessages (engines.ParseContent).
	Content json.RawMessage `json:"content"`
	// ToolCalls carries the model's calls on an ANSWER, and is read back on
	// the NEXT request: the standard client appends the assistant message it
	// just received and then the tool result beside it. ToolCallID is what
	// that `tool`-role result answers, and engines require it. Carrying the
	// call out and not back in is single-turn tool calling, which is not what
	// the API means (T10.8).
	ToolCalls  json.RawMessage `json:"tool_calls,omitempty"`
	ToolCallID string          `json:"tool_call_id,omitempty"`
	// ReasoningContent is a reasoning model's thinking on an ANSWER, as the
	// engine's reasoning parser split it out (T33.2) — the name most clients
	// read (DeepSeek's, SGLang's). Never sent to an engine.
	ReasoningContent string `json:"reasoning_content,omitempty"`
}

type chatResponse struct {
	ID                string       `json:"id"`
	Object            string       `json:"object"`
	Created           int64        `json:"created"`
	Model             string       `json:"model"`
	SystemFingerprint string       `json:"system_fingerprint,omitempty"`
	Choices           []chatChoice `json:"choices"`
	Usage             usage        `json:"usage"`
}

type chatChoice struct {
	Index        int             `json:"index"`
	Message      chatMessage     `json:"message"`
	Logprobs     json.RawMessage `json:"logprobs,omitempty"`
	FinishReason string          `json:"finish_reason"`
}

type usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
	// PromptTokensDetails carries the engine's prefix-cache count, as OpenAI's
	// answer does (usage.prompt_tokens_details.cached_tokens) — a client or a
	// gateway in front reads it for cost; absent when the engine reported none.
	PromptTokensDetails *promptTokensDetails `json:"prompt_tokens_details,omitempty"`
}

type promptTokensDetails struct {
	CachedTokens int `json:"cached_tokens"`
}

// openAIUsage is an engine's usage in the OpenAI answer's shape. The cached
// count reached the usage record (T32.47) but not the client: the answer's
// usage had the three counts only.
func openAIUsage(u *engines.Usage) usage {
	out := usage{PromptTokens: u.PromptTokens, CompletionTokens: u.CompletionTokens, TotalTokens: u.TotalTokens}
	if u.CachedTokens > 0 {
		out.PromptTokensDetails = &promptTokensDetails{CachedTokens: u.CachedTokens}
	}
	return out
}

type chatChunk struct {
	ID      string            `json:"id"`
	Object  string            `json:"object"`
	Created int64             `json:"created"`
	Model   string            `json:"model"`
	Choices []chatChunkChoice `json:"choices"`
	Usage   *usage            `json:"usage,omitempty"`
}

type chatChunkChoice struct {
	Index        int             `json:"index"`
	Delta        map[string]any  `json:"delta"`
	Logprobs     json.RawMessage `json:"logprobs,omitempty"`
	FinishReason *string         `json:"finish_reason"`
}

// ChatCompletions handles POST /v1/chat/completions, both streaming and not.
func (h *Handler) ChatCompletions(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	r = r.WithContext(router.WithTrace(r.Context())) // which worker served it → usage row
	// The body as the middleware chain already read it (body.go) — one read
	// per request.
	body, r, err := requestBody(r)
	if err != nil {
		BodyReadError(w, err)
		return
	}
	var req chatRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", "Invalid JSON body: "+err.Error())
		return
	}
	if len(req.Messages) == 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", "messages cannot be empty")
		return
	}
	// The fields we do not model, from the same bytes the struct came from.
	extra, err := engines.ExtraFields(body, chatRequestKeys)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", "Invalid JSON body: "+err.Error())
		return
	}
	if err := engines.CheckSingleChoice(extra); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	// Strip an OpenRouter-style `:nitro` routing suffix before
	// model resolution — it's a routing hint, not part of the model id.
	// Usage records and the response `model` field carry the base id.
	requested, sortHint := models.SplitSortSuffix(req.Model)
	if requested == "" || requested == "auto" {
		requested = h.Default
	}
	// Validate the model exists in the catalog, but do NOT substitute the
	// engine-native name here. The router routes by CATALOG id (placements are
	// catalog-keyed) and resolves to the native name at dispatch — locally via
	// SetLocalResolver, or on the worker for remote placements. Passing the
	// native name here made the router query placements by native name, never
	// match a worker, and fall through to the local engine → 404.
	if _, err := h.ResolveModel(requested); err != nil {
		writeJSONError(w, http.StatusNotFound, "model_not_found", err.Error())
		return
	}

	engineReq := engines.ChatRequest{
		Model:       requested,
		Messages:    toEngineMessages(req.Messages),
		Temperature: req.Temperature,
		TopP:        req.TopP,
		MaxTokens:   req.MaxTokens,
		Stop:        req.Stop,
		Stream:      true, // we always stream from the engine; aggregate if needed

		ResponseFormat: req.ResponseFormat,
		Tools:          req.Tools,
		ToolChoice:     req.ToolChoice,
		Extra:          extra,
	}

	// An image for a model the catalog does not call a vision model is refused
	// by name: the engine would answer about the text alone (T16.2). A model
	// the catalog does not know is passed on, and its engine answers — and so
	// is an entry tagged `user`, which a manager wrote for a model of its
	// owner's (a sharded one), not a catalog claim about it.
	if engines.HasImages(engineReq.Messages) {
		if e, ok := h.catalogEntry(requested); ok && !slices.Contains(e.Tags, "user") && !slices.Contains(e.Capabilities, "vision") {
			writeJSONError(w, http.StatusBadRequest, "unsupported_request",
				fmt.Sprintf("%s is not a vision model (its catalog entry does not list `vision`), so `image_url` cannot be served: send text only, or use a vision model", requested))
			return
		}
	}

	// Per-request routing overrides (opod.fallbacks / opod.num_retries /
	// opod.retry_backoff_ms / opod.sort in the body or X-Opod-*
	// headers, plus any :nitro suffix) attach to the context the
	// router reads.
	ctx := overridesContext(r, req.Opod, h.Store, requested, sortHint)

	// From the request's arrival, not from here: on a leader the admission
	// gate may have held it for a slot (arrival.go), and that wait is part of
	// both the time to first token and the latency the caller saw.
	start := arrivalOf(r.Context())
	stream, err := h.Engine.Chat(ctx, engineReq)
	if err != nil {
		// A caller that left before the first event is "cancelled", as it is
		// after one (unfinishedOutcome); nobody is left to read an answer.
		h.recordUsage(r.Context(), OpChat, requested, nil, time.Since(start), unfinishedOutcome(r.Context()))
		if r.Context().Err() != nil {
			return
		}
		// A field the ENGINE cannot honour: the caller must see which one, and
		// a 400 is the honest status — nothing upstream failed (T10.8).
		var unsup *engines.UnsupportedRequestError
		if errors.As(err, &unsup) {
			writeJSONError(w, http.StatusBadRequest, "unsupported_request", unsup.Error())
			return
		}
		if status, code, msg, ok := upstreamPassthrough(err); ok {
			// The engine answered with a status the caller must see as-is
			// (rate limit, not ready, bad request, unknown model): relay it —
			// a remote endpoint's leader is a proxy, not the origin of the fault.
			if status == http.StatusServiceUnavailable || status == http.StatusTooManyRequests {
				w.Header().Set("Retry-After", "10")
			}
			writeJSONError(w, status, code, msg)
			return
		}
		if msg, gone := workerGone(failedNode(ctx, err), err); gone {
			w.Header().Set("Retry-After", "10")
			writeJSONError(w, http.StatusServiceUnavailable, "worker_unreachable", msg)
			return
		}
		if msg, gone := gangGone(failedNode(ctx, err), err); gone {
			w.Header().Set("Retry-After", "10")
			writeJSONError(w, http.StatusServiceUnavailable, "gang_unreachable", msg)
			return
		}
		if why, gone := h.capacityGone(ctx, requested, failedNode(ctx, err), err); gone {
			w.Header().Set("Retry-After", "10")
			writeJSONError(w, http.StatusServiceUnavailable, "unavailable", why)
			return
		}
		code, msg := classifyEngineError(h.Engine, err)
		writeJSONError(w, http.StatusBadGateway, code, msg)
		return
	}

	id := "chatcmpl-" + randID()
	created := time.Now().Unix()

	if req.Stream {
		h.streamResponse(w, r, stream, id, created, requested, start)
		return
	}
	h.aggregateResponse(w, r, stream, id, created, requested, start)
}

func (h *Handler) streamResponse(w http.ResponseWriter, r *http.Request,
	stream <-chan engines.StreamEvent, id string, created int64, modelOut string, start time.Time) {

	// Drain the stream channel on exit so the engine producer never blocks on
	// a full buffer when the client disconnects. The engine goroutine respects
	// ctx and will exit promptly; this is belt-and-suspenders.
	defer drainStream(stream)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	flusher, _ := w.(http.Flusher)
	// Reused across every delta of this stream (T15.13).
	var buf, chunk []byte
	// Time to the first token the client can use (R15.13): the role chunk is
	// protocol, not content, so the clock stops at the first delta. A stream
	// that never produces one leaves it zero rather than claiming a number.
	var ttft time.Duration
	// The content chunks that reached the caller: what a stream that ends
	// without the engine's own usage (broken, errored, cancelled) is metered
	// at, so the usage row counts what was delivered instead of 0.
	var delivered int

	// first chunk announces the assistant role
	sendChunk(w, flusher, chatChunk{
		ID: id, Object: "chat.completion.chunk", Created: created, Model: modelOut,
		Choices: []chatChunkChoice{{
			Index: 0,
			Delta: map[string]any{"role": "assistant"},
		}},
	})

	for ev := range stream {
		// Bail before writing if the client is gone — avoids broken-pipe noise.
		if r.Context().Err() != nil {
			h.recordUsage(r.Context(), OpChat, modelOut, deliveredUsage(delivered), time.Since(start), "cancelled")
			return
		}
		if ev.Err != nil {
			h.recordUsage(r.Context(), OpChat, modelOut, deliveredUsage(delivered), time.Since(start), "error")
			writeSSEError(w, flusher, h.Engine, servedBy(r.Context(), ev.Err))
			return
		}
		if ev.Done {
			reason := ev.Reason
			if reason == "" {
				reason = "stop"
			}
			finalChunk := chatChunk{
				ID: id, Object: "chat.completion.chunk", Created: created, Model: modelOut,
				Choices: []chatChunkChoice{{
					Index:        0,
					Delta:        map[string]any{},
					FinishReason: &reason,
				}},
			}
			if ev.Usage != nil {
				u := openAIUsage(ev.Usage)
				finalChunk.Usage = &u
			}
			sendChunk(w, flusher, finalChunk)
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			h.recordUsageTTFT(r.Context(), OpChat, modelOut, ev.Usage, time.Since(start), ttft, "ok")
			return
		}
		if ev.Reasoning != "" {
			// The thinking, relayed as it comes (T33.2); it is output, so the
			// first of it stops the TTFT clock like a token of the answer.
			sendChunk(w, flusher, chatChunk{
				ID: id, Object: "chat.completion.chunk", Created: created, Model: modelOut,
				Choices: []chatChunkChoice{{Index: 0, Delta: map[string]any{"reasoning_content": ev.Reasoning}}},
			})
			delivered++
			if ttft == 0 {
				ttft = time.Since(start)
			}
		}
		if engines.HasJSON(ev.ToolCalls) {
			// Relayed as the engine sent them: the OpenAI wire says a
			// streaming caller merges the fragments themselves, and merging
			// here would mean holding the answer back to do it (T10.8).
			sendChunk(w, flusher, chatChunk{
				ID: id, Object: "chat.completion.chunk", Created: created, Model: modelOut,
				Choices: []chatChunkChoice{{
					Index: 0,
					Delta: map[string]any{"tool_calls": ev.ToolCalls},
				}},
			})
			if ttft == 0 {
				ttft = time.Since(start) // a tool call IS the answer: the clock stops here too
			}
			if ev.Delta == "" {
				delivered++ // a chunk with content too is counted once, below
			}
		}
		if ev.Delta != "" {
			delivered++
		}
		if ev.Delta != "" && ttft == 0 {
			ttft = time.Since(start)
		}
		if engines.HasJSON(ev.Logprobs) {
			// The caller asked for logprobs (T17.1): the chunk carries them
			// beside its content. Rare next to a plain token, so the struct
			// encoder is fine here; the fast appender has no logprobs field.
			delta := map[string]any{}
			if ev.Delta != "" {
				delta["content"] = ev.Delta
			}
			sendChunk(w, flusher, chatChunk{
				ID: id, Object: "chat.completion.chunk", Created: created, Model: modelOut,
				Choices: []chatChunkChoice{{Index: 0, Delta: delta, Logprobs: ev.Logprobs}},
			})
			continue
		}
		if ev.Delta != "" {
			// The per-token chunk, appended by hand into one reused buffer:
			// byte-identical to sendChunk(chatChunk{…}) and a fraction of its
			// cost (engines.AppendChatDeltaChunk, T15.13).
			buf = engines.AppendSSEData(buf[:0], engines.AppendChatDeltaChunk(chunk[:0], id, created, modelOut, ev.Delta))
			chunk = chunk[:0]
			_, _ = w.Write(buf)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}
	// The producer closed the stream without a final event. That is what a
	// client disconnect looks like from here (every producer stops sending once
	// the request context is done), and it still owes a usage row. With the
	// client still there it is an answer cut short, and is said to be one.
	if r.Context().Err() == nil {
		writeSSEError(w, flusher, h.Engine, servedBy(r.Context(), engines.StreamUnfinished(h.Engine.Name())))
	}
	h.recordUsage(r.Context(), OpChat, modelOut, deliveredUsage(delivered), time.Since(start), unfinishedOutcome(r.Context()))
}

// deliveredUsage is the usage of a stream that ended without the engine's own
// count: the completion tokens are the content chunks the caller received —
// one token each on llama.cpp and on vLLM's default stream, so an estimate
// where an engine batches several tokens into one chunk. The prompt tokens
// are unknown (0): only the engine counts them. nil when nothing reached the
// caller, as before.
func deliveredUsage(chunks int) *engines.Usage {
	if chunks == 0 {
		return nil
	}
	return &engines.Usage{CompletionTokens: chunks, TotalTokens: chunks}
}

// unfinishedOutcome names a stream that ended without its final event: the
// caller went away, or the engine stopped short.
func unfinishedOutcome(ctx context.Context) string {
	if ctx.Err() != nil {
		return "cancelled"
	}
	return "error"
}

// drainStream consumes any remaining events on the channel in a goroutine so
// the producer never blocks. The producer also respects ctx, so this returns
// quickly in practice.
func drainStream(stream <-chan engines.StreamEvent) {
	go func() {
		for range stream {
		}
	}()
}

func (h *Handler) aggregateResponse(w http.ResponseWriter, r *http.Request, stream <-chan engines.StreamEvent,
	id string, created int64, modelOut string, start time.Time) {
	defer drainStream(stream)

	// A Builder, not `text +=`: the concat re-copied the whole answer so far on
	// every token — quadratic, 91× slower at 2000 tokens — while the worker's
	// half of this same function (agent.writeAggregate) already did it right.
	var text strings.Builder
	var tools engines.ToolCallAccumulator
	var logprobs engines.LogprobsAccumulator
	var thinking strings.Builder // the reasoning parser's output (T33.2)
	var u *engines.Usage
	reason := "stop"
	done := false
	for ev := range stream {
		if ev.Err != nil {
			h.recordUsage(r.Context(), OpChat, modelOut, nil, time.Since(start), "error")
			writeJSONError(w, http.StatusBadGateway, "upstream_error", servedBy(r.Context(), ev.Err).Error())
			return
		}
		if ev.Done {
			done = true
			u = ev.Usage
			if ev.Reason != "" {
				reason = ev.Reason
			}
			break
		}
		tools.Add(ev.ToolCalls)
		logprobs.Add(ev.Logprobs)
		text.WriteString(ev.Delta)
		thinking.WriteString(ev.Reasoning)
	}
	// Every client branches on `tool_calls` to decide whether to run a
	// function, so an answer that HAS calls and says "stop" is a call nobody
	// acts on. An engine that sent no finish reason of its own gets the one
	// its own content implies (review finding, 2026-10-05).
	if !tools.Empty() && reason == "stop" {
		reason = "tool_calls"
	}
	if n := tools.Skipped(); n > 0 {
		slog.Warn("tool-call fragments did not parse; the merged answer is incomplete",
			"skipped", n, "model", modelOut)
	}
	if !done {
		// The caller left while the answer was being gathered — nobody is there
		// to read a body — or the answer stopped short of its end. Neither row
		// may claim the request succeeded.
		h.recordUsage(r.Context(), OpChat, modelOut, nil, time.Since(start), unfinishedOutcome(r.Context()))
		if r.Context().Err() == nil {
			writeJSONError(w, http.StatusBadGateway, "upstream_error", servedBy(r.Context(), engines.StreamUnfinished(h.Engine.Name())).Error())
		}
		return
	}
	resp := chatResponse{
		ID: id, Object: "chat.completion", Created: created, Model: modelOut,
		Choices: []chatChoice{{
			Index:        0,
			Message:      chatMessage{Role: "assistant", Content: jsonString(text.String()), ToolCalls: callsJSON(&tools), ReasoningContent: thinking.String()},
			Logprobs:     logprobs.JSON(),
			FinishReason: reason,
		}},
	}
	if u != nil {
		resp.Usage = openAIUsage(u)
	}
	writeJSON(w, http.StatusOK, resp)
	deliver(w)
	h.recordUsage(r.Context(), OpChat, modelOut, u, time.Since(start), "ok")
}

// ResolveModel maps the OpenAI "model" field to the engine-native identifier.
// If the requested ID matches a catalog entry, the engine-specific name
// (e.g. ollama_name) is returned; otherwise the input is passed through so users
// can specify raw engine model names directly.
func (h *Handler) ResolveModel(catalogID string) (string, error) {
	if catalogID == "" {
		return "", fmt.Errorf("no model specified and no default configured")
	}
	if eng, ok := h.lookupModelByCatalogID(catalogID); ok {
		return eng, nil
	}
	return catalogID, nil
}

// lookupModelByCatalogID picks the engine-native model name for the configured
// engine. Catalog entries can carry both an Ollama tag (source.ollama_name) and
// an HF repo (source.repo); we pick the right one based on which engine the
// gateway is talking to.
// catalogEntry is the catalog's entry for a model id.
func (h *Handler) catalogEntry(id string) (models.Entry, bool) {
	for _, e := range h.Catalog {
		if e.ID == id {
			return e, true
		}
	}
	return models.Entry{}, false
}

func (h *Handler) lookupModelByCatalogID(catalogID string) (engineModel string, ok bool) {
	for _, e := range h.Catalog {
		if e.ID != catalogID {
			continue
		}
		switch h.Engine.Name() {
		case "ollama":
			if e.Source.OllamaName != "" {
				return e.Source.OllamaName, true
			}
		case "vllm", "mlx", "mlx-lm":
			if e.Source.Repo != "" {
				return e.Source.Repo, true
			}
			if e.Source.Path != "" {
				return e.Source.Path, true
			}
		}
		return e.ID, true
	}
	return "", false
}

// ---- helpers ----

func toEngineMessages(in []chatMessage) []engines.Message {
	out := make([]engines.Message, 0, len(in))
	for _, m := range in {
		text, images := engines.ParseContent(m.Content)
		out = append(out, engines.Message{
			Role: m.Role, Content: text, Images: images,
			ToolCalls: m.ToolCalls, ToolCallID: m.ToolCallID,
		})
	}
	return out
}

// jsonString returns a json.RawMessage holding the JSON encoding of s — so
// a chatMessage built for a response renders `"content": "…"` instead of the
// raw byte slice. Errors here are unreachable (string marshal always works).
func jsonString(s string) json.RawMessage {
	b, _ := json.Marshal(s)
	return b
}

func sendChunk(w http.ResponseWriter, flusher http.Flusher, c chatChunk) {
	b, _ := json.Marshal(c)
	_, _ = io.WriteString(w, "data: ")
	_, _ = w.Write(b)
	_, _ = io.WriteString(w, "\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}

func writeSSEError(w http.ResponseWriter, flusher http.Flusher, eng engines.Engine, err error) {
	code, msg := classifyEngineError(eng, err)
	body := map[string]any{"error": map[string]any{"type": code, "message": msg}}
	b, _ := json.Marshal(body)
	_, _ = io.WriteString(w, "data: ")
	_, _ = w.Write(b)
	_, _ = io.WriteString(w, "\n\n")
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}

// classifyEngineError inspects the engine error and returns a typed
// code + an actionable message. Connection-refused / timeout / no-such-
// host all collapse to "engine_unreachable" with the engine name + URL
// + start-hint so the API consumer (and their UI) can show something
// better than "engine error: dial tcp …".
func classifyEngineError(eng engines.Engine, err error) (code, msg string) {
	// A stream that had started and then failed — the engine sent an error
	// in it, or it broke — came from an engine that WAS reached: "not
	// reachable" and a hint to start the leader's own engine would be two
	// wrong things, and a worker relaying its engine's break carries "EOF".
	if errors.Is(err, engines.ErrStreamErrored) || errors.Is(err, engines.ErrStreamBroken) {
		return "upstream_error", err.Error()
	}
	// A typed non-2xx answer came from a server that WAS reached — a worker
	// relaying its own engine's failure among them, whose text may well say
	// "connection refused" about the worker's engine. The hint to start the
	// leader's own engine would be wrong by construction.
	if errors.Is(err, engines.ErrUpstream) {
		return "upstream_error", err.Error()
	}
	s := strings.ToLower(err.Error())
	unreachable := errors.Is(err, engines.ErrUnreachable) ||
		strings.Contains(s, "connection refused") ||
		strings.Contains(s, "no such host") ||
		strings.Contains(s, "i/o timeout") ||
		strings.Contains(s, "context deadline exceeded") ||
		strings.Contains(s, "connect: ") ||
		strings.Contains(s, "eof")
	if !unreachable {
		return "upstream_error", err.Error()
	}
	hint := engineRestartHint(eng.Name())
	return "engine_unreachable", fmt.Sprintf("%s at %s is not reachable (%v). %s",
		eng.Name(), eng.Endpoint(), err, hint)
}

// servedBy names the worker or gang a failed stream came from, when it was
// not the leader's own engine, so a caller reading "stream error: …" knows
// where to look. The error's type is kept (errors.Is still holds).
func servedBy(ctx context.Context, err error) error {
	node := router.NodeFrom(ctx)
	if node == "" || node == "local" {
		return err
	}
	who := "worker " + node
	if strings.HasPrefix(node, "shard:") {
		who = "gang " + node
	}
	return fmt.Errorf("%w (from %s)", err, who)
}

// gangGone is workerGone for a SHARDED model: the coordinator the router
// picked could not be reached. A gang's requests are accounted under the
// pseudo node id "shard:<model>[:<gang>]", which workerGone excludes on
// purpose — a gang is not a worker and must not be benched like one — and the
// exclusion also dropped it out of the honest answer, so it fell through to
// classifyEngineError and the caller was told the LEADER's own engine was
// unreachable, with a hint to start llama-server.
//
// Measured on the design-partner cell (2026-09-20) in the window right after a
// park/wake: core re-formed the gang within the plan, vLLM was still loading
// across the Ray cluster, and the caller got
// `vllm at http://127.0.0.1:8000 is not reachable (… 10.42.1.72:9100 connect:
// connection refused)` — two wrong things in one sentence, neither of them
// something the caller can act on. It is a wake in progress: 503 +
// Retry-After, in the gang's name.
func gangGone(node string, err error) (string, bool) {
	if !strings.HasPrefix(node, "shard:") || !nothingAnswered(err) {
		return "", false
	}
	return fmt.Sprintf("the gang serving this model is not answering yet: its coordinator has been formed but may still be loading the model, or a part went away. Nothing else can take this request right now; retry shortly (%v)", err), true
}

// failedNode is the worker or gang whose error err is (router.FailedNode),
// else the last one the request was dispatched to (router.NodeFrom). When
// every worker failed the router returns the first one's error, so naming the
// last one tried put one worker in the headline and another's error in the
// brackets.
func failedNode(ctx context.Context, err error) string {
	return router.FailedNode(err, router.NodeFrom(ctx))
}

// workerGone says whether a failed dispatch is "the worker the router picked
// could not be reached, and it had no other to ask" — node is the worker whose
// error err is (failedNode). That is not a fault of the
// leader's own engine, which is what classifyEngineError describes (with a hint
// to start it): it is no capacity right now — a worker that was parked, moved
// or died and still looks alive for a heartbeat or two. The caller answers 503
// + Retry-After, the same thing a leader with no live worker says.
func workerGone(node string, err error) (string, bool) {
	if node == "" || node == "local" || strings.HasPrefix(node, "shard:") || !nothingAnswered(err) {
		return "", false
	}
	if errors.Is(err, engines.ErrWorkerEngineUnreachable) {
		return fmt.Sprintf("the engine on worker %s is not answering (it may be restarting) and no other worker can take this request right now; retry shortly (%v)", node, err), true
	}
	return fmt.Sprintf("worker %s could not be reached and no other worker can take this request right now; retry shortly (%v)", node, err), true
}

// capacityGone says whether a request the gate let through failed only because
// no worker was left to take it by the time the router picked: the router
// then falls back to the leader's own engine, and on a leader that serves
// through workers that engine is not there, so its "connection refused" came
// back as 502 with a hint to start llama-server — two wrong things (measured
// on the design-partner cell, PLAN T8.21: both engines killed, the heartbeat
// dropped the placements between the gate and the pick). The leader's own
// answer for the model, asked again now, is the honest one: 503 + Retry-After
// naming the engines restarting, the workers lost or the wake. When it says
// something can serve, the leader's own engine really failed and
// classifyEngineError describes it, as before.
func (h *Handler) capacityGone(ctx context.Context, model, node string, err error) (string, bool) {
	if h.Unavailable == nil || (node != "" && node != "local") || !nothingAnswered(err) {
		return "", false
	}
	why := h.Unavailable(ctx, model)
	return why, why != ""
}

// nothingAnswered is the router's own test for "the worker or gang gave the
// caller nothing": it could not be reached, or it answered and its stream
// broke before the first event. Either way the dispatch had no other to ask,
// and the honest answer is no capacity right now (workerGone, gangGone).
func nothingAnswered(err error) bool {
	return errors.Is(err, engines.ErrUnreachable) || errors.Is(err, engines.ErrBrokeBeforeFirstEvent)
}

// upstreamPassthrough decides whether an engine's non-2xx answer is relayed
// with its own status. Client-side statuses (400, 404, 413, 422, 429) and
// "not ready" (503) are the caller's business; auth failures against the
// engine (401/403) and server faults stay 502 — those are ours to fix.
// The message is the upstream's own `error.message` when the body is
// OpenAI-shaped, else the trimmed body.
func upstreamPassthrough(err error) (status int, code, msg string, ok bool) {
	var up *engines.UpstreamError
	if !errors.As(err, &up) {
		return 0, "", "", false
	}
	switch up.Status {
	case http.StatusBadRequest, http.StatusNotFound, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity,
		http.StatusTooManyRequests, http.StatusServiceUnavailable:
	default:
		return 0, "", "", false
	}
	msg = up.Body
	var shaped struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
		} `json:"error"`
	}
	if json.Unmarshal([]byte(up.Body), &shaped) == nil && shaped.Error.Message != "" {
		msg = shaped.Error.Message
	}
	if msg == "" {
		msg = http.StatusText(up.Status)
	}
	code = "upstream_" + strconv.Itoa(up.Status)
	if shaped.Error.Type != "" {
		code = shaped.Error.Type
	}
	return up.Status, code, up.Engine + ": " + msg, true
}

// engineRestartHint renders the driver's StartHint (owned by the driver
// package, shared with cmd/opod) as a sentence.
func engineRestartHint(name string) string {
	if _, known := engines.Lookup(name); !known {
		return "Check the engine endpoint in `~/.opod/config.yaml` and confirm it is listening."
	}
	hint := engines.StartHint(name)
	return strings.ToUpper(hint[:1]) + hint[1:] + "."
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// deliver hands a non-streamed answer to the client before anything else
// runs on the request. Without it the body sat in the server's buffer until
// the handler returned, so the client waited for the usage row's SQLite
// insert (up to its 5 s busy timeout) on every chat, embeddings and rerank
// answer that was not streamed. A wrapper that buffers the whole answer (the
// Messages translation) writes it here instead of when the route returns.
func deliver(w http.ResponseWriter) {
	if f, ok := w.(interface{ Finish() }); ok {
		f.Finish()
		return
	}
	_ = http.NewResponseController(w).Flush()
}

func writeJSONError(w http.ResponseWriter, status int, code, msg string) {
	body := map[string]any{"error": map[string]any{"type": code, "message": msg}}
	writeJSON(w, status, body)
}

func randID() string {
	buf := make([]byte, 9)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}

// callsJSON renders the merged tool calls as the response field, or nil when
// the model made none — the key is then absent rather than empty, because a
// client that sees it reasonably assumes there is a call in it.
func callsJSON(a *engines.ToolCallAccumulator) json.RawMessage {
	calls := a.Calls()
	if len(calls) == 0 {
		return nil
	}
	raw, err := json.Marshal(calls)
	if err != nil {
		return nil
	}
	return raw
}
