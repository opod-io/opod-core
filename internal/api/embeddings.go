package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/opod-io/opod-core/internal/cache"
	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/metrics"
	"github.com/opod-io/opod-core/internal/models"
	"github.com/opod-io/opod-core/internal/router"
)

// ---- /v1/embeddings ----
//
// OpenAI-compatible embedding endpoint. Request shape:
//
//	{
//	  "model": "nomic-embed-text",
//	  "input": "the cat sat on the mat"          // OR ["sentence 1", "sentence 2"]
//	}
//
// Response shape:
//
//	{
//	  "object": "list",
//	  "data": [{"object": "embedding", "embedding": [floats…], "index": 0}, …],
//	  "model": "nomic-embed-text",
//	  "usage": {"prompt_tokens": 12, "total_tokens": 12}
//	}

type embeddingRequest struct {
	Model string          `json:"model"`
	Input json.RawMessage `json:"input"` // string or array of strings
	User  string          `json:"user,omitempty"`
}

type embeddingObject struct {
	Object    string    `json:"object"`
	Embedding []float32 `json:"embedding"`
	Index     int       `json:"index"`
}

type embeddingResponse struct {
	Object string            `json:"object"`
	Data   []embeddingObject `json:"data"`
	Model  string            `json:"model"`
	Usage  usage             `json:"usage"`
}

// Embeddings handles POST /v1/embeddings.
func (h *Handler) Embeddings(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	// The body as the middleware chain already read it (body.go): one read
	// per request, and a deterministic cache key is built from the same bytes.
	body, r, err := requestBody(r)
	if err != nil {
		BodyReadError(w, err)
		return
	}

	// Cache lookup: embeddings are deterministic for fixed
	// (model, input), so this is the highest-ROI cache path. Skipped
	// when Cache-Control: no-cache / no-store is set, or when the
	// global cache isn't configured.
	if h.Policy().Cache != nil && !cacheBypass(r) {
		key := cache.KeyForRequest("/v1/embeddings", body, cacheNamespaceFromBody(body))
		if v, ok := h.Policy().Cache.Get(r.Context(), key); ok {
			metrics.ObserveCacheHit("embeddings")
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Opod-Cache", "hit")
			_, _ = w.Write(v)
			return
		}
		// Stash the key for later (post-handler) Set.
		r = r.WithContext(withEmbeddingCacheKey(r.Context(), key))
		metrics.ObserveCacheMiss("embeddings")
	}

	var req embeddingRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", "Invalid JSON body: "+err.Error())
		return
	}
	if len(req.Input) == 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", "input is required")
		return
	}

	inputs, err := parseEmbeddingInput(req.Input)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	if len(inputs) == 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", "input must contain at least one non-empty string")
		return
	}

	// The engine must implement EmbedEngine. The Router does this by
	// asserting on the picked backend; other engines that lack embedding
	// support surface as 501 here.
	ee, ok := h.Engine.(engines.EmbedEngine)
	if !ok {
		writeJSONError(w, http.StatusNotImplemented, "embeddings_not_supported",
			"the configured engine does not support embeddings")
		return
	}

	// The routing suffix works here too (`nomic-embed-text:nitro`), though
	// embedding chains are short — strip so the engine sees the base id.
	requested, sortHint := models.SplitSortSuffix(req.Model)
	if requested == "" {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", "model is required")
		return
	}
	// Validate the model exists, but do NOT substitute the engine-native
	// name: the router routes by CATALOG id (placements are catalog-keyed)
	// and resolves to the native name at dispatch, exactly as ChatCompletions
	// does. Passing the native name here made the placement lookup miss
	// every worker and fall through to the local engine.
	if _, err := h.ResolveModel(requested); err != nil {
		writeJSONError(w, http.StatusNotFound, "model_not_found", err.Error())
		return
	}

	r = r.WithContext(router.WithTrace(r.Context())) // which worker served it → usage row
	ctx := overridesContext(r, nil, h.Store, requested, sortHint)
	start := time.Now()
	res, err := ee.Embed(ctx, engines.EmbedRequest{
		Model:  requested,
		Inputs: inputs,
	})
	if err != nil {
		if msg, gone := workerGone(failedNode(ctx, err), err); gone { // no capacity right now, not a fault of ours (openai.go)
			w.Header().Set("Retry-After", "10")
			writeJSONError(w, http.StatusServiceUnavailable, "worker_unreachable", msg)
		} else if msg, gone := gangGone(failedNode(ctx, err), err); gone { // a gang still forming or loading (openai.go)
			w.Header().Set("Retry-After", "10")
			writeJSONError(w, http.StatusServiceUnavailable, "gang_unreachable", msg)
		} else if why, gone := h.capacityGone(ctx, requested, failedNode(ctx, err), err); gone { // no worker left by the pick (openai.go)
			w.Header().Set("Retry-After", "10")
			writeJSONError(w, http.StatusServiceUnavailable, "unavailable", why)
		} else if errors.Is(err, engines.ErrEmbedNotSupported) {
			writeJSONError(w, http.StatusNotImplemented, "embeddings_not_supported", err.Error())
		} else if status, code, msg, ok := upstreamPassthrough(err); ok {
			// The engine refused the input itself (longer than the window, an
			// unknown model): the caller's error with the engine's status, as
			// chat and rerank relay it — a 502 here made an input that can
			// never fit read as our failure, and clients retry a 502.
			if status == http.StatusServiceUnavailable || status == http.StatusTooManyRequests {
				w.Header().Set("Retry-After", "10")
			}
			writeJSONError(w, status, code, msg)
		} else {
			writeJSONError(w, http.StatusBadGateway, "upstream_error", err.Error())
		}
		h.recordUsage(r.Context(), OpEmbeddings, requested, nil, time.Since(start), "error")
		return
	}

	out := embeddingResponse{
		Object: "list",
		Model:  requested,
		Data:   make([]embeddingObject, 0, len(res.Vectors)),
	}
	for i, v := range res.Vectors {
		out.Data = append(out.Data, embeddingObject{
			Object:    "embedding",
			Embedding: v,
			Index:     i,
		})
	}
	if res.Usage != nil {
		out.Usage = usage{
			PromptTokens: res.Usage.PromptTokens,
			TotalTokens:  res.Usage.TotalTokens,
		}
	}

	// The call's usage, recorded below once the answer is delivered.
	var u *engines.Usage
	if res.Usage != nil {
		u = &engines.Usage{PromptTokens: res.Usage.PromptTokens, TotalTokens: res.Usage.TotalTokens}
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "encode_error", err.Error())
		h.recordUsage(r.Context(), OpEmbeddings, requested, u, time.Since(start), "error")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Opod-Cache", "miss")
	_, _ = w.Write(encoded)
	deliver(w)

	// Only once the client has its answer: the cache may be a network store and
	// the usage row is a SQLite insert, and neither is the caller's to wait for.
	if h.Policy().Cache != nil {
		if key, ok := embeddingCacheKeyFrom(r.Context()); ok {
			h.Policy().Cache.Set(r.Context(), key, encoded, 0) // use driver default TTL
		}
	}
	h.recordUsage(r.Context(), OpEmbeddings, requested, u, time.Since(start), "ok")
}

// cacheBypass honors RFC-7234 Cache-Control directives for opt-out.
func cacheBypass(r *http.Request) bool {
	cc := r.Header.Get("Cache-Control")
	if cc == "" {
		return false
	}
	cc = strings.ToLower(cc)
	return strings.Contains(cc, "no-cache") || strings.Contains(cc, "no-store")
}

// cacheNamespaceFromBody pulls opod.cache.namespace from a JSON
// body. Falls back to "" — the cache key is still unique per body.
func cacheNamespaceFromBody(body []byte) string {
	var probe struct {
		Opod struct {
			Cache struct {
				Namespace string `json:"namespace"`
			} `json:"cache"`
		} `json:"opod"`
	}
	_ = json.Unmarshal(body, &probe)
	return probe.Opod.Cache.Namespace
}

type embeddingCacheKey struct{}

func withEmbeddingCacheKey(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, embeddingCacheKey{}, key)
}

func embeddingCacheKeyFrom(ctx context.Context) (string, bool) {
	v, ok := ctx.Value(embeddingCacheKey{}).(string)
	return v, ok && v != ""
}

// parseEmbeddingInput accepts the OpenAI `input` field — either a single
// string or an array of strings — and returns a normalized list. Skips
// empty strings; returns an error for invalid JSON shape.
func parseEmbeddingInput(raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	// Try single string.
	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		if single == "" {
			return nil, nil
		}
		return []string{single}, nil
	}
	// Try array of strings.
	var multi []string
	if err := json.Unmarshal(raw, &multi); err == nil {
		out := multi[:0]
		for _, s := range multi {
			if s != "" {
				out = append(out, s)
			}
		}
		return out, nil
	}
	return nil, fmt.Errorf("input must be a string or array of strings")
}
