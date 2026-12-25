package api

// Embeddings go through the same attribution and routing rules as chat: the
// engine receives the CATALOG id (the router resolves the native name at
// dispatch; the native name here made placement lookups miss every worker)
// and the usage row names the worker that answered (audit 2026-09-07, C3 #4
// and #5 — embeddings were the one protocol whose rows carried no NodeID).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/router"
	"github.com/opod-io/opod-core/internal/store"
	catalog "github.com/opod-io/opod-core/pkg/catalog"
)

// embedStub stands in for the router: it records the model name it was
// handed and notes a worker on the request's trace, as a dispatch does.
type embedStub struct {
	engines.Engine
	gotModel string
}

func (e *embedStub) Name() string { return "vllm" }
func (e *embedStub) Embed(ctx context.Context, req engines.EmbedRequest) (engines.EmbedResponse, error) {
	e.gotModel = req.Model
	router.NoteNode(ctx, "w_1")
	return engines.EmbedResponse{Vectors: [][]float32{{0.1, 0.2}}, Usage: &engines.Usage{PromptTokens: 2, TotalTokens: 2}}, nil
}

func TestEmbeddings_RoutesByCatalogIDAndAttributesTheWorker(t *testing.T) {
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	stub := &embedStub{}
	sink := newUsageSink()
	h := &Handler{Engine: stub, Store: st, Usage: sink.add,
		// A catalog entry whose engine-native name differs from its id, so a
		// handler that resolved too early would hand the engine "org/fixture-embed".
		Catalog: []catalog.Entry{{ID: "fixture-embed", Source: catalog.Source{Repo: "org/fixture-embed"}}}}

	req := httptest.NewRequest(http.MethodPost, "/v1/embeddings", strings.NewReader(`{"model":"fixture-embed","input":"hello"}`))
	rec := httptest.NewRecorder()
	h.Embeddings(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var out embeddingResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || len(out.Data) != 1 {
		t.Fatalf("response: %v %s", err, rec.Body.String())
	}
	if stub.gotModel != "fixture-embed" {
		t.Fatalf("engine got %q, want the catalog id (the router resolves the native name at dispatch)", stub.gotModel)
	}
	if r := waitForUsage(t, sink); r.NodeID != "w_1" || r.Model != "fixture-embed" || r.Outcome != "ok" {
		t.Fatalf("usage record %+v: want NodeID w_1, model fixture-embed, outcome ok", r)
	}
}

// refusingEmbedder is a router whose picked engine has no embeddings route.
type refusingEmbedder struct{ engines.Engine }

func (e *refusingEmbedder) Name() string { return "trtllm" }
func (e *refusingEmbedder) Embed(ctx context.Context, req engines.EmbedRequest) (engines.EmbedResponse, error) {
	return engines.EmbedResponse{}, fmt.Errorf("engine trtllm: %w", engines.ErrEmbedNotSupported)
}

// An engine with no embeddings route is refused by name, as rerank is, and not
// relayed as a 502: a TensorRT-LLM endpoint answered "502 … 404 Not Found"
// (design-partner cell, 2026-11-07; PLAN T32.61).
func TestEmbeddingsOnAnEngineWithoutTheRouteAreRefusedByName(t *testing.T) {
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	sink := newUsageSink()
	h := &Handler{Engine: &refusingEmbedder{}, Store: st, Usage: sink.add,
		Catalog: []catalog.Entry{{ID: "chat-model", Source: catalog.Source{Repo: "org/chat-model"}}}}
	req := httptest.NewRequest(http.MethodPost, "/v1/embeddings", strings.NewReader(`{"model":"chat-model","input":"hello"}`))
	rec := httptest.NewRecorder()
	h.Embeddings(rec, req)
	if rec.Code != http.StatusNotImplemented || !strings.Contains(rec.Body.String(), "embeddings_not_supported") {
		t.Fatalf("want 501 embeddings_not_supported, got %d: %s", rec.Code, rec.Body.String())
	}
}

// failingEmbedder is a router whose picked engine answered with err.
type failingEmbedder struct {
	engines.Engine
	err error
}

func (e *failingEmbedder) Name() string     { return "llamacpp" }
func (e *failingEmbedder) Endpoint() string { return "http://127.0.0.1:8089" }
func (e *failingEmbedder) Embed(context.Context, engines.EmbedRequest) (engines.EmbedResponse, error) {
	return engines.EmbedResponse{}, e.err
}

// An input longer than the window is the caller's 400, named as the engine
// named it, and never a 502 a client retries; a dead engine is still a 502
// (design-partner cell, 2026-12-24: 2,049 tokens on a 2,048 window; PLAN T24.179).
func TestEmbeddingsLongerThanTheWindowAreTheCallers400(t *testing.T) {
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	overWindow := engines.Upstream("vllm", "POST /v1/embeddings", http.StatusBadRequest,
		[]byte(`{"error":{"code":400,"message":"request (2049 tokens) exceeds the available context size (2048 tokens), try increasing it","type":"exceed_context_size_error","n_prompt_tokens":2049,"n_ctx":2048}}`))
	for _, tc := range []struct {
		name       string
		err        error
		wantStatus int
		wantText   string
	}{
		{"over the window", overWindow, http.StatusBadRequest, "exceeds the available context size (2048 tokens)"},
		{"the engine's own fault", engines.Upstream("vllm", "POST /v1/embeddings", http.StatusInternalServerError, []byte("boom")),
			http.StatusBadGateway, "boom"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &Handler{Engine: &failingEmbedder{err: tc.err}, Store: st, Usage: newUsageSink().add,
				Catalog: []catalog.Entry{{ID: "fixture-embed", Source: catalog.Source{Repo: "org/fixture-embed"}}}}
			req := httptest.NewRequest(http.MethodPost, "/v1/embeddings", strings.NewReader(`{"model":"fixture-embed","input":"hello"}`))
			rec := httptest.NewRecorder()
			h.Embeddings(rec, req)
			if rec.Code != tc.wantStatus || !strings.Contains(rec.Body.String(), tc.wantText) {
				t.Fatalf("got %d %s, want %d naming %q", rec.Code, rec.Body.String(), tc.wantStatus, tc.wantText)
			}
		})
	}
}
