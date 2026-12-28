package router

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/metrics"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Chat dispatches a chat request, with optional fallback. Tries the primary
// model first; on synchronous error from Engine.Chat (the engine couldn't
// even start the stream), walks the fallback chain in order. Once the
// stream starts producing events, fallback is no longer possible —
// downstream errors propagate as-is.
//
// Tracing note: router.Chat starts a span at request entry. Each fallback
// attempt is a child span. The span covering the eventual successful
// candidate stays open across the streaming relay and is closed by the
// goroutine that drains the inner stream — so its duration matches actual
// time-to-completion, not just the time to start the stream.
func (r *Router) Chat(ctx context.Context, req engines.ChatRequest) (<-chan engines.StreamEvent, error) {
	// The leader's cache salt (cachesalt.go), before anything dispatches.
	if salt := cacheSaltFrom(ctx); salt != "" {
		req.CacheSalt = salt
	}
	ctx, span := tracer.Start(ctx, "router.Chat",
		trace.WithAttributes(
			attribute.String("opod.model.requested", req.Model),
			attribute.Bool("opod.stream", req.Stream),
		),
	)
	// Note: span.End() is called in the streaming goroutine for the winning
	// candidate (so its duration covers the full streamed response), or
	// inline below if every candidate fails synchronously.

	ctx = withPickState(ctx) // what this request remembers between picks (nextworker.go)
	ov := FromContext(ctx)
	if r.prefixAffinity {
		ctx = withPrefixKeys(ctx, prefixKeysOf(req, r.PrefixDepth()))
	}
	ctx = r.withPrefixBlocks(ctx, req)
	chain, source, chains := r.chainFor(req.Model, ov)
	switch {
	case ov.Sort != "":
		// Explicit per-request sort (`opod.sort` / `:nitro`)
		// wins over the latency-pressure reorder. Applies to per-request
		// chains too — sorting an explicit fallback list is still the
		// client's stated intent.
		chain = r.sortChain(chain, ov.Sort)
		span.SetAttributes(attribute.String("opod.sort", ov.Sort))
	case source == "catalog":
		// Latency-aware reorder applies only to the catalog chain —
		// per-request overrides are operator intent and shouldn't be
		// silently rearranged.
		if reordered, swapped := r.latency.reorderByLatency(chain); swapped {
			chain = reordered
			span.SetAttributes(
				attribute.Bool("opod.latency.reordered", true),
				attribute.String("opod.latency.front", chain[0]),
			)
		}
	}
	span.SetAttributes(
		attribute.Int("opod.fallback.chain_length", len(chain)),
		attribute.String("opod.fallback.source", source),
	)
	if ov.NumRetries > 0 {
		span.SetAttributes(
			attribute.Int("opod.retry.num_retries", ov.NumRetries),
			attribute.Int("opod.retry.backoff_ms", ov.RetryBackoffMS),
		)
	}

	var primaryErr error
	classified := false
	tried := 0 // tries of this candidate already spent on a worker the model left
	for i := 0; i < len(chain); i++ {
		candidate := chain[i]
		firstTry := tried
		tried = 0
		attempt := req
		attempt.Model = candidate
		attemptStart := time.Now()

		attemptCtx, attemptSpan := tracer.Start(ctx, "router.Chat.attempt",
			trace.WithAttributes(
				attribute.Int("opod.attempt", i),
				attribute.String("opod.model.candidate", candidate),
				attribute.Bool("opod.is_fallback", i > 0),
			),
		)

		eng, nodeID, err := r.pick(attemptCtx, candidate)
		if err != nil {
			attemptSpan.SetStatus(codes.Error, "pick failed")
			attemptSpan.RecordError(err)
			attemptSpan.End()
			if i == 0 && primaryErr == nil { // a worker's own error, when there was one, says more than "none left"
				primaryErr = err
			}
			continue
		}
		NoteNode(attemptCtx, nodeID) // usage attribution: the worker this attempt dispatches to
		// The prompt counts as held there from now until its engine says so
		// (ADR-130 §3): marked at the pick, not when the stream opens, so the
		// requests of a burst that are picked during this one's prefill follow it.
		r.markSent(ctx, nodeID)
		attemptSpan.SetAttributes(
			attribute.String("opod.engine", eng.Name()),
			attribute.String("opod.node_id", nodeID),
		)
		servingAttrs(attemptCtx, attemptSpan, candidate, nodeID) // gang and class, only when traced (T32.6)
		// pick() matched placements by CATALOG id. Now translate to the name the
		// chosen engine actually serves under, at DISPATCH. The resolver is engine-
		// aware: for ollama-native models it returns the native tag (e.g.
		// "llama3.2:1b") — which ollama serves under — and for others it returns the
		// catalog id, which vLLM workers serve under via --served-model-name. So one
		// resolve step feeds both local and remote workers the right name. (Doing
		// this BEFORE pick was the bug: it made the placement lookup miss.)
		if r.localResolve != nil {
			attempt.Model = r.localResolve(candidate)
		}

		// Retry loop wraps the engine.Chat call. Retries only apply to
		// failures before the stream's first event: the engine could not
		// begin the stream, or it answered 200 and the stream broke before
		// any event (firstEvent) — either way nothing of the answer exists
		// yet. Once an event is out, mid-stream errors are NOT retried — the
		// client has already begun seeing tokens.
		//
		// streamCancel is the cancel for the cancellable child context
		// of the *successful* stream — handed to the goroutine below.
		// Failed attempts cancel their own child ctx locally so vet (and
		// future readers) can see no context.CancelFunc leaks across the
		// loop boundary.
		var inner <-chan engines.StreamEvent
		var first *engines.StreamEvent // the stream's first event, read before it is handed on
		var streamCancel context.CancelFunc
		var lastErr error
		// The served start's time to first event and the uncached prompt
		// tokens it covered (-1 = no TTFT sample), for slow.go.
		var ttft time.Duration
		ttftTokens := -1
		left := 0       // the retry that found the model gone from this worker; 0 = none did
		noSlot := false // the wait gave the slot back and none came for the retry
		for retry := firstTry; retry <= ov.NumRetries; retry++ {
			if retry > firstTry { // the wait before firstTry was spent on the last worker
				if noSlot, lastErr = waitToRetry(attemptCtx, retry, ov.RetryBackoffMS, candidate == req.Model, lastErr); noSlot || attemptCtx.Err() != nil {
					break
				}
				metrics.ObserveRouterFallback("chat", "retry")
			}
			r.incInflight(nodeID, candidate)
			if retry > firstTry && !r.stillServes(attemptCtx, candidate, nodeID) {
				r.decInflight(nodeID, candidate)
				left = retry
				break
			}
			thisCtx, thisCancel := context.WithCancel(attemptCtx)
			start := func(call engines.ChatRequest) (<-chan engines.StreamEvent, error) {
				// The prefill window (tokenweight.go): this dispatch's uncached
				// prompt tokens are held from here until start returns —
				// at the first event, a failure, a broken start or a cancel
				// alike — so no path keeps them.
				tokens := r.dispatchTokens(attemptCtx, nodeID, call)
				hold := r.holdPrefill(nodeID, tokens)
				defer hold.Release()
				t0 := time.Now()
				s, err := eng.Chat(thisCtx, call)
				if err == nil {
					// The engine answered; nothing has gone to the caller yet.
					// A stream that breaks before its first event is a failed
					// start like any other (engines.ErrBrokeBeforeFirstEvent).
					var ev *engines.StreamEvent
					if ev, err = firstOfCall(thisCtx, s, call); err != nil {
						go drainWithTimeout(s, 30*time.Second)
					} else {
						first = ev
						ttft, ttftTokens = time.Since(t0), tokens
						if engines.HasJSON(call.KVTransfer) {
							ttftTokens = -1 // its prefill ran on another worker
						}
					}
				}
				return s, err
			}
			// A decode worker of a prefill/decode pair gets the prompt's KV
			// from a prefill worker first (pdhandoff.go, T16.9) — once per
			// attempt, after this request's slot on the decode worker is
			// counted above.
			call := attempt
			prefillNode := ""
			if retry == firstTry {
				if kv, p, ok := r.prefillHandoff(thisCtx, candidate, nodeID, attempt); ok {
					call.KVTransfer, prefillNode = kv, p
				}
			}
			handoffAt := time.Now()
			s, err := start(call)
			if err == nil && prefillNode != "" && call.Stream {
				// The pair's handoff time (T28.13): only a streamed call's first
				// event marks the decode engine's first token; a non-streamed
				// one's is the whole answer and is not observed.
				metrics.ObservePDHandoffSeconds(prefillNode, nodeID, time.Since(handoffAt))
			}
			if err != nil && engines.HasJSON(call.KVTransfer) && thisCtx.Err() == nil {
				// The decode step failed with the KV (its engine fails fast on a
				// lost or incompatible transfer, kv_load_failure_policy: fail;
				// the worker turns vLLM's silent empty stream into an error).
				// Nothing reached the caller: the same decode worker serves the
				// request whole, and the pair rests for a minute.
				metrics.ObservePDHandoff("retried")
				r.pdFailing.failed(prefillNode, nodeID, time.Now())
				s, err = start(attempt)
			}
			if err == nil {
				inner = s
				streamCancel = thisCancel
				r.recordAttempt(ctx, nodeID, nil)
				// Pin (user, model)→node now that the call has succeeded, so
				// the next turn reuses this node's KV cache.
				r.rememberSticky(ctx, candidate, nodeID)
				r.rememberPrefix(ctx, candidate, nodeID)
				break // stream opened — stop retrying
			}
			thisCancel()
			r.decInflight(nodeID, candidate)
			// A failure that is the REQUEST's — a capability refusal, the
			// engine's 4xx for this request, a caller that left — is not the
			// worker's health (recordAttempt).
			r.recordAttempt(ctx, nodeID, err)
			lastErr = err
		}
		if inner == nil {
			attemptSpan.SetStatus(codes.Error, "engine.Chat returned synchronously")
			attemptSpan.RecordError(lastErr)
			attemptSpan.End()
			if ctx.Err() != nil {
				// The caller left or ran out of time: nothing is asked of
				// another worker or model on its behalf.
				span.SetStatus(codes.Error, "caller gone before the first event")
				span.End()
				return nil, lastErr
			}
			if i == 0 && primaryErr == nil {
				primaryErr = failedOn(nodeID, lastErr) // the caller's message names the worker this error came from
			}
			// The worker gave the caller nothing — it was unreachable, or its
			// stream broke before the first event: the same model, another worker.
			// So does a worker the model left while this request waited to retry.
			// Not without a slot: another worker of the model needs one too.
			next, again := r.tryNextWorker(ctx, nodeID, lastErr)
			if left > 0 {
				again = skipWorker(ctx, nodeID)
			}
			if again && !noSlot {
				ctx = next
				metrics.ObserveRouterFallback("chat", "next-worker")
				tried = left
				i--
				continue
			}
			if !classified && source == "catalog" {
				classified = true
				chain = r.maybeSwapTypedChain(chain, chains, lastErr, "chat", i, span)
			}
			continue
		}
		attemptSpan.SetStatus(codes.Ok, "stream started")
		attemptSpan.End()

		if i > 0 {
			reason := "primary-error"
			if source == "request" {
				reason = "per-request"
			}
			r.logFallback(req.Model, candidate, "chat", primaryErr)
			metrics.ObserveRouterFallback("chat", reason)
			span.SetAttributes(attribute.Int("opod.fallback.used_at", i))
		}
		span.SetAttributes(attribute.String("opod.model.served", candidate))

		out := make(chan engines.StreamEvent, 16)
		// Capture once for the closure — `candidate` is the loop var.
		servedModel := candidate
		go func() {
			defer streamCancel() // always release engine's ctx
			defer r.decInflight(nodeID, servedModel)
			defer close(out)
			defer span.End() // duration covers full streamed response
			var tokenCount, completionTokens int
			var firstText, lastText time.Time // the answer's first and last text events (slow.go's gap)
			whole := false                    // the stream's end was seen
			forward := func(ev engines.StreamEvent) bool {
				if ev.Delta != "" {
					lastText = time.Now()
					if tokenCount == 0 {
						firstText = lastText
					}
					tokenCount++
				}
				if ev.Done {
					whole = true
				}
				if ev.Usage != nil {
					completionTokens = ev.Usage.CompletionTokens
				}
				select {
				case out <- ev:
					return true
				case <-ctx.Done():
					span.SetStatus(codes.Error, "client disconnected")
					streamCancel()
					go drainWithTimeout(inner, 30*time.Second)
					return false
				}
			}
			if first != nil && !forward(*first) {
				return
			}
			for ev := range inner {
				if !forward(ev) {
					return
				}
			}
			span.SetAttributes(attribute.Int("opod.stream.events", tokenCount))
			if !whole {
				// It broke, or its caller left and the engine stopped sending.
				span.SetStatus(codes.Error, "the stream ended before the answer did")
				return
			}
			span.SetStatus(codes.Ok, "")
			// Latency + throughput sample for this model = full attempt-to-
			// done duration. Feeds reorderByLatency and `sort: throughput`.
			// Engine-reported completion tokens preferred; delta-event count
			// is the fallback proxy when the engine omits usage.
			if completionTokens == 0 {
				completionTokens = tokenCount
			}
			// Only an answer that ended whole is a sample — of the model's
			// latency (reorderByLatency, `sort: throughput`) and of this
			// worker's own against its siblings' (slow.go). A worker that cuts
			// answers short, or whose callers leave, must not look fast
			// (PLAN T10.30, T10.38).
			r.latency.record(servedModel, time.Since(attemptStart), completionTokens)
			var gap time.Duration
			if tokenCount >= 2 {
				gap = lastText.Sub(firstText) / time.Duration(tokenCount-1)
			}
			r.noteServed(servedModel, nodeID, ttft, ttftTokens, gap, time.Now())
		}()
		return out, nil
	}
	span.SetStatus(codes.Error, "all candidates failed")
	if primaryErr != nil {
		span.RecordError(primaryErr)
	}
	span.End()
	return nil, primaryErr
}

// drainWithTimeout consumes a stream channel for at most `d`, then
// returns. Used when the client disconnects mid-stream: we cancel the
// engine context to stop the producer, then drain whatever's already
// buffered. Without the timeout, a hung backend would leak a goroutine
// blocked on a receive that never completes.
func drainWithTimeout[T any](ch <-chan T, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-t.C:
			return
		}
	}
}

// firstEvent waits for a stream's first event, so the router can still act on
// a stream that broke before anything of the answer existed. It returns that
// event; an engines.BrokeBeforeFirstEventError when the first thing the stream
// produced was a transport break (engines.ErrStreamBroken: the engine answered
// 200 and the connection dropped) or the stream closed with no event at all;
// or ctx's error when the caller left first. That request reached no caller and is asked of
// another worker or gang (tryNextWorker), as a head that could not be dialled
// is (design-partner cell, 2026-10-11: a gang head being replaced answered 200
// and cut the stream; the client got a 502 while a sibling gang served).
//
// The wait costs nothing a caller can use: the first token reaches it at the
// same moment. The response headers do go out at that moment instead of when
// the engine answered.
func firstEvent(ctx context.Context, s <-chan engines.StreamEvent) (*engines.StreamEvent, error) {
	select {
	case ev, open := <-s:
		if !open {
			if err := ctx.Err(); err != nil {
				return nil, fmt.Errorf("wait for the first event: %w", err)
			}
			return nil, &engines.BrokeBeforeFirstEventError{Err: engines.StreamBroken("", errStreamClosedEmpty)}
		}
		if ev.Err != nil && errors.Is(ev.Err, engines.ErrStreamBroken) && ctx.Err() == nil {
			return nil, &engines.BrokeBeforeFirstEventError{Err: ev.Err}
		}
		return &ev, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("wait for the first event: %w", ctx.Err())
	}
}

// errStreamClosedEmpty is a stream that closed without a single event — not
// even its end. The engine answered and then gave nothing; to the caller that
// is no answer, so it is a start that broke before its first event and the
// next worker is asked (PLAN T10.26). It used to read as a served start: the
// worker was recorded healthy, the session pinned to it, and the caller got an
// empty 200.
var errStreamClosedEmpty = errors.New("the stream closed with no event")
