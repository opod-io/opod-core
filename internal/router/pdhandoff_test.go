package router

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/metrics"
	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/pkg/adminapi"
)

// pdWorker is one half of a fake prefill/decode pair: it records every chat
// body it is sent, answers a prefill step with kv_transfer_params, streams a
// decode answer, and serves the sampling-defaults route.
type pdWorker struct {
	srv *httptest.Server

	mu     sync.Mutex
	bodies []map[string]any

	defaults   string // the /v1/sampling-defaults body; "" = 404 (an older worker)
	failWithKV bool   // answer 500 to a chat that carries kv_transfer_params
	kvStream   string // or answer it 200 with this stream
}

const prefillAnswer = `{"do_remote_prefill":true,"do_remote_decode":false,"remote_engine_id":"eng-p","remote_block_ids":[[7,8]],"remote_host":"10.0.0.9","remote_port":5600,"remote_request_id":"r-1","tp_size":1}`

func newPDWorker(t *testing.T, defaults string) *pdWorker {
	t.Helper()
	w := &pdWorker{defaults: defaults}
	w.srv = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/sampling-defaults" {
			w.mu.Lock()
			defaults := w.defaults
			w.mu.Unlock()
			if defaults == "" {
				http.NotFound(rw, r)
				return
			}
			_, _ = io.WriteString(rw, defaults)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.mu.Lock()
		w.bodies = append(w.bodies, body)
		w.mu.Unlock()
		if _, kv := body["kv_transfer_params"]; kv && w.failWithKV {
			http.Error(rw, "engine: KV load failed", http.StatusInternalServerError)
			return
		}
		if _, kv := body["kv_transfer_params"]; kv && w.kvStream != "" {
			rw.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(rw, w.kvStream)
			return
		}
		// The prefill step is the one call read as a JSON body (ChatOnce); a
		// decode answer is read as a stream whatever the caller asked for.
		if !isDecodeStep(body) && body["stream"] != true {
			rw.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(rw, `{"choices":[{"message":{"content":"x"},"finish_reason":"length"}],"kv_transfer_params":`+prefillAnswer+`}`)
			return
		}
		rw.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(rw, delta("decoded")+"data: [DONE]\n\n")
	}))
	t.Cleanup(w.srv.Close)
	return w
}

// isDecodeStep says whether a chat carries a prefill engine's answer.
func isDecodeStep(body map[string]any) bool {
	kv, _ := body["kv_transfer_params"].(map[string]any)
	return kv["do_remote_prefill"] == true
}

func (w *pdWorker) chats() []map[string]any {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]map[string]any(nil), w.bodies...)
}

func pdPair(t *testing.T, prefill, decode *pdWorker) *Router {
	t.Helper()
	r, _ := drainRouter(t,
		store.Node{ID: "wp", State: store.NodeStateReady, HardwareJSON: `{"Role":"prefill","Engine":"vllm"}`},
		store.Node{ID: "wd", State: store.NodeStateReady, HardwareJSON: `{"Role":"decode","Engine":"vllm"}`})
	r.remotes["wp"] = engines.MustNew("vllm", prefill.srv.URL, "")
	r.remotes["wd"] = engines.MustNew("vllm", decode.srv.URL, "")
	r.SetSplitRule(1, 0) // any length: these tests send two letters
	return r
}

func pdChat(t *testing.T, r *Router, extra map[string]json.RawMessage) string {
	t.Helper()
	stream, err := r.Chat(context.Background(), engines.ChatRequest{Model: "m", Stream: true, Extra: extra,
		Messages: []engines.Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	text, evErr := drainAnswer(t, stream)
	if evErr != nil {
		t.Fatal(evErr)
	}
	return text
}

// PLAN T16.9: a request picked onto a decode worker is prefilled on a prefill
// worker first, as one non-streamed call with max_tokens 1 and
// do_remote_decode, and the decode call carries the kv_transfer_params the
// prefill engine answered with — exactly, so its engine pulls those blocks.
func TestADecodeWorkerGetsThePromptsKVFromAPrefillWorker(t *testing.T) {
	p, d := newPDWorker(t, `{"known":true}`), newPDWorker(t, `{"known":true,"repetition_penalty":1}`)
	if got := pdChat(t, pdPair(t, p, d), nil); got != "decoded" {
		t.Fatalf("answer = %q, want the decode worker's", got)
	}
	pre, dec := p.chats(), d.chats()
	if len(pre) != 1 || len(dec) != 1 {
		t.Fatalf("want one prefill step and one decode call, got %d and %d", len(pre), len(dec))
	}
	if pre[0]["stream"] != false || pre[0]["max_tokens"] != float64(1) {
		t.Errorf("the prefill step must be one non-streamed token: %v", pre[0])
	}
	if kv, _ := pre[0]["kv_transfer_params"].(map[string]any); kv["do_remote_decode"] != true {
		t.Errorf("the prefill step must ask for a remote decode: %v", pre[0]["kv_transfer_params"])
	}
	got, _ := json.Marshal(dec[0]["kv_transfer_params"])
	var want any
	_ = json.Unmarshal([]byte(prefillAnswer), &want)
	wantB, _ := json.Marshal(want)
	if string(got) != string(wantB) {
		t.Errorf("the decode call must carry the prefill engine's params exactly:\n got %s\nwant %s", got, wantB)
	}
}

// The penalty rule (T16.9 design §6, vLLM #63693): a repetition penalty in
// force — the request's, else the model's default the decode worker reads —
// sends the request whole to its decode worker; so does a default nobody can
// read. The request's own 1.0 over a 1.1 default splits.
func TestAPenaltyInForceServesTheRequestWhole(t *testing.T) {
	for _, c := range []struct {
		name, defaults string
		extra          map[string]json.RawMessage
		split          bool
	}{
		{"the model's default penalty", `{"known":true,"repetition_penalty":1.1}`, nil, false},
		{"a default nobody can read", `{"known":false}`, nil, false},
		{"an older worker with no route", "", nil, false},
		{"the request's own penalty", `{"known":true,"repetition_penalty":1}`, map[string]json.RawMessage{"repetition_penalty": json.RawMessage("1.2")}, false},
		{"the request's own 1.0 over a 1.1 default", `{"known":true,"repetition_penalty":1.1}`, map[string]json.RawMessage{"repetition_penalty": json.RawMessage("1.0")}, true},
	} {
		p, d := newPDWorker(t, `{"known":true}`), newPDWorker(t, c.defaults)
		if got := pdChat(t, pdPair(t, p, d), c.extra); got != "decoded" {
			t.Fatalf("%s: answer = %q", c.name, got)
		}
		dec := d.chats()
		_, carried := dec[0]["kv_transfer_params"]
		if split := len(p.chats()) == 1 && carried; split != c.split {
			t.Errorf("%s: split = %v, want %v (prefill steps %d)", c.name, split, c.split, len(p.chats()))
		}
	}
}

// A decode step that fails with the KV (its engine fails fast on a lost
// transfer) is served whole on the same decode worker, before anything has
// reached the caller.
func TestADecodeStepThatFailsWithTheKVIsServedWhole(t *testing.T) {
	p, d := newPDWorker(t, `{"known":true}`), newPDWorker(t, `{"known":true,"repetition_penalty":1}`)
	d.failWithKV = true
	if got := pdChat(t, pdPair(t, p, d), nil); got != "decoded" {
		t.Fatalf("answer = %q, want the decode worker's whole answer", got)
	}
	dec := d.chats()
	if len(dec) != 2 {
		t.Fatalf("want the decode call with the KV, then the whole request: %d calls", len(dec))
	}
	if _, kv := dec[1]["kv_transfer_params"]; kv {
		t.Error("the retry must be the whole request, with no KV reference")
	}
	// The pair rests: the next request is not prefilled onto it at all, so a
	// pair whose engines disagree does not pay a wasted prefill per request.
	r := pdPair(t, p, d)
	r.pdFailing.failed("wp", "wd", time.Now())
	before := len(p.chats())
	if got := pdChat(t, r, nil); got != "decoded" {
		t.Fatalf("answer = %q", got)
	}
	if len(p.chats()) != before {
		t.Fatal("a failing pair must not be prefilled onto during its back-off")
	}
}

// "Cannot say" is not remembered for long: the snapshot a worker reads its
// defaults from arrives with a rollout's prefetch, without restarting it.
func TestAnUnknownDefaultIsAskedAgainSoon(t *testing.T) {
	p, d := newPDWorker(t, `{"known":true}`), newPDWorker(t, `{"known":false}`)
	r := pdPair(t, p, d)
	pdChat(t, r, nil)
	if len(p.chats()) != 0 {
		t.Fatal("an unknown default must not split")
	}
	d.mu.Lock()
	d.defaults = `{"known":true,"repetition_penalty":1}`
	d.mu.Unlock()
	pdChat(t, r, nil) // still inside the short window: the cached unknown holds
	if len(p.chats()) != 0 {
		t.Fatal("the unknown answer is kept for its short window")
	}
	r.sampling.mu.Lock()
	for k, e := range r.sampling.m {
		e.at = e.at.Add(-samplingUnknownTTL - time.Second)
		r.sampling.m[k] = e
	}
	r.sampling.mu.Unlock()
	pdChat(t, r, nil)
	if len(p.chats()) != 1 {
		t.Fatalf("once the window passes, the now-known default must split: %d prefill steps", len(p.chats()))
	}
}

// handoffObserved is how many handoffs opod_pd_handoff_seconds holds for one
// pair, and whether the pair has a series at all.
func handoffObserved(t *testing.T, prefill, decode string) (uint64, bool) {
	t.Helper()
	fams, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fams {
		if f.GetName() != "opod_pd_handoff_seconds" {
			continue
		}
		for _, m := range f.GetMetric() {
			l := map[string]string{}
			for _, p := range m.GetLabel() {
				l[p.GetName()] = p.GetValue()
			}
			if l["prefill"] == prefill && l["decode"] == decode {
				return m.GetHistogram().GetSampleCount(), true
			}
		}
	}
	return 0, false
}

// PLAN T28.13: a streamed split is timed on its pair, labelled by the two
// workers' node ids. A request that did not split, or whose decode step failed
// with the KV and was served whole, is not timed — its figure would not be a
// handoff's, so it is absent rather than a made-up one. Forgetting a worker
// drops its pairs, so the series stay bounded by the endpoint's workers.
func TestASplitIsTimedOnItsPair(t *testing.T) {
	metrics.ForgetNode("wp")
	metrics.ForgetNode("wd")
	t.Cleanup(func() { metrics.ForgetNode("wp"); metrics.ForgetNode("wd") })

	// Not split (a penalty in force): no series.
	p, d := newPDWorker(t, `{"known":true}`), newPDWorker(t, `{"known":true,"repetition_penalty":1.1}`)
	pdChat(t, pdPair(t, p, d), nil)
	if _, ok := handoffObserved(t, "wp", "wd"); ok {
		t.Fatal("a request served whole is not a handoff")
	}

	// Split and served: one observation.
	p, d = newPDWorker(t, `{"known":true}`), newPDWorker(t, `{"known":true,"repetition_penalty":1}`)
	pdChat(t, pdPair(t, p, d), nil)
	if n, ok := handoffObserved(t, "wp", "wd"); !ok || n != 1 {
		t.Fatalf("observed %d (series %v), want 1 handoff on wp→wd", n, ok)
	}

	// The decode step failed with the KV: served whole, not timed.
	p, d = newPDWorker(t, `{"known":true}`), newPDWorker(t, `{"known":true,"repetition_penalty":1}`)
	d.failWithKV = true
	pdChat(t, pdPair(t, p, d), nil)
	if n, _ := handoffObserved(t, "wp", "wd"); n != 1 {
		t.Fatalf("observed %d, want still 1: a retried request is not a handoff", n)
	}

	// A non-streamed request splits too, but its decode call's first event is
	// its whole answer: not a handoff time, so not timed.
	p, d = newPDWorker(t, `{"known":true}`), newPDWorker(t, `{"known":true,"repetition_penalty":1}`)
	stream, err := pdPair(t, p, d).Chat(context.Background(), engines.ChatRequest{Model: "m",
		Messages: []engines.Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	if text, evErr := drainAnswer(t, stream); evErr != nil || text != "decoded" {
		t.Fatalf("answer %q, %v", text, evErr)
	}
	if _, kv := d.chats()[0]["kv_transfer_params"]; !kv {
		t.Fatal("the non-streamed request must still split, or this case proves nothing")
	}
	if n, _ := handoffObserved(t, "wp", "wd"); n != 1 {
		t.Fatalf("observed %d, want still 1: a non-streamed decode is not timed", n)
	}

	metrics.ForgetNode("wd")
	if _, ok := handoffObserved(t, "wp", "wd"); ok {
		t.Fatal("a forgotten decode worker keeps no handoff series")
	}
}

// PLAN T16.14: a prompt is split only when its decode worker would have to
// compute enough of it and a prefill worker has room; otherwise the decode
// worker serves it whole, and the outcome says why.
func TestOnlyAPromptWorthAPrefillWorkerIsSplit(t *testing.T) {
	const blockSize = 16
	long := strings.Repeat("word ", 2048*bytesPerToken/5+100) // just over the default 2,048 tokens
	blocks := make([]string, len(long)/bytesPerToken/blockSize)
	for i := range blocks {
		blocks[i] = strconv.Itoa(i)
	}
	for _, c := range []struct {
		name                   string
		prompt                 string
		minTokens, maxPrefills int
		held                   int // leading blocks the decode worker already has
		busy                   int // prompts in progress on the prefill worker
		want                   string
	}{
		{name: "short under the default", prompt: "hi", want: "short"},
		{name: "long over the default", prompt: long, want: "split"},
		{name: "long, mostly held by the decode worker", prompt: long, held: len(blocks) / 2, want: "cached"},
		{name: "long, a few blocks held", prompt: long, minTokens: 1024, held: 8, want: "split"},
		{name: "the operator's own length", prompt: long, minTokens: 8192, want: "short"},
		{name: "any length", prompt: "hi", minTokens: 1, want: "split"},
		{name: "prefill at the default limit", prompt: long, busy: adminapi.DefaultSplitMaxPrefills, want: "prefill-busy"},
		{name: "prefill one under it", prompt: long, busy: adminapi.DefaultSplitMaxPrefills - 1, want: "split"},
		{name: "the operator's own limit", prompt: long, maxPrefills: 1, busy: 1, want: "prefill-busy"},
	} {
		t.Run(c.name, func(t *testing.T) {
			p, d := newPDWorker(t, `{"known":true}`), newPDWorker(t, `{"known":true,"repetition_penalty":1}`)
			r := pdPair(t, p, d)
			r.SetSplitRule(c.minTokens, c.maxPrefills)
			if c.held > 0 {
				r.SetTokenWeight(0, func(string) int { return blockSize })
				r.SetPrefixBlocks(1, func(context.Context, engines.ChatRequest) []string { return blocks },
					func(node string, _ []string) int {
						if node == "wd" {
							return c.held
						}
						return 0
					})
			}
			for range c.busy {
				r.incInflight("wp", "m")
			}
			before := handoffs(t, c.want)
			stream, err := r.Chat(context.Background(), engines.ChatRequest{Model: "m", Stream: true,
				Messages: []engines.Message{{Role: "user", Content: c.prompt}}})
			if err != nil {
				t.Fatal(err)
			}
			if text, evErr := drainAnswer(t, stream); evErr != nil || text != "decoded" {
				t.Fatalf("answer = %q, %v", text, evErr)
			}
			if got := handoffs(t, c.want) - before; got != 1 {
				t.Errorf("outcome %q counted %v times, want 1", c.want, got)
			}
			if split := len(p.chats()) == 1; split != (c.want == "split") {
				t.Errorf("prefill steps = %d, want outcome %q", len(p.chats()), c.want)
			}
		})
	}
}

// handoffs reads opod_pd_handoff_total for one outcome.
func handoffs(t *testing.T, outcome string) float64 {
	t.Helper()
	fams, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fams {
		if f.GetName() != "opod_pd_handoff_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			if m.GetLabel()[0].GetValue() == outcome {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// A decode worker that fails the KV of two prefill workers rests from every
// split for the back-off: a third prefill worker would cost one more prefill.
func TestADecodeWorkerThatFailsTwoPrefillWorkersRests(t *testing.T) {
	var f failingPairs
	now := time.Now()
	f.failed("p1", "d1", now)
	if f.failing("p3", "d1", now) {
		t.Fatal("one failed pair must not stop the others")
	}
	f.failed("p1", "d1", now) // the same pair again is still one prefill worker
	if f.failing("p3", "d1", now) {
		t.Fatal("one prefill worker failing twice says nothing about another")
	}
	f.failed("p2", "d1", now)
	if !f.failing("p3", "d1", now) {
		t.Fatal("a decode worker that failed two prefill workers' KV must rest")
	}
	if f.failing("p3", "d2", now) {
		t.Fatal("another decode worker is not affected")
	}
	if f.failing("p3", "d1", now.Add(pairBackoff)) {
		t.Fatal("the rest ends with the back-off")
	}
}

// vLLM 0.33 reports a KV load it could not complete INSIDE a 200 stream: the
// message is opened, then an error event. On the design-partner cell
// (2026-12-27, a pair whose cards could not reach each other) every split
// reached the caller as a 200 with no text and was counted a success.
func TestADecodeStepThatFailsInsideItsStreamIsServedWhole(t *testing.T) {
	const opened = `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}` + "\n\n"
	const failed = `data: {"error":{"message":"Internal server error","type":"InternalServerError","code":500}}` + "\n\ndata: [DONE]\n\n"
	for name, stream := range map[string]string{
		"the error alone":                   failed,
		"the message opened, then an error": opened + failed,
	} {
		t.Run(name, func(t *testing.T) {
			p, d := newPDWorker(t, `{"known":true}`), newPDWorker(t, `{"known":true,"repetition_penalty":1}`)
			d.kvStream = stream
			retried := handoffs(t, "retried")
			r := pdPair(t, p, d)
			if got := pdChat(t, r, nil); got != "decoded" {
				t.Fatalf("answer = %q, want the decode worker's whole answer", got)
			}
			if n := handoffs(t, "retried") - retried; n != 1 {
				t.Errorf("retried counted %v times, want 1", n)
			}
			if !r.pdFailing.failing("wp", "wd", time.Now()) {
				t.Error("the pair must rest after a failed transfer")
			}
		})
	}
	// An error after the first token is the answer's own: never served twice.
	p, d := newPDWorker(t, `{"known":true}`), newPDWorker(t, `{"known":true,"repetition_penalty":1}`)
	d.kvStream = delta("half") + failed
	stream, err := pdPair(t, p, d).Chat(context.Background(), engines.ChatRequest{Model: "m", Stream: true, Messages: []engines.Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	if text, evErr := drainAnswer(t, stream); text != "half" || evErr == nil || len(d.chats()) != 1 {
		t.Errorf("text %q, err %v, %d calls: want the half answer, its error and no second call", text, evErr, len(d.chats()))
	}
}
