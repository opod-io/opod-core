package router

// Per-worker latency outliers (PLAN T28.12, ADR-122 §4; feature
// "worker_slow").
//
// A card that throttles, a link that trained down, a noisy neighbour: the
// worker passes every health check and every request on it is slow (a gray
// failure). The router measures what it serves — never a control-plane probe
// (§11) — and, per model, compares each worker with its siblings:
//
//   - TTFT per 1,000 uncached prompt tokens (the T28.10 estimate, at least
//     slowTokensFloor: below that TTFT is the fixed cost of a step, not
//     prefill), on the normal dispatch path, for a request served whole (a
//     decode half that received its KV from a prefill worker has no prefill
//     of its own to time);
//   - the mean gap between streamed text events of one answer, at least
//     slowGapFloor.
//
// Each is a window of the last slowWindow samples per (model, worker), none
// older than slowSampleMaxAge. A worker whose median of either exceeds
// routing.slowFactor × the median of its siblings' medians — the worker and
// at least one sibling each holding slowWindow fresh samples — is slow, and
// its factor (own median ÷ siblings') is added to its rank score, as that
// many requests in flight. A penalty, never a refusal: a slow worker still
// serves when its siblings are busier by more than its factor, and it is
// never saturated by it. The penalty follows the window: as normal samples
// replace slow ones the median falls, and it is gone once the ratio is under
// slowFactor. A worker that is passed over gathers no samples; when its last
// ones age out it is judged on nothing, loses the penalty and is tried
// again. A model with one worker has no siblings and is never judged.
//
// A gang is a worker here too, under its gang key: its siblings are the
// model's other gangs.

import (
	"sort"
	"time"
)

const (
	// slowWindow is both the window and the samples a judgement needs, so a
	// worker turns slow after slowWindow slow samples and is cleared after
	// slowWindow normal ones.
	slowWindow = 20
	// slowSampleMaxAge drops a sample from every judgement.
	slowSampleMaxAge = 2 * time.Minute
	// slowTokensFloor is the fewest tokens a TTFT is divided by.
	slowTokensFloor = 256
	// slowGapFloor is the least a gap counts as: below it the figure is how
	// the transport batched the chunks, not decode speed, and two workers
	// whose chunks arrive together would compare as noise ÷ noise.
	slowGapFloor = 2 * time.Millisecond
	// slowJudgeEvery is how often a model with more than slowJudgeAlways
	// workers is judged. A judgement reads every worker's window, under the
	// router's lock; after every answer, thousands of workers would spend more
	// on it than on routing.
	slowJudgeEvery  = 100 * time.Millisecond
	slowJudgeAlways = 64
)

// Slow metric names, in /loadz and the worker.slow event.
const (
	SlowMetricTTFT = "ttft_per_1k_tokens"
	SlowMetricGap  = "inter_token_gap"
)

// SlowChange is a worker turning slow (Slow = true) or being cleared, for the
// leader's event stream.
type SlowChange struct {
	Model  string
	Key    string // the router key: a worker's node id, or a gang key
	Factor float64
	Metric string
	Slow   bool
}

// SlowWorker is one worker the router ranks down now.
type SlowWorker struct {
	Model   string
	Key     string
	Factor  float64
	Metric  string
	Samples int
}

type slowKey struct{ model, key string }

type slowSample struct {
	v  float64
	at time.Time
}

// slowRing is the last slowWindow samples of one metric.
type slowRing struct {
	data [slowWindow]slowSample
	n    int // written so far, capped at slowWindow
	head int
	// med is the median of the full window and oldest its oldest sample. No
	// judgement needs either before the window is full, and both hold until the
	// next push.
	med    float64
	oldest time.Time
}

func (r *slowRing) push(v float64, at time.Time) {
	r.data[r.head] = slowSample{v, at}
	r.head = (r.head + 1) % slowWindow
	if r.n = min(r.n+1, slowWindow); r.n < slowWindow {
		return
	}
	var xs [slowWindow]float64
	r.oldest = at
	for i, d := range r.data {
		xs[i] = d.v
		if d.at.Before(r.oldest) {
			r.oldest = d.at
		}
	}
	r.med = medianOf(xs[:])
}

// median of the window; ok = false with fewer than slowWindow samples newer
// than cut.
func (r *slowRing) median(cut time.Time) (float64, bool) {
	if r.n < slowWindow || !r.oldest.After(cut) {
		return 0, false
	}
	return r.med, true
}

func (r *slowRing) fresh(cut time.Time) bool {
	for i := 0; i < r.n; i++ {
		if r.data[i].at.After(cut) {
			return true
		}
	}
	return false
}

func medianOf(xs []float64) float64 {
	sort.Float64s(xs)
	return medianAt(len(xs), func(i int) float64 { return xs[i] })
}

// medianAt is the median of n sorted values.
func medianAt(n int, at func(int) float64) float64 {
	if n%2 == 1 {
		return at(n / 2)
	}
	return (at(n/2-1) + at(n/2)) / 2
}

// siblingsMedian is the median of sorted without one value equal to own; ok =
// false when nothing is left.
func siblingsMedian(sorted []float64, own float64) (float64, bool) {
	if len(sorted) < 2 {
		return 0, false
	}
	skip := sort.SearchFloat64s(sorted, own)
	return medianAt(len(sorted)-1, func(i int) float64 {
		if i >= skip {
			i++
		}
		return sorted[i]
	}), true
}

type slowWindows struct{ ttft, gap slowRing }

type slowVerdict struct {
	factor float64
	metric string
}

// slowTracker is the router's per-worker latency state. Guarded by Router.mu.
type slowTracker struct {
	factor  float64 // routing.slowFactor; 0 = off
	windows map[slowKey]*slowWindows
	slow    map[slowKey]slowVerdict // the workers ranked down now
	judged  map[string]slowJudged   // model → its last judgement
	hook    func(SlowChange)
}

// slowJudged is when a model was judged last, and how many workers it had.
type slowJudged struct {
	at      time.Time
	workers int
}

// SetSlowFactor applies routing.slowFactor. f ≤ 0 turns the judgement off:
// the windows are dropped and every worker that was slow is cleared (its
// worker.slow_cleared is sent), so no alert is left open by a policy change.
func (r *Router) SetSlowFactor(f float64) {
	if f < 0 {
		f = 0
	}
	var cleared []SlowChange
	r.mu.Lock()
	t := &r.slow
	t.factor = f
	if f == 0 {
		for k, v := range t.slow {
			cleared = append(cleared, SlowChange{Model: k.model, Key: k.key, Factor: v.factor, Metric: v.metric})
		}
		t.windows, t.slow, t.judged = nil, nil, nil
	}
	hook := t.hook
	r.mu.Unlock()
	notifySlow(hook, cleared)
}

// SlowFactor reports the applied factor (for /admin/v1 and tests).
func (r *Router) SlowFactor() float64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.slow.factor
}

// SetSlowHook is told every change of a worker's slow state, outside the
// router's lock. nil = nobody is told.
func (r *Router) SetSlowHook(fn func(SlowChange)) {
	r.mu.Lock()
	r.slow.hook = fn
	r.mu.Unlock()
}

// SlowWorkers lists the workers ranked down now, sorted by model then key.
func (r *Router) SlowWorkers() []SlowWorker {
	r.mu.RLock()
	out := make([]SlowWorker, 0, len(r.slow.slow))
	for k, v := range r.slow.slow {
		n := 0
		if w := r.slow.windows[k]; w != nil {
			n = w.ttft.n
			if v.metric == SlowMetricGap {
				n = w.gap.n
			}
		}
		out = append(out, SlowWorker{Model: k.model, Key: k.key, Factor: v.factor, Metric: v.metric, Samples: n})
	}
	r.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Model != out[j].Model {
			return out[i].Model < out[j].Model
		}
		return out[i].Key < out[j].Key
	})
	return out
}

// slowPenaltyLocked is key's slow term of the rank for model. Caller holds
// r.mu.
func (r *Router) slowPenaltyLocked(model, key string) float64 {
	if r.slow.factor <= 0 {
		return 0
	}
	return r.slow.slow[slowKey{model, key}].factor
}

// noteServed records one answer key served for model: its time to first
// event, the uncached prompt tokens that time covered (tokens < 0 = no TTFT
// sample), and the mean gap between its text events (0 = none). It then
// judges the model's workers again. Off with routing.slowFactor 0.
func (r *Router) noteServed(model, key string, ttft time.Duration, tokens int, gap time.Duration, now time.Time) {
	if model == "" || key == "" || r.SlowFactor() <= 0 {
		return
	}
	r.mu.Lock()
	t := &r.slow
	if t.factor <= 0 {
		r.mu.Unlock()
		return
	}
	if t.windows == nil {
		t.windows = make(map[slowKey]*slowWindows)
		t.slow = make(map[slowKey]slowVerdict)
		t.judged = make(map[string]slowJudged)
	}
	k := slowKey{model, key}
	w := t.windows[k]
	if w == nil {
		w = &slowWindows{}
		t.windows[k] = w
	}
	if tokens >= 0 && ttft > 0 {
		w.ttft.push(float64(ttft)/float64(max(tokens, slowTokensFloor))*tokenWeightUnit, now)
	}
	if gap > 0 {
		w.gap.push(float64(max(gap, slowGapFloor)), now)
	}
	var changes []SlowChange
	if last := t.judged[model]; last.workers <= slowJudgeAlways || now.Sub(last.at) >= slowJudgeEvery {
		changes = t.judgeLocked(model, now)
	}
	hook := t.hook
	r.mu.Unlock()
	notifySlow(hook, changes)
}

// judgeLocked recomputes every worker of model and returns what changed.
// Windows with no fresh sample left are dropped.
func (t *slowTracker) judgeLocked(model string, now time.Time) []SlowChange {
	cut := now.Add(-slowSampleMaxAge)
	type meds struct {
		ttft, gap     float64
		hasTTFT, hasG bool
	}
	all := map[string]meds{}
	var ttfts, gaps []float64 // every worker's, sorted: a worker's siblings are all but its own
	for k, w := range t.windows {
		if k.model != model {
			continue
		}
		if !w.ttft.fresh(cut) && !w.gap.fresh(cut) {
			delete(t.windows, k)
			continue
		}
		var m meds
		m.ttft, m.hasTTFT = w.ttft.median(cut)
		m.gap, m.hasG = w.gap.median(cut)
		all[k.key] = m
		if m.hasTTFT {
			ttfts = append(ttfts, m.ttft)
		}
		if m.hasG {
			gaps = append(gaps, m.gap)
		}
	}
	sort.Float64s(ttfts)
	sort.Float64s(gaps)
	t.judged[model] = slowJudged{now, len(all)}
	var changes []SlowChange
	judge := func(m meds) (slowVerdict, bool) {
		best := slowVerdict{}
		if m.hasTTFT {
			if sib, ok := siblingsMedian(ttfts, m.ttft); ok && sib > 0 && m.ttft/sib > best.factor {
				best = slowVerdict{m.ttft / sib, SlowMetricTTFT}
			}
		}
		if m.hasG {
			if sib, ok := siblingsMedian(gaps, m.gap); ok && sib > 0 && m.gap/sib > best.factor {
				best = slowVerdict{m.gap / sib, SlowMetricGap}
			}
		}
		return best, best.factor > t.factor
	}
	for key, m := range all {
		k := slowKey{model, key}
		v, slow := judge(m)
		was, wasSlow := t.slow[k]
		switch {
		case slow:
			t.slow[k] = v
			if !wasSlow {
				changes = append(changes, SlowChange{Model: model, Key: key, Factor: v.factor, Metric: v.metric, Slow: true})
			}
		case wasSlow:
			delete(t.slow, k)
			changes = append(changes, SlowChange{Model: model, Key: key, Factor: was.factor, Metric: was.metric})
		}
	}
	// A slow worker whose window was dropped (nothing fresh) is cleared too.
	for k, was := range t.slow {
		if _, judged := all[k.key]; k.model == model && !judged {
			delete(t.slow, k)
			changes = append(changes, SlowChange{Model: model, Key: k.key, Factor: was.factor, Metric: was.metric})
		}
	}
	sort.Slice(changes, func(i, j int) bool { return changes[i].Key < changes[j].Key })
	return changes
}

// forgetSlowLocked drops the windows and verdicts of every router key gone
// matches, for every model: a removed node (InvalidateNode) or a torn-down
// model's gangs (InvalidateModel). Caller holds r.mu. It returns the verdicts
// it cleared, for the hook.
func (t *slowTracker) forgetSlowLocked(gone func(key string) bool) []SlowChange {
	var cleared []SlowChange
	for k := range t.windows {
		if gone(k.key) {
			delete(t.windows, k)
		}
	}
	for k, v := range t.slow {
		if gone(k.key) {
			delete(t.slow, k)
			cleared = append(cleared, SlowChange{Model: k.model, Key: k.key, Factor: v.factor, Metric: v.metric})
		}
	}
	return cleared
}

func notifySlow(hook func(SlowChange), changes []SlowChange) {
	if hook == nil {
		return
	}
	for _, c := range changes {
		hook(c)
	}
}
