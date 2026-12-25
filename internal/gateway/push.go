package gateway

// The usage half (ADR-063): a door records a request locally and pushes it to
// the leader, which is the single writer the store was built for.
//
// The contract is at-least-once. Rows go in numbered batches, and a push that
// got no answer is repeated as the same batch under the same number, so the
// leader knows a repeat by one number per door, however late it comes. Each row
// also carries an id the DOOR mints, because only the door knows that two
// pushes are the same request. Fail-static: a leader that
// will not take a batch does not stop the door serving — the batch stays
// queued, bounded, and the oldest rows are the ones dropped if a long outage
// overruns the queue, because the newest are the ones a quota still needs.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/opod-io/opod-core/internal/usage"
)

// QueueLimit bounds what one door holds while the leader is away. At ~200
// bytes a row this is a few megabytes, and a door that has been cut off for
// long enough to fill it has a bigger problem than its usage rows.
const QueueLimit = 20_000

// Row is one usage fact with the id the door minted for it.
type Row struct {
	ID               string    `json:"id"`
	TS               time.Time `json:"ts"`
	APIKeyID         string    `json:"api_key_id"`
	UserID           string    `json:"user_id,omitempty"`
	Model            string    `json:"model"`
	Protocol         string    `json:"protocol,omitempty"`
	PromptTokens     int       `json:"prompt_tokens"`
	CompletionTokens int       `json:"completion_tokens"`
	LatencyMS        int       `json:"latency_ms"`
	TTFTMS           int       `json:"ttft_ms,omitempty"`
	Outcome          string    `json:"outcome"`
	NodeID           string    `json:"node_id,omitempty"`
	CachedTokens     int       `json:"cached_tokens,omitempty"` // T32.47
	Class            string    `json:"class,omitempty"`
	Operation        string    `json:"operation,omitempty"`
}

// RowFrom builds a push row from a usage record. id must be unique for this
// request across retries — mint it once, when the request is recorded, never
// per attempt.
func RowFrom(id string, u usage.Record) Row {
	return Row{ID: id, TS: u.TS, APIKeyID: u.APIKeyID, UserID: u.UserID, Model: u.Model, Protocol: u.Protocol,
		PromptTokens: u.PromptTokens, CompletionTokens: u.CompletionTokens,
		LatencyMS: u.LatencyMS, TTFTMS: u.TTFTMS, Outcome: u.Outcome, NodeID: u.NodeID,
		CachedTokens: u.CachedTokens, Class: u.Class, Operation: u.Operation}
}

// Pusher queues rows and sends them to the leader in batches.
type Pusher struct {
	leaderURL string
	token     string
	gateway   string
	http      *http.Client

	full chan struct{} // a whole batch is waiting: do not wait for the tick

	flushing sync.Mutex // one push at a time: batches arrive in number order

	mu      sync.Mutex
	queue   []Row
	pending []Row // the batch being pushed, out of the queue until it is taken
	batch   int64 // pending's number
	wakeAt  int   // the batch size Run was given
	dropped int64
	lastErr string
	sent    int64
	load    func() (inFlight, rpm1m int64)
}

func NewPusher(leaderURL, token, gatewayID string) *Pusher {
	// Numbers start at the clock, so a door that restarts under the same id (a
	// pod keeps its name when its container restarts) goes on above its old ones
	// instead of having its first batches taken for repeats.
	return &Pusher{leaderURL: leaderURL, token: token, gateway: gatewayID, batch: time.Now().UnixNano(),
		full: make(chan struct{}, 1), http: &http.Client{Timeout: 15 * time.Second}}
}

// SetLoad gives the pusher this door's own live load. Every push carries it, so
// the LEADER can publish the endpoint's total across doors — the number a
// scaler for the doors needs and that no single door has. nil = report nothing,
// and the leader then counts the door as live without a load sample.
func (p *Pusher) SetLoad(f func() (inFlight, rpm1m int64)) {
	p.mu.Lock()
	p.load = f
	p.mu.Unlock()
}

// Add queues a row. It never blocks and never fails: recording usage must not
// be able to fail a request that already succeeded.
func (p *Pusher) Add(r Row) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.queue = append(p.queue, r)
	if len(p.queue) > QueueLimit {
		// Drop the OLDEST: the newest rows are the ones a daily quota still
		// needs to be right about, and the loss is counted rather than silent.
		over := len(p.queue) - QueueLimit
		p.queue = p.queue[over:]
		p.dropped += int64(over)
	}
	if p.wakeAt > 0 && len(p.queue) >= p.wakeAt {
		select {
		case p.full <- struct{}{}:
		default:
		}
	}
}

// Stats is what the door reports about its own backlog — the only symptom a
// queue that is not draining otherwise has.
func (p *Pusher) Stats() (queued int, sent, dropped int64, lastErr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.queue) + len(p.pending), p.sent, p.dropped, p.lastErr
}

// Flush sends one batch of up to batch rows: the one still waiting for an
// answer if there is one, unchanged, else the oldest rows of the queue. Rows
// leave only once the leader has taken them, and the leader knows a batch it
// already has, so a retry after an unseen response is safe.
// A push with NO rows is a heartbeat, not a no-op: a door serving nothing must
// still count as a door. Without it an idle door drops out of the leader's live
// set after 45 s and every other door widens its share of a key's rate — the
// wrong answer in the customer's direction, on the quietest endpoints.
func (p *Pusher) Flush(ctx context.Context, batch int) error {
	p.flushing.Lock()
	defer p.flushing.Unlock()
	p.mu.Lock()
	if n := min(batch, len(p.queue)); len(p.pending) == 0 && n > 0 {
		p.pending = append([]Row(nil), p.queue[:n]...)
		p.queue = p.queue[n:]
		p.batch++
	}
	send, number := p.pending, p.batch
	if len(send) == 0 {
		number = 0 // a heartbeat is no batch
		send = []Row{}
	}
	var inFlight, rpm int64
	if p.load != nil {
		f := p.load
		p.mu.Unlock()
		inFlight, rpm = f()
		p.mu.Lock()
	}
	p.mu.Unlock()

	body, err := json.Marshal(struct {
		Gateway  string `json:"gateway"`
		Batch    int64  `json:"batch,omitempty"`
		Rows     []Row  `json:"rows"`
		InFlight int64  `json:"in_flight"`
		RPM1m    int64  `json:"rpm_1m"`
	}{Gateway: p.gateway, Batch: number, Rows: send, InFlight: inFlight, RPM1m: rpm})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.leaderURL+"/admin/v1/usage/push", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+p.token)
	resp, err := p.http.Do(req)
	if err != nil {
		p.note(err.Error())
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		e := fmt.Sprintf("leader answered %s", resp.Status)
		p.note(e)
		if resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusRequestEntityTooLarge {
			// The leader cannot read this batch and never will: kept, it would
			// hold back every row behind it.
			p.mu.Lock()
			p.dropped += int64(len(p.pending))
			p.pending = nil
			p.mu.Unlock()
		}
		return fmt.Errorf("%s", e)
	}
	p.mu.Lock()
	p.pending = nil
	p.sent += int64(len(send))
	p.lastErr = ""
	p.mu.Unlock()
	return nil
}

func (p *Pusher) note(err string) {
	p.mu.Lock()
	p.lastErr = err
	p.mu.Unlock()
}

// Run sends what is queued at every interval, and at once when a whole batch is
// waiting: the interval bounds a row's wait, never the door's rate. It makes a
// last attempt when ctx is done, so a clean shutdown strands nothing.
func (p *Pusher) Run(ctx context.Context, every time.Duration, batch int) {
	p.mu.Lock()
	p.wakeAt = batch
	p.mu.Unlock()
	t := time.NewTicker(every)
	defer t.Stop()
	full := p.full
	for {
		select {
		case <-ctx.Done():
			last, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if p.Flush(last, batch) == nil {
				_ = p.drain(last, batch, 1)
			}
			return
		case <-t.C:
			full = p.full
			err := p.Flush(ctx, batch) // with no rows too: it is the door's heartbeat
			if err == nil {
				err = p.drain(ctx, batch, batch)
			}
			if err != nil {
				full = nil // a leader that refuses is asked again at the tick, not at every full batch
			}
		case <-full:
			if p.drain(ctx, batch, batch) != nil {
				full = nil
			}
		}
	}
}

// drain pushes while at least floor rows wait. The first failure ends it.
func (p *Pusher) drain(ctx context.Context, batch, floor int) error {
	for {
		if q, _, _, _ := p.Stats(); q < floor {
			return nil
		}
		if err := p.Flush(ctx, batch); err != nil {
			return err
		}
	}
}
