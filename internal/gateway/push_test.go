package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// Recording usage must never fail a request that already succeeded, and a
// leader that will not take a batch must not stop the door serving. So a failed
// push LEAVES the rows queued and the retry is safe: the leader deduplicates by
// the id the door minted, which is minted once per request and not per attempt.
func TestAFailedPushKeepsTheRowsAndRetriesSafely(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var seen []string
	var down bool
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if down {
			http.Error(w, "nope", http.StatusServiceUnavailable)
			return
		}
		var req struct {
			Gateway string `json:"gateway"`
			Rows    []Row  `json:"rows"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Gateway != "gw-1" {
			t.Errorf("the door names itself so the leader can count its doors: %q", req.Gateway)
		}
		for _, row := range req.Rows {
			seen = append(seen, row.ID)
		}
		fmt.Fprint(w, `{"accepted":`+fmt.Sprint(len(req.Rows))+`,"duplicate":0}`)
	}))
	defer leader.Close()

	p := NewPusher(leader.URL, "tok", "gw-1")
	mu.Lock()
	down = true
	mu.Unlock()
	for i := range 3 {
		p.Add(Row{ID: fmt.Sprintf("r%d", i), TS: time.Now(), APIKeyID: "k1", PromptTokens: 1, Outcome: "ok"})
	}
	if err := p.Flush(ctx, 100); err == nil {
		t.Error("a refused push must report the failure")
	}
	if q, sent, _, lastErr := p.Stats(); q != 3 || sent != 0 || lastErr == "" {
		t.Fatalf("a refused push keeps its rows and says why: queued=%d sent=%d err=%q", q, sent, lastErr)
	}

	mu.Lock()
	down = false
	mu.Unlock()
	if err := p.Flush(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if q, sent, dropped, _ := p.Stats(); q != 0 || sent != 3 || dropped != 0 {
		t.Fatalf("once taken, the rows leave the queue: queued=%d sent=%d dropped=%d", q, sent, dropped)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 3 || seen[0] != "r0" {
		t.Errorf("the ids the door minted are what the leader deduplicates on: %v", seen)
	}
}

// A batch is only partly drained, and rows added while a push was in flight
// must not be dropped with the ones that were sent.
func TestFlushRemovesOnlyWhatItSent(t *testing.T) {
	ctx := context.Background()
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"accepted":2,"duplicate":0}`)
	}))
	defer leader.Close()
	p := NewPusher(leader.URL, "tok", "gw-1")
	for i := range 5 {
		p.Add(Row{ID: fmt.Sprintf("r%d", i), APIKeyID: "k1", Outcome: "ok"})
	}
	if err := p.Flush(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if q, sent, _, _ := p.Stats(); q != 3 || sent != 2 {
		t.Fatalf("two sent, three left: queued=%d sent=%d", q, sent)
	}
}

// A long outage must not grow without limit, and what it loses must be the
// OLDEST rows — the newest are the ones a daily quota still needs to be right
// about — and the loss must be counted, not silent.
func TestTheQueueIsBoundedAndDropsTheOldestCounted(t *testing.T) {
	p := NewPusher("http://127.0.0.1:1", "tok", "gw-1")
	for i := range QueueLimit + 10 {
		p.Add(Row{ID: fmt.Sprintf("r%d", i), APIKeyID: "k1", Outcome: "ok"})
	}
	q, _, dropped, _ := p.Stats()
	if q != QueueLimit {
		t.Errorf("queued = %d, want the bound %d", q, QueueLimit)
	}
	if dropped != 10 {
		t.Errorf("dropped = %d, want 10 counted", dropped)
	}
	p.mu.Lock()
	first := p.queue[0].ID
	p.mu.Unlock()
	if first != "r10" {
		t.Errorf("the oldest go first: the queue now starts at %s, want r10", first)
	}
}

// usageLeader counts the rows it takes and can hold an answer back.
type usageLeader struct {
	mu      sync.Mutex
	ids     map[string]int
	batches []int64
	hold    chan struct{} // non-nil: answer only once it is closed
	arrived chan struct{}
	status  int
}

func (l *usageLeader) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Batch int64 `json:"batch"`
		Rows  []Row `json:"rows"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	l.mu.Lock()
	hold, status := l.hold, l.status
	l.batches = append(l.batches, req.Batch)
	if status == 0 {
		for _, row := range req.Rows {
			l.ids[row.ID]++
		}
	}
	l.mu.Unlock()
	if hold != nil {
		l.arrived <- struct{}{}
		<-hold
	}
	if status != 0 {
		http.Error(w, "refused", status)
		return
	}
	fmt.Fprint(w, `{}`)
}

func (l *usageLeader) taken() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.ids)
}

// T32.68: the interval is the longest a row waits, not the door's rate. One
// batch per tick capped a door at 100 rows a second and dropped the rest.
func TestABacklogIsSentInOneRoundNotOneBatchPerTick(t *testing.T) {
	l := &usageLeader{ids: map[string]int{}}
	ts := httptest.NewServer(l)
	defer ts.Close()
	p := NewPusher(ts.URL, "tok", "gw-1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx, time.Hour, 100) // no tick comes: only a full batch can wake it
	const rows = 60_000           // three times what the queue holds
	for i := range rows {
		p.Add(Row{ID: fmt.Sprintf("r%d", i), Outcome: "ok"})
		if i%100 == 99 {
			time.Sleep(10 * time.Millisecond) // at most 10,000 rows/s
		}
	}
	deadline := time.Now().Add(20 * time.Second)
	for l.taken() < rows && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if _, _, dropped, _ := p.Stats(); l.taken() != rows || dropped != 0 {
		t.Fatalf("arrived %d of %d, dropped %d", l.taken(), rows, dropped)
	}
}

// T32.68: a queue that overruns while a push is in flight loses its oldest
// UNSENT rows and no more. The push used to cut the queue by position, so after
// an overrun it removed up to a batch of rows that were never sent.
func TestAFullQueueLosesOnlyItsOldestUnsentRows(t *testing.T) {
	l := &usageLeader{ids: map[string]int{}, hold: make(chan struct{}), arrived: make(chan struct{}, 1)}
	ts := httptest.NewServer(l)
	defer ts.Close()
	p := NewPusher(ts.URL, "tok", "gw-1")
	total := 0
	add := func(n int) {
		for range n {
			p.Add(Row{ID: fmt.Sprintf("r%d", total), Outcome: "ok"})
			total++
		}
	}
	add(QueueLimit)
	done := make(chan error, 1)
	go func() { done <- p.Flush(context.Background(), 500) }()
	<-l.arrived
	add(2000) // overruns the queue while the push waits for its answer
	l.mu.Lock()
	close(l.hold)
	l.hold = nil
	l.mu.Unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for {
		q, _, _, _ := p.Stats()
		if q == 0 {
			break
		}
		if err := p.Flush(context.Background(), 500); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, dropped, _ := p.Stats(); dropped != 1500 || l.taken() != total-1500 {
		t.Fatalf("%d rows recorded, 500 in flight, room for %d: %d arrived and %d dropped, want 1500 dropped", total, QueueLimit, l.taken(), dropped)
	}
	for i := 2000; i < total; i++ {
		if id := fmt.Sprintf("r%d", i); l.ids[id] != 1 {
			t.Fatalf("%s arrived %d times: only r500–r1999 had to go", id, l.ids[id])
		}
	}
}

// T32.69: a retry is the SAME batch under the same number — that is what lets
// the leader recognise it however much came in between.
func TestARetryRepeatsTheBatchAndItsNumber(t *testing.T) {
	l := &usageLeader{ids: map[string]int{}, status: http.StatusServiceUnavailable}
	ts := httptest.NewServer(l)
	defer ts.Close()
	p := NewPusher(ts.URL, "tok", "gw-1")
	p.Add(Row{ID: "r0", Outcome: "ok"})
	_ = p.Flush(context.Background(), 500)
	p.Add(Row{ID: "r1", Outcome: "ok"}) // must not join the batch being retried
	l.mu.Lock()
	l.status = 0
	l.mu.Unlock()
	for range 2 {
		if err := p.Flush(context.Background(), 500); err != nil {
			t.Fatal(err)
		}
	}
	if b := l.batches; len(b) != 3 || b[0] == 0 || b[0] != b[1] || b[2] <= b[1] {
		t.Fatalf("batch numbers %v: want the retry to repeat the first and the next to be higher", b)
	}
	// The same door id after a restart (a pod keeps its name): its numbers go on
	// above the old ones, or the leader would drop its first batches as repeats.
	again := NewPusher(ts.URL, "tok", "gw-1")
	again.Add(Row{ID: "r2", Outcome: "ok"})
	if err := again.Flush(context.Background(), 500); err != nil {
		t.Fatal(err)
	}
	if b := l.batches; b[3] <= b[2] {
		t.Fatalf("a restarted door's number %d must be above %d", b[3], b[2])
	}
}

// A batch the leader can never read (400, 413) would block every row behind it
// for ever: it is dropped, and counted.
func TestABatchTheLeaderCannotReadIsDroppedAndCounted(t *testing.T) {
	l := &usageLeader{ids: map[string]int{}, status: http.StatusBadRequest}
	ts := httptest.NewServer(l)
	defer ts.Close()
	p := NewPusher(ts.URL, "tok", "gw-1")
	p.Add(Row{ID: "r0", Outcome: "ok"})
	if err := p.Flush(context.Background(), 500); err == nil {
		t.Fatal("a refused push reports the failure")
	}
	if q, _, dropped, lastErr := p.Stats(); q != 0 || dropped != 1 || lastErr == "" {
		t.Fatalf("queued %d dropped %d err %q, want 0, 1 and the reason", q, dropped, lastErr)
	}
}
