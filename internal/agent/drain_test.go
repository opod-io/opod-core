package agent

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestParseDrain(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want time.Duration
		bad  bool
	}{
		{"", DefaultDrain, false},
		{"  ", DefaultDrain, false},
		{"0", 0, false},
		{"120", 120 * time.Second, false},
		{"3600", time.Hour, false},
		{"3601", DefaultDrain, true},
		{"-1", DefaultDrain, true},
		{"2m", DefaultDrain, true},
		{"1.5", DefaultDrain, true},
	} {
		got, err := ParseDrain(tc.in)
		if (err != nil) != tc.bad || got != tc.want {
			t.Errorf("ParseDrain(%q) = %v, %v; want %v, error %v", tc.in, got, err, tc.want, tc.bad)
		}
	}
}

// A /proc/net/tcp table as Linux prints it (addresses in host-order hex).
// Ports: 0x1F91 = 8081 (the worker's own API), 0xC350 = 50052 (an rpc-server),
// 0x1F99 = 8089 (the engine on localhost).
const procTCP = `  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 00000000:1F91 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 1 1 0 100 0 0 10 0
   1: 00000000:C350 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 2 1 0 100 0 0 10 0
   2: 0100007F:1F99 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 3 1 0 100 0 0 10 0
   3: 0A0200C0:1F91 0B0200C0:D431 01 00000000:00000000 00:00000000 00000000     0        0 4 1 0 100 0 0 10 0
   4: 0100007F:1F99 0100007F:B5A2 01 00000000:00000000 00:00000000 00000000     0        0 5 1 0 100 0 0 10 0
   5: 0A0200C0:B5A3 0C0200C0:1F90 01 00000000:00000000 00:00000000 00000000     0        0 6 1 0 100 0 0 10 0
`

// anyPeer is the wait of a part whose leader did not name the head.
var anyPeer = []gangWait{{}}

func TestPeersHoldingCountsOnlyARemotePeerOnAListenedPort(t *testing.T) {
	// Row 3: the leader's pooled connection to the worker API — skipped by port.
	// Row 4: the worker talking to its own engine — loopback.
	// Row 5: this worker's own outbound connection (an ephemeral local port).
	if n := gangHolding([]byte(procTCP), 8081, anyPeer); n != 0 {
		t.Fatalf("no peer holds this worker: got %d", n)
	}
	// The head holding the rpc-server: a remote peer on a listened port.
	held := procTCP + "   6: 0A0200C0:C350 0D0200C0:9C41 01 00000000:00000000 00:00000000 00000000     0        0 7 1 0 100 0 0 10 0\n"
	if n := gangHolding([]byte(held), 8081, anyPeer); n != 1 {
		t.Fatalf("the head's connection to the rpc-server is a peer: got %d", n)
	}
	// Without the skip the leader's pooled API connection would count too.
	if n := gangHolding([]byte(held), 0, anyPeer); n != 2 {
		t.Fatalf("got %d, want 2", n)
	}
}

// A gang's head dials its own rpc-server by the pod's address (192.0.2.10
// here, 0A0200C0), not loopback: that is the pod talking to itself.
func TestPeersHoldingLeavesOutThePodTalkingToItself(t *testing.T) {
	self := procTCP + "   6: 0A0200C0:C350 0A0200C0:AABC 01 00000000:00000000 00:00000000 00000000     0        0 7 1 0 100 0 0 10 0\n" +
		"   7: 0A0200C0:AABC 0A0200C0:C350 01 00000000:00000000 00:00000000 00000000     0        0 8 1 0 100 0 0 10 0\n"
	if n := gangHolding([]byte(self), 8081, anyPeer); n != 0 {
		t.Fatalf("the head's engine on its own rpc-server is not a peer: got %d", n)
	}
}

func TestPeersHoldingReadsIPv6Tables(t *testing.T) {
	const listen = "00000000000000000000000000000000:C350 00000000000000000000000000000000:0000 0A"
	const loop6 = "00000000000000000000000001000000:C350 00000000000000000000000001000000:A000 01"  // ::1
	const mapped = "0000000000000000FFFF00000100007F:C350 0000000000000000FFFF00000100007F:A001 01" // ::ffff:127.0.0.1
	const remote = "0000000000000000FFFF00000A0200C0:C350 0000000000000000FFFF00000D0200C0:A002 01" // ::ffff:192.0.2.13
	row := func(i int, s string) string { return fmt.Sprintf("   %d: %s 0 0 0 0 0 0 0\n", i, s) }
	table := "header\n" + row(0, listen) + row(1, loop6) + row(2, mapped)
	if n := gangHolding([]byte(table), 0, anyPeer); n != 0 {
		t.Fatalf("loopback in either spelling is not a peer: got %d", n)
	}
	if n := gangHolding([]byte(table+row(3, remote)), 0, anyPeer); n != 1 {
		t.Fatalf("a remote IPv4-mapped peer is a peer: got %d", n)
	}
}

// tcpTable prints a /proc/net/tcp table: "a:p" listens, "a:p>b:q" is
// established. IPv4 only.
func tcpTable(t *testing.T, rows ...string) []byte {
	t.Helper()
	enc := func(hp string) string {
		h, p, err := net.SplitHostPort(hp)
		if err != nil {
			t.Fatal(err)
		}
		ip := net.ParseIP(h).To4()
		port, _ := strconv.Atoi(p)
		return fmt.Sprintf("%02X%02X%02X%02X:%04X", ip[3], ip[2], ip[1], ip[0], port)
	}
	var b strings.Builder
	b.WriteString("  sl  local_address rem_address   st\n")
	for i, r := range rows {
		local, remote, est := strings.Cut(r, ">")
		st := tcpEstablished
		if !est {
			remote, st = "0.0.0.0:0", tcpListen
		}
		fmt.Fprintf(&b, "   %d: %s %s %s\n", i, enc(local), enc(remote), st)
	}
	return []byte(b.String())
}

// A gang is a mesh (T31.13): the parts dial the head, the head dials them, and
// they dial each other. 192.0.2.10 is the head, .11 and .12 its parts, .1 the
// leader. Read on two machines on 2026-12-30; the third part is the shape that
// a rule of "the head goes first, a part waits for any peer" still hangs on.
func TestAGangStopsHeadFirstAndNoMemberWaitsForAnother(t *testing.T) {
	const api = 8081
	head := []gangWait{gangWaitOf(context.Background(), ProcessSpec{ServeAddr: "192.0.2.10:9001"}),
		gangWaitOf(context.Background(), ProcessSpec{GangHead: "192.0.2.10:6379"})} // vLLM's head also runs the Ray head
	part := []gangWait{gangWaitOf(context.Background(), ProcessSpec{GangHead: "192.0.2.10:6379"})}

	headIdle := []string{"192.0.2.10:9001", "0.0.0.0:6379", "0.0.0.0:41443", "0.0.0.0:8081",
		"192.0.2.10:6379>192.0.2.11:50100", "192.0.2.10:41443>192.0.2.12:50101", // parts hold the head
		"192.0.2.10:50102>192.0.2.11:37053", "192.0.2.10:8081>192.0.2.1:50103",
		"192.0.2.10:9001>192.0.2.10:50104"} // the worker's own probe of its engine
	partMesh := []string{"0.0.0.0:37053", "0.0.0.0:8081", "192.0.2.11:37053>192.0.2.12:50200", // the other part
		"192.0.2.11:50201>192.0.2.12:37053", "192.0.2.11:8081>192.0.2.1:50202"}

	for _, c := range []struct {
		name  string
		waits []gangWait
		rows  []string
		want  int
	}{
		{"an idle head goes at once, whoever holds its Ray and rendezvous ports", head, headIdle, 0},
		{"a head with a request in flight waits for it", head, append(slices.Clone(headIdle), "192.0.2.10:9001>192.0.2.1:50105"), 1},
		{"a part waits while the head holds it", part, append(slices.Clone(partMesh), "192.0.2.11:37053>192.0.2.10:50102"), 1},
		{"a part waits while it is joined to the head, also when the head's own connections use another network", part,
			append(slices.Clone(partMesh), "192.0.2.11:50100>192.0.2.10:6379", "198.51.100.11:37053>198.51.100.10:50102"), 1},
		{"a part goes when the head has gone, whatever another part holds", part, partMesh, 0},
		{"a part is not held by its own calls to the head's machine", part, append(slices.Clone(partMesh), "192.0.2.11:50203>192.0.2.10:8080"), 0},
		{"head of one gang, part of another: the other gang's head still counts",
			append(slices.Clone(head), gangWaitOf(context.Background(), ProcessSpec{GangHead: "192.0.2.20:9002"})),
			append(slices.Clone(headIdle), "0.0.0.0:50052", "192.0.2.10:50052>192.0.2.20:50106"), 1},
		{"no head named: any peer, as before", anyPeer, partMesh, 1},
	} {
		if n := gangHolding(tcpTable(t, c.rows...), api, c.waits); n != c.want {
			t.Errorf("%s: %d connections hold it, want %d", c.name, n, c.want)
		}
	}
}

func TestGangWaitOfReadsTheRole(t *testing.T) {
	for _, c := range []struct {
		name string
		spec ProcessSpec
		want string
	}{
		{"the serving engine", ProcessSpec{ServeAddr: "192.0.2.10:9001", GangHead: "192.0.2.10:6379"}, "{9001 [] 0}"},
		{"a part", ProcessSpec{GangHead: "192.0.2.10:6379"}, "{0 [192.0.2.10] 6379}"},
		{"an older leader", ProcessSpec{}, "{0 [] 0}"},
		{"a head with no address", ProcessSpec{GangHead: ":9001"}, "{0 [] 0}"},
	} {
		w := gangWaitOf(context.Background(), c.spec)
		heads := []string{}
		for _, ip := range w.heads {
			heads = append(heads, ip.String())
		}
		if got := fmt.Sprint("{", w.servePort, " ", heads, " ", w.headPort, "}"); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
}

// Only what the leader started here is a gang process; this worker's own engine
// also answers on an address and must not make it a gang's head.
func TestOnlyALeadersStartIsAGangProcess(t *testing.T) {
	s := &Server{Supervisor: NewSupervisor(slog.New(slog.DiscardHandler))}
	t.Cleanup(s.Supervisor.StopAll)
	if _, err := s.Supervisor.Start(context.Background(), ProcessSpec{ID: "llama-server", Command: "sleep", Args: []string{"60"}, ServeAddr: "127.0.0.1:9"}); err != nil {
		t.Fatal(err)
	}
	if got := s.Supervisor.gangSpecs(); len(got) != 0 {
		t.Fatalf("the worker's own engine is no gang process: %v", got)
	}
	body := `{"ID":"s-m-g0-sglang-1","Command":"sleep","Args":["60"],"GangHead":"192.0.2.10:29500"}`
	rec := httptest.NewRecorder()
	s.processStart(rec, httptest.NewRequest(http.MethodPost, "/v1/process/start", strings.NewReader(body)))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("start: %d %s", rec.Code, rec.Body)
	}
	got := s.Supervisor.gangSpecs()
	if len(got) != 1 || got[0].GangHead != "192.0.2.10:29500" {
		t.Fatalf("the gang's part, with its head: %v", got)
	}
}

// startDraining serves handler under Server.Start with the given bound and
// returns the address, the stop, and Start's result.
func startDraining(t *testing.T, drain time.Duration, handler http.HandlerFunc) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Drain: drain}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.serve(ctx, ln, handler) }()
	return ln.Addr().String(), cancel, done
}

// streamOf answers a stream of n lines, one every gap.
func streamOf(n int, gap time.Duration, started chan<- struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		f := w.(http.Flusher)
		for i := 0; i < n; i++ {
			fmt.Fprintf(w, "data: %d\n", i)
			f.Flush()
			if i == 0 {
				close(started)
			}
			time.Sleep(gap)
		}
		fmt.Fprint(w, "data: [DONE]\n")
	}
}

func readStream(addr string) (string, error) {
	resp, err := http.Get("http://" + addr + "/")
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var b strings.Builder
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		b.WriteString(sc.Text() + "\n")
	}
	return b.String(), sc.Err()
}

func TestAStopLetsTheStreamInFlightFinish(t *testing.T) {
	started := make(chan struct{})
	addr, stop, done := startDraining(t, 5*time.Second, streamOf(5, 100*time.Millisecond, started))
	got := make(chan string, 1)
	go func() { s, _ := readStream(addr); got <- s }()
	<-started
	stop() // the SIGTERM
	select {
	case s := <-got:
		if !strings.Contains(s, "[DONE]") {
			t.Fatalf("the stream in flight was cut by the stop: %q", s)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the stream never ended")
	}
	if err := <-done; err != nil {
		t.Fatalf("a drained stop returns nil: %v", err)
	}
	if _, err := net.Dial("tcp", addr); err == nil {
		t.Fatal("a stopped worker must take no new connection")
	}
}

func TestAStopCutsWhatOutlivesTheBound(t *testing.T) {
	for _, drain := range []time.Duration{0, 200 * time.Millisecond} {
		started := make(chan struct{})
		addr, stop, done := startDraining(t, drain, streamOf(100, 100*time.Millisecond, started))
		got := make(chan string, 1)
		go func() { s, _ := readStream(addr); got <- s }()
		<-started
		t0 := time.Now()
		stop()
		select {
		case s := <-got:
			if strings.Contains(s, "[DONE]") {
				t.Fatalf("drain %v: a 10 s stream finished under the bound", drain)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("drain %v: the stream outlived its bound", drain)
		}
		<-done
		if el := time.Since(t0); el > drain+time.Second {
			t.Fatalf("drain %v: the stop took %v", drain, el)
		}
	}
}
