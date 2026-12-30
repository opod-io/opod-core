package agent

// How a worker stops (T31.6): it lets the requests already running on it
// finish before its engine goes.
//
// A stop comes from an autoscaler parking the worker, a rolling update or a
// deleted pod, and none of them asks whether the worker is idle: an
// autoscaler parks because the ENDPOINT's demand fell, not this worker's. The
// goodbye (agent.Goodbye) already keeps new requests away; without a drain the
// engine then died with the process and took every stream still on it — a
// long answer cut in the middle, from nothing but a scale-in.
//
// Two kinds of work can be in flight, and the worker waits for both, under one
// bound:
//
//   - requests through this worker's own API (a whole worker: the leader
//     proxies to the engine through it). http.Server.Shutdown waits for them;
//   - connections to a process the leader started here (a gang), which never
//     pass through this API. What a member waits for follows its role
//     (gangWait): the HEAD waits for the requests on the address its engine
//     answers on, then stops; every other PART waits for its head to go.
//
// The order matters because a gang is a mesh, not a star. Ray's and SGLang's
// parts dial the head as well as the other way round, and dial each other, so
// members that waited for "any peer" waited for one another: every vLLM and
// SGLang gang held its cards for the whole bound, idle, on every park, rollout
// and delete (two machines, 2026-12-30, T31.13).
//
// The wait is bounded, never exact, in one case: a part stopped on its own
// while its head serves on (one pod evicted) is held for the whole bound.

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

// DefaultDrain is the bound when the manager sets none: what a stop waited for
// requests in flight before the bound was configurable.
const DefaultDrain = 10 * time.Second

// MaxDrain is the longest bound a worker accepts. A manager gives the pod a
// grace period longer than the bound; past an hour that is a stuck pod, not a
// drain.
const MaxDrain = time.Hour

// ParseDrain reads OPOD_DRAIN_SECONDS: "" is DefaultDrain, "0" stops at once,
// a whole number of seconds up to MaxDrain is the bound.
func ParseDrain(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return DefaultDrain, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 || time.Duration(n)*time.Second > MaxDrain {
		return DefaultDrain, fmt.Errorf("OPOD_DRAIN_SECONDS=%q: want whole seconds from 0 to %d", s, int(MaxDrain/time.Second))
	}
	return time.Duration(n) * time.Second, nil
}

// peerPoll is how often a draining gang member looks at its connections.
const peerPoll = 500 * time.Millisecond

// gangWait is what a stop waits for on behalf of one gang process: the remote
// connections that mean its gang still works.
type gangWait struct {
	// servePort > 0: the gang's head. Only the requests on this port count.
	servePort int
	// heads is where a part's head lives, headPort the port it is dialed on. A
	// part waits while the head holds a connection to it or it holds one to that
	// port. The second half matters on a separate fabric, where the head's own
	// connections come from another address.
	heads    []net.IP
	headPort int
	// Neither: the leader did not say (it is older than GangHead, or it runs
	// the coordinator itself). Any remote peer on a listened port counts.
}

// gangWaitOf reads a gang process's role from its spec. A head that is named by
// a host name is resolved once, here.
func gangWaitOf(ctx context.Context, spec ProcessSpec) gangWait {
	if _, p, err := net.SplitHostPort(spec.ServeAddr); err == nil {
		if port, err := strconv.Atoi(p); err == nil && port > 0 {
			return gangWait{servePort: port}
		}
	}
	host, p, err := net.SplitHostPort(spec.GangHead)
	if err != nil {
		return gangWait{}
	}
	port, _ := strconv.Atoi(p)
	ips, err := net.DefaultResolver.LookupIP(ctx, "ip", host)
	if err != nil || len(ips) == 0 {
		return gangWait{}
	}
	return gangWait{heads: ips, headPort: port}
}

// waitForGang blocks until no connection in waits is left, or until the
// deadline, and returns how many were. skipPort is the worker's own API, which
// the leader keeps a pooled connection to. It reads /proc/net/tcp and tcp6, so
// off Linux it returns at once: there is no gang off Linux.
func waitForGang(deadline time.Time, skipPort int, waits []gangWait) (held int) {
	for {
		held = 0
		for _, f := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
			b, err := os.ReadFile(f)
			if err != nil {
				continue
			}
			held += gangHolding(b, skipPort, waits)
		}
		if held == 0 || !time.Now().Before(deadline) {
			return held
		}
		time.Sleep(min(peerPoll, time.Until(deadline)))
	}
}

// TCP states in /proc/net/tcp (include/net/tcp_states.h).
const (
	tcpEstablished = "01"
	tcpListen      = "0A"
)

// gangConn is one established connection of this pod to another machine.
type gangConn struct {
	port       int  // local
	listened   bool // the pod listens on port: the peer dialed us
	remote     net.IP
	remotePort int
}

// holds reports whether c is one w waits for.
func (w gangWait) holds(c gangConn, skipPort int) bool {
	dialedUs := c.listened && c.port != skipPort
	switch {
	case w.servePort > 0:
		return dialedUs && c.port == w.servePort
	case len(w.heads) > 0:
		return slices.ContainsFunc(w.heads, c.remote.Equal) && (dialedUs || c.remotePort == w.headPort)
	default:
		return dialedUs
	}
}

// gangHolding counts the established connections in one /proc/net/tcp{,6}
// table that one of waits still waits for. This pod itself never counts: it is
// loopback and every address the table shows as a local one. A gang's head
// dials its OWN rpc-server by the pod's address, not by loopback, and that
// connection lives exactly as long as the head's engine — counted, the head
// waited out the whole bound on every park (design-partner cell, 2026-10-28).
func gangHolding(table []byte, skipPort int, waits []gangWait) int {
	listens := map[int]bool{}
	self := map[string]bool{}
	var est []gangConn
	for _, line := range bytes.Split(table, []byte("\n"))[1:] {
		f := strings.Fields(string(line))
		if len(f) < 4 {
			continue
		}
		local, port, ok := procAddr(f[1])
		if !ok {
			continue
		}
		if !local.IsUnspecified() {
			self[local.String()] = true
		}
		switch f[3] {
		case tcpListen:
			listens[port] = true
		case tcpEstablished:
			if ip, rport, ok := procAddr(f[2]); ok {
				est = append(est, gangConn{port: port, remote: ip, remotePort: rport})
			}
		}
	}
	n := 0
	for _, c := range est {
		if c.remote.IsLoopback() || self[c.remote.String()] {
			continue
		}
		c.listened = listens[c.port]
		if slices.ContainsFunc(waits, func(w gangWait) bool { return w.holds(c, skipPort) }) {
			n++
		}
	}
	return n
}

// procAddr decodes one "ADDR:PORT" of /proc/net/tcp: the address is hex in
// 32-bit words of host (little-endian) order, the port is plain hex.
func procAddr(s string) (net.IP, int, bool) {
	addr, portHex, ok := strings.Cut(s, ":")
	if !ok {
		return nil, 0, false
	}
	port, err := strconv.ParseUint(portHex, 16, 16)
	if err != nil {
		return nil, 0, false
	}
	raw, err := hex.DecodeString(addr)
	if err != nil || (len(raw) != net.IPv4len && len(raw) != net.IPv6len) {
		return nil, 0, false
	}
	for i := 0; i < len(raw); i += 4 {
		raw[i], raw[i+1], raw[i+2], raw[i+3] = raw[i+3], raw[i+2], raw[i+1], raw[i]
	}
	return net.IP(raw), int(port), true
}
