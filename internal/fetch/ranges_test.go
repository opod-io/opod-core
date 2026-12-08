package fetch

import (
	"bytes"
	"context"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// storageHub is the Hub as it is for a weight file: the resolve URL redirects
// to a signed URL on another host, which serves ranges. get, when set, may
// answer a storage request itself (true = answered).
type storageHub struct {
	hub, storage *httptest.Server
	mu           sync.Mutex
	conns        map[string]bool // client connections that asked storage for a range
	ranges       []string
	resolves     int
	tokens       []string // Authorization headers storage was shown
	etag         string
	get          func(w http.ResponseWriter, r *http.Request, n int) bool
}

func newStorageHub(t *testing.T, body []byte) *storageHub {
	t.Helper()
	s := &storageHub{conns: map[string]bool{}, etag: `"v1"`}
	s.storage = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		if a := r.Header.Get("Authorization"); a != "" {
			s.tokens = append(s.tokens, a)
		}
		rng := r.Header.Get("Range")
		n := len(s.ranges)
		if r.Method == http.MethodGet && rng != "" {
			s.conns[r.RemoteAddr] = true
			s.ranges = append(s.ranges, rng)
		}
		etag, get := s.etag, s.get
		s.mu.Unlock()
		if r.Method == http.MethodGet && rng != "" && get != nil && get(w, r, n) {
			return
		}
		w.Header().Set("ETag", etag)
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(body))
	}))
	// Another HOST than the Hub's, not only another port: localhost against 127.0.0.1.
	_, port, _ := net.SplitHostPort(s.storage.Listener.Addr().String())
	s.hub = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.resolves++
		s.mu.Unlock()
		http.Redirect(w, r, "http://localhost:"+port+"/blob?sig=secret", http.StatusFound)
	}))
	t.Cleanup(s.storage.Close)
	t.Cleanup(s.hub.Close)
	return s
}

func weights(n int) []byte {
	b := make([]byte, n)
	r := rand.New(rand.NewPCG(1, 2))
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

// T33.17: a large file comes over several connections, whole and in order, and
// the digest proves it. The Hub is asked once for the file's place, and its
// token never reaches the storage host.
func TestALargeFileIsPulledOverSeveralConnections(t *testing.T) {
	body := weights(64<<10 + 7) // the last range is a short one
	s := newStorageHub(t, body)
	s.get = func(http.ResponseWriter, *http.Request, int) bool {
		time.Sleep(5 * time.Millisecond) // long enough for the ranges to overlap
		return false
	}
	dir := t.TempDir()
	p, err := GGUF(context.Background(), "org/m", "m.gguf", dir, Options{Endpoint: s.hub.URL, Token: "hub-token", SHA256: sum(string(body)), chunk: 4 << 10})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(p)
	if !bytes.Equal(got, body) {
		t.Fatalf("got %d bytes, not the file's %d", len(got), len(body))
	}
	if len(s.ranges) != 17 {
		t.Errorf("%d ranges for a file of 16 chunks and a rest: %v", len(s.ranges), s.ranges)
	}
	if len(s.conns) < 2 || len(s.conns) > rangeConns {
		t.Errorf("%d connections, want 2 to %d", len(s.conns), rangeConns)
	}
	if s.resolves > 2 { // the size (HEAD) and the file
		t.Errorf("the Hub was asked %d times; a range goes to where the first answer came from", s.resolves)
	}
	if len(s.tokens) != 0 {
		t.Errorf("the Hub's token reached the storage host: %v", s.tokens)
	}
}

// A small file, and a server that serves no ranges, stay on the one request.
func TestOneRequestWhenRangesDoNotHelp(t *testing.T) {
	body := weights(8 << 10)
	s := newStorageHub(t, body)
	if _, err := GGUF(context.Background(), "org/m", "m.gguf", t.TempDir(), Options{Endpoint: s.hub.URL, chunk: 4 << 10}); err != nil {
		t.Fatal(err)
	}
	if len(s.ranges) != 0 {
		t.Errorf("a file of two chunks was split: %v", s.ranges)
	}
	var served int64
	plain := rangeHub(t, string(body), false, &served)
	if _, err := GGUF(context.Background(), "org/m", "m.gguf", t.TempDir(), Options{Endpoint: plain.URL, chunk: 1 << 10}); err != nil {
		t.Fatal(err)
	}
	if served != int64(len(body)) {
		t.Errorf("a server without ranges sent %d bytes for a file of %d", served, len(body))
	}
}

// A range that fails once is asked for again, through the Hub: the signed
// storage URL expires during a long pull.
func TestAFailedRangeIsTriedAgainThroughTheHub(t *testing.T) {
	body := weights(40 << 10)
	s := newStorageHub(t, body)
	s.get = func(w http.ResponseWriter, _ *http.Request, n int) bool {
		if n == 3 {
			http.Error(w, "expired", http.StatusForbidden)
		}
		return n == 3
	}
	p, err := GGUF(context.Background(), "org/m", "m.gguf", t.TempDir(), Options{Endpoint: s.hub.URL, SHA256: sum(string(body)), chunk: 4 << 10})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(p); !bytes.Equal(got, body) {
		t.Error("the file is not what the server has")
	}
	if s.resolves != 3 {
		t.Errorf("the Hub was asked %d times, want 3: the size, the file, the range that failed", s.resolves)
	}
}

// A pull that ends early leaves a whole PREFIX of the file, whatever finished
// ahead of it, and the next pull asks for the rest alone.
func TestAnInterruptedRangedPullResumesFromItsPrefix(t *testing.T) {
	body := weights(64 << 10)
	s := newStorageHub(t, body)
	ctx, cancel := context.WithCancel(context.Background())
	s.get = func(_ http.ResponseWriter, r *http.Request, _ int) bool {
		if strings.HasPrefix(r.Header.Get("Range"), "bytes=20480-") { // the sixth chunk never comes
			time.AfterFunc(50*time.Millisecond, cancel)
			<-r.Context().Done()
			return true
		}
		return false
	}
	dir := t.TempDir()
	opt := Options{Endpoint: s.hub.URL, SHA256: sum(string(body)), chunk: 4 << 10}
	if _, err := GGUF(ctx, "org/m", "m.gguf", dir, opt); err == nil {
		t.Fatal("a cancelled pull must fail")
	}
	part, err := os.ReadFile(partialPath(filepath.Join(dir, "m.gguf")))
	if err != nil || len(part) != 20480 || !bytes.Equal(part, body[:len(part)]) {
		t.Fatalf("the partial must be the file's first 20480 bytes: %d bytes, %v", len(part), err)
	}
	s.mu.Lock()
	s.get, s.ranges = nil, nil
	s.mu.Unlock()
	p, err := GGUF(context.Background(), "org/m", "m.gguf", dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(p); !bytes.Equal(got, body) {
		t.Error("the resumed file is not what the server has")
	}
	for _, r := range s.ranges {
		if strings.HasPrefix(r, "bytes=0-") || strings.HasPrefix(r, "bytes=4096-") {
			t.Errorf("a byte already on disk was asked for again: %s", r)
		}
	}
}

// The ranges are of ONE file: when it changes during the pull, the pull fails
// instead of joining two versions — also with no digest to catch it.
func TestAFileThatChangesDuringThePullIsNotJoined(t *testing.T) {
	body := weights(64 << 10)
	s := newStorageHub(t, body)
	s.get = func(_ http.ResponseWriter, _ *http.Request, n int) bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		if n == 5 {
			s.etag = `"v2"`
		}
		return false
	}
	dir := t.TempDir()
	if _, err := GGUF(context.Background(), "org/m", "m.gguf", dir, Options{Endpoint: s.hub.URL, chunk: 4 << 10}); err == nil {
		t.Fatal("two versions of the file were joined")
	} else if strings.Contains(err.Error(), "secret") {
		t.Errorf("the error carries the signed URL: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "m.gguf")); err == nil {
		t.Error("the file reached its final name")
	}
}
