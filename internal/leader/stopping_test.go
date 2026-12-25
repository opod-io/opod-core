package leader

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/internal/usage"
)

// A stopping leader (T28.19) keeps answering connections still on their way,
// says it is not ready, sends each caller to a new connection (HTTP/2, what
// the TLS listener speaks), ends the relay stream at once, and pushes the
// usage of a request it served after the signal. Then it leaves: the relay
// used to hold it for its whole bound.
func TestAStoppingLeaderServesUntilTrafficLeavesIt(t *testing.T) {
	var pushed atomic.Int64
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		pushed.Add(int64(strings.Count(string(b), "served-while-stopping")))
	}))
	defer sink.Close()

	dir := t.TempDir()
	cfg := config.Default()
	cfg.Listen, cfg.DataDir = "127.0.0.1:0", dir
	cfg.TLSCert, cfg.TLSKey = selfSigned(t, dir)
	cfg.Surfaces.Managed = true
	cfg.Env.UsageOTLPEndpoint = sink.URL
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	admin, rec, err := auth.Generate("door-1", "admin", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.APIKeys().Create(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(cfg, st, &stubLeaderEngine{}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if srv.stop.accept != stopAccept {
		t.Fatalf("a managed leader accepts for %s after the signal, got %s", stopAccept, srv.stop.accept)
	}
	srv.stop.accept = 700 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	listening, done := make(chan string, 1), make(chan error, 1)
	srv.OnListen = func(addr string) { listening <- addr }
	go func() { done <- srv.Start(ctx) }()
	base := "https://" + <-listening

	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, ForceAttemptHTTP2: true}}
	get := func(path string) (resp *http.Response, reused bool) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, base+path, nil)
		req.Header.Set("Authorization", "Bearer "+admin)
		req = req.WithContext(httptrace.WithClientTrace(ctx2(t), &httptrace.ClientTrace{
			GotConn: func(i httptrace.GotConnInfo) { reused = i.Reused }}))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		return resp, reused
	}
	relay, _ := get("/admin/v1/prefix-blocks")
	if relay.StatusCode != http.StatusOK || relay.ProtoMajor != 2 {
		t.Fatalf("relay: %s %s", relay.Proto, relay.Status)
	}
	defer relay.Body.Close()
	relayEnded := make(chan struct{})
	go func() { _, _ = io.Copy(io.Discard, relay.Body); close(relayEnded) }()

	signalled := time.Now()
	cancel()
	<-srv.stop.begun
	select {
	case <-relayEnded:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("the relay stream ends when the stop begins")
	}
	for path, want := range map[string]int{"/healthz": 200, "/readyz": 503, "/admin/v1/prefix-blocks": 503} {
		resp, _ := get(path)
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s while stopping: %s, want %d", path, resp.Status, want)
		}
		if again, reused := get("/healthz"); reused {
			t.Fatalf("after %s the caller's next request takes a new connection", path)
		} else {
			again.Body.Close()
		}
	}
	srv.usage.Add(usage.Record{RequestID: "served-while-stopping", Model: "m"})
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the leader leaves once its last request is answered")
	}
	if took := time.Since(signalled); took < srv.stop.accept {
		t.Fatalf("stopped after %s, before the %s it accepts for", took, srv.stop.accept)
	}
	if pushed.Load() != 1 {
		t.Fatalf("the record of a request served after the signal is pushed once, got %d", pushed.Load())
	}
}

// ctx2 is a request context independent of the server's own.
func ctx2(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// The cell door stops the same way, and Run returns only when its last
// request is answered. Alone on a laptop it accepts for nothing extra.
func TestAStoppingDoorFinishesItsRequests(t *testing.T) {
	release := make(chan struct{})
	ep := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer ep.Close()
	path := filepath.Join(t.TempDir(), "routes.json")
	writeRoutes(t, path, DoorRoutes{Routes: []DoorRoute{{Alias: "m", Model: "m", Upstream: ep.URL}}})
	cfg := config.Default()
	cfg.Listen = freeAddr(t)
	d, err := NewCellDoor(cfg, nil, path)
	if err != nil {
		t.Fatal(err)
	}
	if d.stop.accept != 0 {
		t.Fatalf("an unmanaged door stops accepting at once, got %s", d.stop.accept)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	base := "http://" + cfg.Listen
	waitFor(t, "the door", func() bool {
		resp, err := http.Get(base + "/readyz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == 200
	})
	answer := make(chan int, 1)
	sent := make(chan struct{})
	go func() {
		body, _ := json.Marshal(map[string]string{"model": "m"})
		close(sent)
		resp, err := http.Post(base+"/v1/chat/completions", "application/json", strings.NewReader(string(body)))
		if err != nil {
			answer <- 0
			return
		}
		resp.Body.Close()
		answer <- resp.StatusCode
	}()
	<-sent
	time.Sleep(100 * time.Millisecond) // the request is at the endpoint
	cancel()
	select {
	case <-done:
		t.Fatal("Run returned with a request still open")
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	if code := <-answer; code != 200 {
		t.Fatalf("the open request is answered, got %d", code)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
