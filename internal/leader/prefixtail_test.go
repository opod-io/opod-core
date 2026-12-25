package leader

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// charTokenServer is a leader with one reporting worker whose engine makes one
// token of every byte, message by message, and records how many messages each
// call carried. noSystemAlone refuses a conversation of a system message only,
// as some chat templates do.
func charTokenServer(t *testing.T, noSystemAlone bool) (srv *Server, asked *[]int) {
	t.Helper()
	cfg := config.Default()
	cfg.Listen = ":0"
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	srv = NewServer(cfg, st, &deadEngine{&stubLeaderEngine{}}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	asked = &[]int{}
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in nodeapi.TokenizeRequest
		_ = json.NewDecoder(r.Body).Decode(&in)
		*asked = append(*asked, len(in.Messages))
		if noSystemAlone && len(in.Messages) == 1 && in.Messages[0].Role == "system" {
			http.Error(w, "the template needs a user message", http.StatusBadGateway)
			return
		}
		var tokens []int
		for _, m := range in.Messages {
			for _, c := range []byte(m.Content) {
				tokens = append(tokens, int(c))
			}
		}
		_ = json.NewEncoder(w).Encode(nodeapi.TokenizeResponse{Tokens: tokens})
	}))
	t.Cleanup(worker.Close)
	if err := st.Nodes().Upsert(context.Background(), store.Node{ID: "w1", Hostname: "w1", State: "ready",
		Address: strings.TrimPrefix(worker.URL, "http://"), WorkerToken: "wtok", LastHeartbeat: time.Now()}); err != nil {
		t.Fatal(err)
	}
	srv.prefix.apply("w1", &nodeapi.KVBlocks{Seq: 1, BlockSize: 16, Stored: []string{"x"}})
	return srv, asked
}

// T28.18: a tokenize is spent on a shared prefix, never on a new last line.
// Whatever the conversation, the chain handed to the router is a prefix of the
// whole prompt's, and it is short of it by less than prefixTailWorth of text.
func TestAChatIsTokenizedForItsSharedPrefixOnly(t *testing.T) {
	ctx := context.Background()
	srv, asked := charTokenServer(t, false)
	sys := strings.Repeat("s", 4096)
	resolve := func(msgs ...engines.Message) {
		t.Helper()
		got := srv.resolveBlocks(ctx, engines.ChatRequest{Model: "m", System: sys, Messages: msgs})
		text := sys
		for _, m := range msgs {
			text += m.Content
		}
		tokens := make([]int, len(text))
		for i, c := range []byte(text) {
			tokens[i] = int(c)
		}
		whole := nodeapi.BlockHashes("", tokens, 16)
		if len(got) > len(whole) || strings.Join(got, ",") != strings.Join(whole[:len(got)], ",") {
			t.Fatal("the chain is not a prefix of the prompt's own")
		}
		if short := (len(whole) - len(got)) * 16; short >= prefixTailWorth+16 {
			t.Fatalf("%d tokens of the prompt's end are uncredited", short)
		}
	}
	user := func(s string) engines.Message { return engines.Message{Role: "user", Content: s} }

	// Twenty questions behind one system prompt: one tokenize.
	for i := 0; i < 20; i++ {
		resolve(user(strings.Repeat("q", i+1)))
	}
	if len(*asked) != 1 || (*asked)[0] != 1 {
		t.Fatalf("20 short questions behind one system prompt: tokenized %v, want the system message once", *asked)
	}
	// A chat of short turns asks again only when it has grown by prefixTailWorth.
	*asked = nil
	var turns []engines.Message
	for i := 0; i < 20; i++ {
		turns = append(turns, user(strings.Repeat("u", 100)))
		resolve(turns...)
		turns = append(turns, engines.Message{Role: "assistant", Content: strings.Repeat("a", 300)})
	}
	if n := len(*asked); n == 0 || n > 20*400/prefixTailWorth+1 {
		t.Fatalf("20 turns of 400 bytes were tokenized %d times", n)
	}
	// A long last message is worth its own chain: a document asked about twice.
	*asked = nil
	doc := user(strings.Repeat("d", 3*prefixTailWorth))
	resolve(doc)
	resolve(doc)
	resolve(doc, engines.Message{Role: "assistant", Content: "yes"}, user("and?"))
	if len(*asked) != 1 || (*asked)[0] != 2 {
		t.Fatalf("one long document: tokenized %v, want it whole, once", *asked)
	}
}

// A chat template that refuses a system message alone is asked that once; its
// prompts are then tokenized whole, as before T28.18.
func TestARefusedPrefixIsAskedOnce(t *testing.T) {
	ctx := context.Background()
	srv, asked := charTokenServer(t, true)
	for _, q := range []string{"one", "two", "three"} {
		if got := srv.resolveBlocks(ctx, engines.ChatRequest{Model: "m", System: strings.Repeat("s", 64),
			Messages: []engines.Message{{Role: "user", Content: q}}}); len(got) != 4 {
			t.Fatalf("%s: chain of %d blocks, want 4", q, len(got))
		}
	}
	if want := []int{1, 2, 2, 2}; len(*asked) != len(want) || (*asked)[0] != 1 {
		t.Fatalf("messages per tokenize %v, want %v", *asked, want)
	}
}
