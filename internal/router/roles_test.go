package router

import (
	"testing"

	"github.com/opod-io/opod-core/internal/store"
)

func TestDecodeOnlyKeepsCompleteServersAndDecodeHalves(t *testing.T) {
	w := func(id, role string) worker { return worker{node: &store.Node{ID: id}, caps: &nodeCaps{role: role}} }
	got := decodeOnly([]worker{w("p", "prefill"), w("d", "decode"), w("c", "")})
	if len(got) != 2 || got[0].node.ID != "d" || got[1].node.ID != "c" {
		t.Fatalf("prefill dropped when a decode half exists: %v", got)
	}
	// No decode half anywhere → nothing filtered (a misconfigured pair still serves).
	if got := decodeOnly([]worker{w("p", "prefill"), w("c", "")}); len(got) != 2 {
		t.Fatalf("no decode → unchanged: %v", got)
	}
	if roleOf(&store.Node{HardwareJSON: `{"Hostname":"x","Role":"decode"}`}) != "decode" || roleOf(&store.Node{HardwareJSON: `{"Hostname":"x"}`}) != "" || roleOf(nil) != "" {
		t.Fatal("roleOf reads the capabilities' Role")
	}
}
