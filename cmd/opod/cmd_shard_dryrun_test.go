package main

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/opod-io/opod-core/internal/models"
)

// PLAN T24.167: a dry run prints what would form and the command that forms it.
func TestShardDryRunLines(t *testing.T) {
	llama := models.Entry{ID: "big", Sharding: models.ShardingSpec{Required: true}}
	vllm := models.Entry{ID: "ray", Sharding: models.ShardingSpec{Required: true, Engine: "vllm"}}
	for _, c := range []struct {
		got, want string
	}{
		{shapeLine(llama, 2, nil, 0, 0, ""), "2 part(s) on workers the leader picks, backend llama.cpp RPC (layers split across the parts) (replaces every gang of the model)"},
		{shapeLine(vllm, 2, []string{"gpu-a", "gpu-b"}, 2, 0, "g1"), "2 part(s) on gpu-a, gpu-b, backend vllm, tp=2, gang g1 (the model's other gangs keep serving)"},
		{createLine("ray", "g1", 0, []string{"gpu-a", "gpu-b"}, 2, 0), "opod shard create ray --nodes gpu-a,gpu-b --tp 2 --gang g1"},
		{createLine("big", "", 3, nil, 0, 0), "opod shard create big 3"},
		{shardedIDs([]models.Entry{llama, {ID: "plain"}, vllm}), "big, ray"},
		{shardedIDs(nil), "none in this catalog"},
	} {
		if c.got != c.want {
			t.Errorf("got  %q\nwant %q", c.got, c.want)
		}
	}
	rest, dry := extractDryRunFlag([]string{"m", "--dry-run", "2"})
	if !dry || strings.Join(rest, " ") != "m 2" {
		t.Errorf("extractDryRunFlag = %v, %v", rest, dry)
	}
}

// A count and a node list that disagree are refused before anything is read,
// with the command that means what was most likely meant.
func TestShardCountAndNodesThatDisagreeAreRefused(t *testing.T) {
	if os.Getenv("OPOD_TEST_SHARD_DISAGREE") != "" {
		cmdShard([]string{"create", "big", "3", "--nodes", "gpu-a,gpu-b"})
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestShardCountAndNodesThatDisagreeAreRefused$")
	cmd.Env = append(os.Environ(), "OPOD_TEST_SHARD_DISAGREE=1")
	out, err := cmd.CombinedOutput()
	ee, ok := err.(*exec.ExitError)
	if !ok || ee.ExitCode() != usageExit {
		t.Fatalf("exit %v:\n%s", err, out)
	}
	for _, s := range []string{"shard count 3", "(2 node(s)) disagree", "opod shard create big --nodes gpu-a,gpu-b"} {
		if !strings.Contains(string(out), s) {
			t.Errorf("the refusal does not say %q:\n%s", s, out)
		}
	}
}
