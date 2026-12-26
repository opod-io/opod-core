// Command opod is the single binary that runs Opod in all of its modes:
// leader (opod up), worker (opod join + opod up), and one-shot CLI.
//
// All subcommands live in cmd/opod/cmd_*.go alongside this file.
package main

import (
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/opod-io/opod-core/internal/update"

	// Link every in-tree engine driver (engines.Register in each init).
	_ "github.com/opod-io/opod-core/internal/engines/all"
)

// version is overwritten at link time via -ldflags.
var version = "0.0.0-dev" // a build without -ldflags is a development build, never a release

func main() {
	if len(os.Args) < 2 {
		printUsage(os.Stderr)
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	switch cmd {
	case "version", "--version", "-v":
		cmdVersion(args)
	case "up":
		cmdUp(args)
	case "down":
		cmdDown(args)
	case "status":
		cmdStatus(args)
	case "join":
		cmdJoin(args)
	case "node":
		cmdNode(args)
	case "model":
		cmdModel(args)
	case "shard":
		cmdShard(args)
	case "catalog":
		cmdCatalog(args)
	case "fetch":
		cmdFetch(args)
	case "batch":
		cmdBatch(args)
	case "image":
		cmdImage(args)
	case "cache":
		cmdCache(args)
	case "token":
		cmdToken(args)
	case "config":
		cmdConfig(args)
	case "doctor":
		cmdDoctor(args)
	case "update", "upgrade":
		cmdUpdate(args)
	case "connect":
		cmdConnect(args)
	case "disconnect":
		cmdDisconnect(args)
	case "completion":
		cmdCompletion(args)
	case "help", "--help", "-h":
		// `opod help up` is `opod up --help`; a bare `opod help` is the list.
		if len(args) > 0 && args[0] != "help" && isTopLevel(args[0]) {
			os.Args = []string{os.Args[0], args[0], "--help"}
			main()
			return
		}
		printUsage(os.Stdout)
	default:
		// One line, the hint, where the list is — not sixty lines of usage
		// burying the one that matters.
		fmt.Fprintf(os.Stderr, "%s unknown command %q\n", ansiFor(os.Stderr, "31", "opod:"), cmd)
		if guess := suggestSubcommand(cmd); guess != "" {
			fmt.Fprintf(os.Stderr, "  did you mean %s?\n", cyan(guess))
		}
		fmt.Fprintln(os.Stderr, "  opod --help for every command")
		os.Exit(usageExit)
	}
}

// topLevelCommands is the set of verbs main() dispatches. Kept here so both
// the typo helper and any future introspection share one source of truth.
var topLevelCommands = []string{
	"version", "up", "down", "status", "join", "node", "model", "shard", "catalog", "fetch", "batch", "image",
	"cache", "token", "config", "doctor", "update", "upgrade",
	"connect", "disconnect", "completion", "help",
}

// suggestSubcommand returns the closest registered top-level command by edit
// distance, or "" if nothing is within 2 edits. Cheap typo helper.
func suggestSubcommand(cmd string) string {
	return suggest(cmd, topLevelCommands)
}

// suggest returns the closest candidate to input by Damerau-Levenshtein edit
// distance, or "" if nothing is within 2 edits. Shared by every command group
// so an unknown sub-verb (e.g. `opod model lst`) gets a "did you mean" hint.
// A prefix match is preferred: `opod model in` → "info" even though several
// candidates are 2 edits away, because the user clearly started typing one.
func suggest(input string, candidates []string) string {
	best := ""
	bestD := 3
	for _, c := range candidates {
		if input != "" && strings.HasPrefix(c, input) {
			return c
		}
		d := levenshtein(input, c)
		if d < bestD {
			best, bestD = c, d
		}
	}
	return best
}

// dieUnknownSubcommand reports an unknown sub-verb for a command group with a
// "did you mean" hint when one is close, then a pointer to --help. Replaces
// the bare `die("unknown subcommand: ...")` calls so every group behaves the
// same way. group is e.g. "model"; valid lists the real sub-verbs.
func dieUnknownSubcommand(group, input string, valid []string) {
	var b strings.Builder
	fmt.Fprintf(&b, "unknown subcommand: %s %s (have: %s)", group, input, strings.Join(valid, ", "))
	if g := suggest(input, valid); g != "" {
		fmt.Fprintf(&b, " — did you mean %s?", cyan(group+" "+g))
	}
	dieUsageOf(group, "%s", b.String())
}

// levenshtein computes Damerau-Levenshtein edit distance — a single
// transposition of adjacent characters costs 1 (plain Levenshtein scores
// it 2). That way "modle" → "model" is closer than "modle" → "node".
func levenshtein(a, b string) int {
	if a == b {
		return 0
	}
	la, lb := len(a), len(b)
	if la == 0 {
		return lb
	}
	if lb == 0 {
		return la
	}
	dp := make([][]int, la+1)
	for i := range dp {
		dp[i] = make([]int, lb+1)
		dp[i][0] = i
	}
	for j := 0; j <= lb; j++ {
		dp[0][j] = j
	}
	for i := 1; i <= la; i++ {
		for j := 1; j <= lb; j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			v := dp[i-1][j] + 1
			if dp[i][j-1]+1 < v {
				v = dp[i][j-1] + 1
			}
			if dp[i-1][j-1]+cost < v {
				v = dp[i-1][j-1] + cost
			}
			if i > 1 && j > 1 && a[i-1] == b[j-2] && a[i-2] == b[j-1] {
				if dp[i-2][j-2]+1 < v {
					v = dp[i-2][j-2] + 1
				}
			}
			dp[i][j] = v
		}
	}
	return dp[la][lb]
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `opod — orchestrate open-weight LLMs across your machines

Usage:
  opod <command> [options]

Commands:
  up                       Start the local node (leader on first run)
  down                     Stop the local node
  status [--check]         Show local node and cluster status; --check sends one real request and times it
  join "<url>?token=..."   Join an existing cluster as a worker (quote the URL: ? is a shell glob)
  node ls                  List nodes
  node show <id>           Show one node
  node drain <id>          Take a node out of rotation (in-flight finishes)
  node undrain <id>        Put a drained node back in rotation
  node sleep|resume <id>   Free a worker's GPU memory while its engine keeps running (vLLM), or wake it
  node remove <id>         Remove a node
  model add <id>           Install a model from the catalog
  model ls                 List installed models
  model ps                 Models resident in engine RAM + free memory
  model search [q]         Search the catalog
  catalog ls               List the bundled catalog (embedded; pkg/catalog)
  catalog export <dir>     Write the bundled catalog out as files (overrides go beside them)
  fetch <repo> <file>      Make one GGUF present in --dir / $OPOD_MODELS_DIR (exclusive, atomic; a control plane's prefetch)
  fetch --snapshot <repo>[@rev]
                           The same for a safetensors model: the file set vLLM / SGLang loads, under <dir>/<repo>@<rev>/
  batch run                Send an OpenAI batch file (JSONL) to an OpenAI URL at bounded concurrency; resumable, never sends a line twice
  cache ls|prune|kv-prune  List the node's weight cache, remove what no plan references (never a file it did not fetch; --apply to delete), or bound a disk KV tier directory (kv-prune)
  cache responses          The leader's response cache: hits and misses; --flush drops it
  image ls                 The container images opod publishes: engine, vendor, platforms, gang, proven (--json)
  image show <image>       One image: what the node must provide, its limits, how to pin it
  image recommend <model>  Which image serves a catalog model, per accelerator vendor (--vendor, --json)
  model info <id>          Full details for one catalog model
  model load <id>          Bring a model into engine RAM (memory-aware)
  model unload <id>        Drop a model from engine RAM (weights stay)
  model move <id> --from <node> --to <node>
                           Have another worker serve a model instead; the source serves until the target does
  model remove <id>        Uninstall a model
  shard create <model> [N] Orchestrate a sharded model across N workers (no N: picked from the workers' free memory)
  shard ls                 List shards
  shard remove <model>     Tear down a sharded model
  token create [name]      Issue an API key (--admin, --node)
  token ls                 List API keys
  token expire <id>        Expire a key now (or --in DURATION)
  token renew <id>         Extend a key's expiry (--ttl / --expires-at)
  token revoke <id>        Revoke an API key
  config show              Show effective runtime config (secrets redacted)
  config path              Print config file path
  config edit              Print the editor command to edit config
  connect <client>         Print copy-paste config for a tool (Cursor, Aider, …)
  connect --list           List supported clients
  disconnect <client>      Print reversal steps for a previous 'connect'
  doctor                   Diagnose common problems
  update [--check]         Check / install the latest Opod release
  upgrade                  Alias for 'update'
  completion <shell>       Print bash/zsh/fish completion script
  version                  Print version
  help                     Show this help

Every command supports --help:
  opod up --help, opod shard --help, opod token --help, etc.

Docs: `+update.RepoURL)
}

// isTopLevel reports whether name is a command main() dispatches.
func isTopLevel(name string) bool {
	for _, c := range topLevelCommands {
		if c == name {
			return true
		}
	}
	return false
}
