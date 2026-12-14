package leader

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/engines"
	_ "github.com/opod-io/opod-core/internal/engines/all" // the drivers a shipped binary links
	"github.com/opod-io/opod-core/internal/store"
)

// TestLeaderContract: every route in LeaderContract is registered on the
// real router with the listed method. This is the build-time guard for the
// additive-only admin surface — deleting or renaming one of those routes
// fails here before it can fail in a manager talking to a shipped binary.
func TestLeaderContract(t *testing.T) {
	cfg := config.Default()
	cfg.Listen = ":0"
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := NewServer(cfg, st, &deadEngine{&stubLeaderEngine{}}, nil, log, nil)

	mux, ok := srv.routes().(chi.Router)
	if !ok {
		t.Fatal("routes() must return the chi router so the contract can be walked")
	}
	have := map[string]bool{}
	err = chi.Walk(mux, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		// chi reports mounted patterns with a trailing "/*" for sub-routers
		// and keeps placeholders verbatim; normalise only the slash noise.
		route = strings.TrimSuffix(route, "/")
		if route == "" {
			route = "/"
		}
		have[method+" "+route] = true
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range LeaderContract {
		if !have[r.Method+" "+r.Path] {
			t.Errorf("contract route missing from the router: %s %s (LeaderContract is additive-only — restore it)", r.Method, r.Path)
		}
	}

	// The two discovery routes must describe the same list this test enforces.
	rec := httptest.NewRecorder()
	srv.adminCapabilities(rec, httptest.NewRequest(http.MethodGet, "/admin/v1/capabilities", nil))
	var caps struct {
		Contract string          `json:"contract"`
		Routes   []ContractRoute `json:"routes"`
		Features map[string]bool `json:"features"`
		Engines  []EngineInfo    `json:"engines"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &caps); err != nil || caps.Contract != ContractVersion {
		t.Fatalf("capabilities: %v %s", err, rec.Body.String())
	}
	if len(caps.Routes) != len(LeaderContract) {
		t.Errorf("capabilities lists %d routes, contract has %d", len(caps.Routes), len(LeaderContract))
	}
	for k, v := range caps.Features {
		if !v {
			t.Errorf("feature %q advertised false — remove the key instead", k)
		}
	}
	for k, why := range contractFeaturesRetired {
		if caps.Features[k] {
			t.Errorf("feature %q is retired (%s) and still advertised", k, why)
		}
	}
	for _, k := range contractFeatureFloor {
		if !caps.Features[k] {
			t.Errorf("feature %q left the contract — feature keys are additive-only: a manager probes for it", k)
		}
	}
	assertContractEngines(t, caps.Features, caps.Engines)
	// The image label (io.opod.leader.features, from `opod version --features`)
	// is FeatureKeys: it must name exactly what this route advertises.
	advertised := make([]string, 0, len(caps.Features))
	for k := range caps.Features {
		advertised = append(advertised, k)
	}
	sort.Strings(advertised)
	if got := FeatureKeys(); !slices.Equal(got, advertised) {
		t.Errorf("FeatureKeys() = %v, capabilities advertises %v", got, advertised)
	}

	rec = httptest.NewRecorder()
	srv.adminVersion(rec, httptest.NewRequest(http.MethodGet, "/admin/v1/version", nil))
	var ver map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &ver); err != nil || ver["version"] == "" || ver["contract"] != ContractVersion {
		t.Fatalf("version: %v %s", err, rec.Body.String())
	}
}

// contractFeaturesRetired are keys the contract published and then took out on
// purpose, with the reason. Leaving the floor is a decision, never a slip: a
// manager that probes for one of these must find it ABSENT and use what
// replaced it.
var contractFeaturesRetired = map[string]string{
	"usage_stream": "T32.34: the leader keeps no usage table; usage_push sends each record over OTLP",
}

// contractFeatureFloor is every feature key the contract has published and not
// retired. A key may be added (here too); one that disappears fails the build,
// because a manager that probes for it would silently stop using the mechanism.
var contractFeatureFloor = []string{
	"events_stream", "usage_push", "loadz", "shards", "plan_file", "auth_file", "router_only_ready",
	"routing_weights", "model_revision", "adapters_runtime", "vram_budget", "stream_boot", "load_signals",
	"lora", "boot_id", "registry_rebuilding", "tls_listener", "pd_roles", "routing_load_aware", "worker_sleep", "policy_file",
	"shard_head", "ttft", "engines", "fetch_snapshot", "otlp_logs", "otlp_headers", "gang_kv_events", "cache_prune", "gang_devices_per_rank",
	"node_drain",      // POST /admin/v1/nodes/{id}/drain|undrain, honoured by every picker
	"placement_drain", // a draining placement survives the worker's heartbeats
	"worker_unload",   // POST /v1/model/unload on a worker
	"worker_engine",   // hardware_json.Engine
	"resident_models", // heartbeat resident_models → cold placements
	"model_move",      // POST /admin/v1/models/{id}/move
	// loaded_models null = no report: no placement row changes
	"heartbeat_no_report",
	// several gangs of one model, and DELETE of one of them
	"shard_groups",
	// ADR-085: key tombstones; the auth snapshot's age and its optional bound
	"auth_tombstones", "auth_snapshot_age",
	// ADR-082: the bounded hold before a 503
	"admission_hold",
	// ADR-086: request classes and fair share in that hold
	"admission_classes",
	// ADR-091: admission governed by worker slots, with a share per class
	"slot_admission",
	// ADR-087: the cell door, one URL for many endpoints
	"door",
	// ADR-089: a sibling's prefix is a peer hit for a worker with a peer KV tier
	"kv_peer_hits",
	// PLAN T24.55: the policy sets the sticky pin lifetime live
	"sticky_ttl_policy",
	// ADR-109: every router pulls its workers' load, with an age rule
	"load_pull",
	// ADR-109: a conversation keeps its worker (session pins, signed route, turn priority)
	"session_routing",
	// ADR-122 §2: in flight weighed by uncached prompt tokens until the first event
	"routing_token_weight",
	// ADR-122 §4: a worker slower than its siblings ranks down; /loadz slow_workers; worker.slow events
	"worker_slow",
	// ADR-120: speculative decoding rendered per engine, its counters on /loadz
	"spec_decode",
	// PLAN T24.56: CPU-tier blocks in the index, credited under cpu-lower
	"kv_cpu_tier_hits",
	// PLAN T28.9: the block index is salted; T28.11: routing.prefixDepthKiB
	"kv_block_salt", "prefix_depth",
	// ADR-090: expert-parallel gangs on vLLM's own launcher
	"shard_expert",
	// a worker states the accelerators it was given (hardware_json.GivenDevices)
	"worker_devices",
	// a failed shard create names its cause in error.code (gang_part_lost, gang_part_failed, gang_create_in_flight)
	"shard_create_error_codes",
	// a failed heal records shard.heal_failed {gang, revision, code, reason} and backs off
	"shard_heal_failed_event",
	"card_mib", "kv_readback", "wake_no_resume", "tool_parsers",
	// a vLLM worker's disk KV tier below its host tier (kv_tier_fs, T26.9)
	"kv_tier_fs",
	// the KV bound on admission (T23.11) and the engine's own TTFT (T24.25)
	"admission_kv_bound", "engine_ttft",
	// the whole API on a second, always-plain listener (OPOD_PLAIN_LISTEN)
	"plain_listen",
	// OPOD_TRACE_SAMPLE_RATIO: parent-based sampling of root traces (T32.8)
	"trace_sample_ratio",
	// T34.1: X-Opod-Admission-Cap on admitted chat, X-Opod-Admission: shed on the gate's 503
	"admission_cap_header",
	// T10.34: every front admits against its share of a worker's slots
	"admission_door_share",
	// T18.7: an expert gang with one pipeline stage per part
	"shard_expert_pipeline",
}

// contractEngineNames is the engine half of the additive-only rule: every id
// and alias a manager could have been built against. A driver may be added and
// an alias may be added; dropping or renaming one of these breaks a plan that
// names it, at process launch, far from here — so it fails here instead.
var contractEngineNames = map[string]struct {
	aliases []string
	native  string
}{
	"llamacpp": {[]string{"llama-cpp", "llamacpp-rpc"}, "repo"},
	"mlx":      {[]string{"mlx-lm"}, "repo"},
	"ollama":   {nil, "ollama_name"},
	"sglang":   {[]string{"sgl"}, "repo"},
	"vllm":     {[]string{"tenstorrent", "tt", "tt-openai"}, "repo"},
}

// assertContractEngines: capabilities reports exactly the drivers linked into
// the binary, each under the name the registry resolves, and still carries
// every name the contract has ever published.
func assertContractEngines(t *testing.T, features map[string]bool, got []EngineInfo) {
	t.Helper()
	if !features["engines"] {
		t.Error(`feature "engines" is not advertised, so a manager will not read the engine list`)
	}
	byID := map[string]EngineInfo{}
	for _, e := range got {
		if e.ID == "" || engines.Canonical(e.ID) != e.ID {
			t.Errorf("engine %+v: id is not a canonical registry name", e)
		}
		for _, a := range e.Aliases {
			if engines.Canonical(a) != e.ID {
				t.Errorf("engine %s: alias %q resolves to %q", e.ID, a, engines.Canonical(a))
			}
		}
		switch e.Native {
		case "id", "ollama_name", "repo", "path":
		default:
			t.Errorf("engine %s: native = %q, want a catalog source field", e.ID, e.Native)
		}
		byID[e.ID] = e
	}
	if linked := engines.Names(); len(byID) != len(linked) {
		t.Errorf("capabilities lists %d engines, the binary links %d (%v)", len(byID), len(linked), linked)
	}
	for id, want := range contractEngineNames {
		e, ok := byID[id]
		if !ok {
			t.Errorf("engine %q left the contract — engine ids are additive-only", id)
			continue
		}
		have := map[string]bool{}
		for _, a := range e.Aliases {
			have[a] = true
		}
		for _, a := range want.aliases {
			if !have[a] {
				t.Errorf("engine %s: alias %q left the contract — aliases are additive-only", id, a)
			}
		}
		if e.Native != want.native {
			t.Errorf("engine %s: native = %q, was %q — a manager resolves model names by it", id, e.Native, want.native)
		}
	}
}
