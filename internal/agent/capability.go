// Package agent contains node-local logic: hardware capability detection,
// the heartbeat loop, the worker HTTP server, and the process supervisor
// used for sharded-model orchestration.
package agent

import (
	"os"
	"runtime"
	"strings"

	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// Capabilities summarizes the host machine's resources.
type Capabilities struct {
	Hostname string
	OS       string
	Arch     string
	CPUCores int
	RAMGB    int
	GPUs     []GPU
	// Role (feature pd_roles, R9.7): "" = a complete server; "prefill" or
	// "decode" = one half of a disaggregated pair, from OPOD_WORKER_ROLE. The
	// leader routes generation to decode workers only. The KV handoff between
	// the halves is TARGET; until then a pair lives on one node.
	Role string `json:"Role,omitempty"`
	// PlanRevision is the plan revision this worker process was STARTED for
	// (feature routing_weights, R15.17), from OPOD_PLAN_REVISION. It is what
	// makes weighted routing between revisions possible: the leader groups
	// workers by it and gives each group its share. Zero = not stated, which
	// is every worker a manager has not told, and those form one group.
	PlanRevision int `json:"PlanRevision,omitempty"`
	// Engine is the canonical id of the engine driver this worker serves
	// through (engines.Canonical: "vllm", "sglang", "llamacpp", "ollama",
	// "mlx"). The leader needs it to know what a load does THERE: an engine
	// that serves one model per process drops the model it serves when asked
	// to load another, an engine that holds several does not. Empty = a worker
	// that predates the field; the leader then assumes nothing.
	Engine string `json:"Engine,omitempty"`
	// KVTier (feature kv_peer_hits) is the tier below VRAM this worker's
	// engine keeps its KV cache in, from OPOD_KV_TIER: "" = VRAM only, "cpu"
	// = host memory of its own, "peer" = host memory its siblings read from
	// too. The leader scores a prefix held by a sibling that also states
	// "peer" as a peer hit for this worker (router/prefixblocks.go). The
	// engine's own connector is started by the manager's engine flags; this
	// field only tells the leader it is there.
	KVTier string `json:"KVTier,omitempty"`
	// KVEvents (feature gang_kv_events, PLAN T26.22) is OPOD_KV_EVENTS=1: this
	// worker subscribes to its engine's prefix-cache events and reports the
	// blocks on its heartbeat. A leader that launches a gang headed here starts
	// the gang's engine with the publisher flag; without it a gang's engine
	// published nothing, whatever the worker was told.
	KVEvents bool `json:"KVEvents,omitempty"`
	// GangPart (feature gang_part_place, PLAN T33.15) is OPOD_GANG_PART: the
	// place in a gang a manager rendered this worker for: "<gang>/<index>",
	// "<gang>/@<node>" (the plan's part on that node) or "<gang>/*". The leader's heal forms the gang
	// in the plan's order from it, with the plan's head as the coordinator.
	GangPart string `json:"GangPart,omitempty"`
	// GivenDevices (feature worker_devices) is the accelerators this worker
	// PROCESS was given, read from inside its own sandbox (givendevices.go):
	// under a device plugin, the subset handed to the container, which is
	// what lets a manager say which card a whole-card worker holds instead of
	// guessing. nil = not read (a platform with no reader); an empty list =
	// read, and none given.
	GivenDevices *[]nodeapi.GivenDevice `json:"GivenDevices,omitempty"`
	// BindHost (from OPOD_BIND_ADDR) is the host this worker's gang processes
	// bind when it differs from the advertised one: behind NAT or a port
	// forward the advertised address is the leader's to dial and not one this
	// host owns, so binding it fails. The leader still dials the advertised
	// address. "" = bind the advertised host, as before the field.
	BindHost string `json:"BindHost,omitempty"`
}

// GPU describes a single GPU device.
type GPU struct {
	Name   string
	VRAMGB int
}

// AcceleratorPresent reports whether this worker has a GPU to offload to.
//
// A manager states the vendor it placed the worker on (accelerator =
// OPOD_ACCELERATOR through the config contract), which covers cards whose
// tooling this binary cannot probe — the AMD and Intel builds carry no
// nvidia-smi. A worker started by hand has no such hint and falls back to what
// it detected itself.
func AcceleratorPresent(c Capabilities, accelerator string) bool {
	switch strings.ToLower(strings.TrimSpace(accelerator)) {
	case "":
		return len(c.GPUs) > 0 // no control plane, or one older than this field
	case "none":
		return false
	default:
		return true
	}
}

// Detect returns the host's Capabilities. Platform-specific details are
// filled in by capability_<goos>.go via detectMemAndGPU.
func Detect() Capabilities {
	hostname, _ := os.Hostname()
	c := Capabilities{
		Hostname: hostname,
		OS:       runtime.GOOS,
		Arch:     runtime.GOARCH,
		CPUCores: runtime.NumCPU(),
	}
	c.RAMGB, c.GPUs = detectMemAndGPU()
	c.GivenDevices = detectGivenDevices()
	return c
}
