package config

// Env is the process-environment contract: every variable a manager of an
// opod process (any manager — a control plane, an operator's systemd unit, a
// script) may set to steer a leader or a worker, parsed ONCE here and carried
// in Config.Env. Library code reads the struct, never os.Getenv —
// TestEnvSurfaceOutsideConfigIsTheAllowlist fails on a new read — so the
// list below is the whole surface, and Vars() is the same list as data for
// the leader's contract (controlplane.EnvContract) and for anyone writing a
// pod template.
//
// Tags: `env` is the variable, `side` says who reads it (leader | worker |
// both), `doc` is one line for the table. A bool is set by "1" or "true".

import (
	"os"
	"reflect"
	"strings"
)

type Env struct {
	// leader
	PlanFile         string `env:"OPOD_PLAN_FILE" side:"leader" doc:"the mounted plan the leader serves within (default /etc/opod/plan.json; absent = standalone)"`
	AuthFile         string `env:"OPOD_AUTH_FILE" side:"leader" doc:"the mounted auth snapshot: keys + requireKeys (default /etc/opod-auth/auth.json; \"off\" = no watcher)"`
	PolicyFile       string `env:"OPOD_POLICY_FILE" side:"leader" doc:"the mounted policy snapshot: routing, logging, auth bounds, admission, wake (default /etc/opod-auth/policy.json; \"off\" = no watcher)"`
	CoordinatorNode  string `env:"OPOD_COORDINATOR_NODE" side:"leader" doc:"pin the llama.cpp RPC coordinator to a node id (\"local\" = the leader itself)"`
	OTLPLogsEndpoint string `env:"OPOD_OTLP_LOGS_ENDPOINT" side:"leader" doc:"OTLP/HTTP collector for the leader's own log records (URL or host:port); stderr keeps working, the queue is bounded and never blocks. Empty = off"`
	OTLPHeaders      string `env:"OPOD_OTLP_HEADERS" side:"leader" doc:"headers for the leader's trace and log exports (OPOD_OTLP_ENDPOINT, OPOD_OTLP_LOGS_ENDPOINT), \"k=v,k=v\" (the OTEL_EXPORTER_OTLP_HEADERS form), e.g. Authorization=Bearer <token>; a value may hold \"=\" but not \",\", and is sent as written. Unset = none. A value that is not k=v turns that export off with a warning; the leader still starts"`
	TraceSampleRatio string `env:"OPOD_TRACE_SAMPLE_RATIO" side:"leader" doc:"the share of the traces the leader starts that it records, from 0 to 1, when OPOD_OTLP_ENDPOINT is set; unset = 1 (every request). A request that arrives with a traceparent follows its caller's sampling decision whatever the ratio. Anything else is an error at start"`
	// usage push (T32.34): one OTLP log record per request, held in a bounded
	// queue until a receiver answers 2xx.
	UsageOTLPEndpoint string `env:"OPOD_USAGE_OTLP_ENDPOINT" side:"leader" doc:"OTLP/HTTP logs URL the leader pushes one usage record per request to (e.g. http://collector:4318/v1/logs); a record leaves the leader's queue only on a 2xx. Empty = records are held in the bounded queue and nothing is sent"`
	UsageOTLPHeaders  string `env:"OPOD_USAGE_OTLP_HEADERS" side:"leader" doc:"headers for that push, \"k=v,k=v\" (the OTEL_EXPORTER_OTLP_HEADERS form), e.g. Authorization=Bearer <token>"`
	UsageQueueMB      string `env:"OPOD_USAGE_QUEUE_MB" side:"leader" doc:"the usage queue's size in MiB of encoded records (default 64); past it the oldest record is dropped and counted (opod_usage_dropped_total)"`
	// gateway (T11.1, ADR-063) — a copied FRONT of a leader: it serves /v1 and
	// nothing of /admin/v1, mirrors the leader's worker registry, pushes its
	// usage rows there and polls the door count back (the spend snapshot).
	Role      string `env:"OPOD_ROLE" side:"leader" doc:"leader (default) | gateway | door. A gateway serves /v1 only: no join surface, no engine of its own, its worker list mirrored from the leader and its usage pushed there (T11.1). A door is one URL for a cell's endpoints: it forwards each request to the endpoint its model names (ADR-087)"`
	LeaderURL string `env:"OPOD_LEADER_URL" side:"leader" doc:"the leader a GATEWAY mirrors and pushes to (http://host:8080); required when OPOD_ROLE=gateway"`
	GatewayID string `env:"OPOD_GATEWAY_ID" side:"leader" doc:"this door's name in the leader's door count; unset = the hostname"`
	// cell door (ADR-087) — a name lookup in front of a cell's endpoints: it
	// reads a request's model, finds the endpoint in the routes file and
	// forwards the request there. No store, no engine, no credential.
	DoorRoutes string `env:"OPOD_DOOR_ROUTES" side:"leader" doc:"the routes file a DOOR watches: {revision, routes[{alias, upstream, model, ca}]}; required when OPOD_ROLE=door"`
	// Vertex AI custom container (ADR-092 §1, T19.4): the leader also answers
	// Vertex's predict and health routes. Vertex sets the AIP_* variables on a
	// container it runs; elsewhere the defaults are under /v1, so a door can
	// front them.
	Vertex             bool   `env:"OPOD_VERTEX" side:"leader" doc:"1 = also serve a Vertex AI custom container: POST AIP_PREDICT_ROUTE ({instances, parameters} → {predictions}, or a chat body passed through) and GET AIP_HEALTH_ROUTE. Vertex's IAM authenticates the caller, so these routes take no key; usage rows say protocol vertex"`
	VertexPredictRoute string `env:"AIP_PREDICT_ROUTE" side:"leader" doc:"the predict route Vertex sets on its container; default /v1/vertex:predict"`
	VertexHealthRoute  string `env:"AIP_HEALTH_ROUTE" side:"leader" doc:"the health route Vertex sets on its container; default /v1/vertex/health"`
	// worker
	Accelerator   string `env:"OPOD_ACCELERATOR" side:"worker" doc:"the vendor the manager placed the worker on (nvidia | amd | intel | tt | none); unset = what the worker detects"`
	EngineFlags   string `env:"OPOD_ENGINE_FLAGS" side:"worker" doc:"JSON map of engine flags from the plan (tp, max_model_len, ctx, ngl, …)"`
	Adapters      string `env:"OPOD_ADAPTERS" side:"worker" doc:"JSON list of LoRA adapters [{name, source, rank}] served as <model>:<name>"`
	KVEvents      bool   `env:"OPOD_KV_EVENTS" side:"worker" doc:"1 = vLLM or SGLang publishes its prefix-cache events on localhost and the worker reports block hashes on its heartbeat, so the leader can route by what a worker holds. On the head worker of a vLLM Ray or SGLang gang the leader starts the gang's engine with the publisher, and the head's blocks are scored for the gang"`
	SleepMode     bool   `env:"OPOD_SLEEP_MODE" side:"worker" doc:"1 = vLLM starts with sleep mode on (the sleep autoscale tier)"`
	WorkerRole    string `env:"OPOD_WORKER_ROLE" side:"worker" doc:"prefill | decode for disaggregated serving; unset = a whole worker"`
	DrainSeconds  string `env:"OPOD_DRAIN_SECONDS" side:"worker" doc:"how many seconds a stopping worker lets the requests already running on it finish: it says goodbye at once (no new requests), and its engine stops when nothing is in flight or the bound passes, whichever is first. 0 = stop at once. Unset = 10. A manager gives the pod a grace period longer than this"`
	KVTier        string `env:"OPOD_KV_TIER" side:"worker" doc:"cpu | peer: the tier below VRAM the engine keeps its KV cache in, stated on registration; with peer the leader counts a prefix a sibling peer holds as a peer hit for this worker. Unset = VRAM only"`
	GangPart      string `env:"OPOD_GANG_PART" side:"worker" doc:"<gang>/<index>: the place in a gang this worker was rendered for (index 0-based, in the plan's order), <gang>/@<node> for a part the scheduler placed (the plan's part on that node), or <gang>/* for a part with no known place. The leader's own heal forms the gang in the plan's order with the plan's head as the coordinator; unset = not a gang part"`
	PlanRevision  string `env:"OPOD_PLAN_REVISION" side:"worker" doc:"the plan revision this worker process was started for; the leader routes a share of traffic per revision (R15.17)"`
	AdvertiseAddr string `env:"OPOD_ADVERTISE_ADDR" side:"worker" doc:"the host:port the leader should dial (overlay / multi-NIC hosts)"`
	BindAddr      string `env:"OPOD_BIND_ADDR" side:"worker" doc:"the host[:port] this worker listens on, and the host its gang processes (llama.cpp rpc-server, the llama-server coordinator) bind, when the advertised address is not one this host owns (NAT, a port forward, an overlay). Never 0.0.0.0 by default: rpc-server has no authentication. Unset = the advertised address"`
	NodeID        string `env:"OPOD_NODE_ID" side:"worker" doc:"a stable node id across restarts (else node.yaml, else POD_NAME, else random)"`
	PodName       string `env:"POD_NAME" side:"worker" doc:"the pod's name, injected by any Kubernetes manifest; a worker with no OPOD_NODE_ID and no node.yaml derives its id from it (n_<pod name>) rather than minting a random one per restart"`
	LeaderCA      string `env:"OPOD_LEADER_CA" side:"worker" doc:"PEM certificate the worker trusts for a TLS leader (exactly that one)"`
	NodeCert      string `env:"OPOD_NODE_CERT" side:"worker" doc:"PEM client certificate this worker presents to its leader; its SPIFFE SAN spiffe://<domain>/opod/node/<id> IS the worker's identity (R9.6). Needs OPOD_NODE_KEY"`
	NodeKey       string `env:"OPOD_NODE_KEY" side:"worker" doc:"the private key for OPOD_NODE_CERT"`
	VRAMBudgetGB  string `env:"OPOD_VRAM_BUDGET_GB" side:"worker" doc:"the slice of the card this worker may use (shared placement); read by the engine launch"`
	CardMiB       string `env:"OPOD_CARD_MIB" side:"worker" doc:"the card's memory in MiB, as the manager measured it: the engine launch turns OPOD_VRAM_BUDGET_GB into the engine's own memory knob against it. Unset = nvidia-smi is asked, and with no answer the budget is not applied (hosts without nvidia-smi: AMD, Intel)"`
	GPUIndex      string `env:"OPOD_GPU_INDEX" side:"worker" doc:"the device index the worker was pinned to (informational; the engine sees CUDA_VISIBLE_DEVICES & co)"`
	// T10.7: the model a worker exists to serve. The worker loads it itself,
	// once its engine answers (agent.SelfLoad) — it used to be the container
	// entrypoint POSTing the worker's own API with a bearer token, the one
	// caller that could not sign HMAC.
	LoadModel string `env:"OPOD_LOAD_MODEL" side:"worker" doc:"the catalog id this worker loads once its engine answers; repo and file come from the catalog"`
	LoadRepo  string `env:"OPOD_LOAD_REPO" side:"worker" doc:"override the catalog's repo for that load"`
	LoadFile  string `env:"OPOD_LOAD_FILE" side:"worker" doc:"override the catalog's file (the GGUF within the repo) for that load"`
	// T32.23: what `opod fetch` found, for the manager that ran it as a Job.
	FetchResult string `env:"OPOD_FETCH_RESULT" side:"worker" doc:"a path opod fetch writes its result to once the weights are in the cache: one JSON line (adminapi.FetchResult: the path and the signature check). A manager points it at /dev/termination-log to read the result from the pod's status. Empty = no result file"`
	// both
	CatalogDir      string `env:"OPOD_CATALOG_DIR" side:"both" doc:"a catalog directory that overrides the bundled entries (beaten only by ~/.opod/catalog)"`
	CatalogPubKey   string `env:"OPOD_CATALOG_PUBKEY" side:"both" doc:"a minisign public key (the base64 line, or a file holding one): a catalog file in a directory that has a <file>.minisig beside it must verify against it, and a signature that does not is always a refusal. The embedded catalog is never checked. Empty = signatures are ignored"`
	CatalogMustSign bool   `env:"OPOD_CATALOG_REQUIRE_SIGNED" side:"both" doc:"1 = a catalog file in a directory with NO signature is refused too (needs OPOD_CATALOG_PUBKEY); default: unsigned files load"`
	SkipSourceCheck bool   `env:"OPOD_SKIP_SOURCE_CHECK" side:"both" doc:"1 = never HEAD-check a model's upstream (air-gapped mirrors)"`
	HFToken         string `env:"HF_TOKEN" side:"both" doc:"Hugging Face token for gated repositories"`
	HFEndpoint      string `env:"HF_ENDPOINT" side:"both" doc:"Hugging Face Hub base URL (a mirror); default https://huggingface.co"`
	HFHome          string `env:"HF_HOME" side:"worker" doc:"where the Hugging Face library an engine pulls with keeps its files (its cache is the hub directory below); the worker reads the served model's generation_config.json there. Unset = ~/.cache/huggingface"`
	HFHubCache      string `env:"HF_HUB_CACHE" side:"worker" doc:"the Hugging Face library's cache directory itself, when it is not HF_HOME/hub"`
	ModelRevision   string `env:"OPOD_MODEL_REVISION" side:"both" doc:"pin the model's Hub revision (commit sha, tag or branch); cached under <repo>@<rev> so two revisions coexist. Empty = main, which moves"`
	ModelSHA256     string `env:"OPOD_MODEL_SHA256" side:"both" doc:"the expected sha256 of the model file; a mismatch removes the file and fails the load"`
}

// Var is one row of the environment contract.
type Var struct {
	Name string // the variable
	Side string // leader | worker | both
	Doc  string
}

// FromEnv parses the contract from the process environment.
func FromEnv() Env {
	var e Env
	v := reflect.ValueOf(&e).Elem()
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		name := t.Field(i).Tag.Get("env")
		raw := strings.TrimSpace(os.Getenv(name))
		switch f := v.Field(i); f.Kind() {
		case reflect.String:
			f.SetString(raw)
		case reflect.Bool:
			f.SetBool(raw == "1" || strings.EqualFold(raw, "true"))
		}
	}
	return e
}

// Vars is the contract as a table, in the struct's order.
func Vars() []Var {
	t := reflect.TypeOf(Env{})
	out := make([]Var, 0, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		out = append(out, Var{Name: f.Tag.Get("env"), Side: f.Tag.Get("side"), Doc: f.Tag.Get("doc")})
	}
	return out
}
