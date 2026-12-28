package agent

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// An engine the worker launches for the model it is told to serve: vLLM,
// SGLang and TensorRT-LLM have no persistent server and their drivers never
// start one, so the model only becomes resident once the worker starts the
// server for it — under the supervisor, fire-and-forget, because the port
// binds only after a load of minutes. One table, so a new engine of this kind
// is a row and not another name-prefix branch in the load path (T19.15).
type engineLauncher struct {
	prefix   string // the driver name it serves (engines.Engine.Name prefix)
	process  string // the supervisor id; also what unload and sleep look for
	adapters bool   // LoRA adapters load through the engine's runtime route once it is up
	launch   func(s *Server, model, servedName string) error
}

var launchers = []engineLauncher{
	{prefix: "vllm", process: "vllm-serve", adapters: true, launch: (*Server).launchVLLM},
	{prefix: "sglang", process: "sglang-serve", launch: (*Server).launchSGLang},
	{prefix: "trtllm", process: "trtllm-serve", launch: (*Server).launchTRTLLM},
}

// launcherFor is the launcher of the engine a driver name belongs to.
func launcherFor(engine string) (engineLauncher, bool) {
	for _, l := range launchers {
		if strings.HasPrefix(engine, l.prefix) {
			return l, true
		}
	}
	return engineLauncher{}, false
}

// engineAddr is the host and port the driver probes, which the launched
// server must bind; def when the driver names none.
func (s *Server) engineAddr(defPort int) (string, int) {
	host, port := "127.0.0.1", defPort
	if ep, ok := s.Engine.(interface{ Endpoint() string }); ok {
		if u, err := url.Parse(ep.Endpoint()); err == nil {
			if h := u.Hostname(); h != "" {
				host = h
			}
			if p := u.Port(); p != "" {
				if n, err := strconv.Atoi(p); err == nil {
					port = n
				}
			}
		}
	}
	return host, port
}

// launchTRTLLM (re)starts `trtllm-serve` for one model on the PyTorch backend:
// safetensors from the Hub or a prefetched snapshot, no engine build. Flags:
//
//	--tp_size                              how many cards (the same power-of-two rule)
//	--max_batch_size                       the slot count the worker reports (ADR-091)
//	--max_seq_len                          the plan's max_model_len
//	--kv_cache_free_gpu_memory_fraction    a share of the memory LEFT AFTER the weights
//	                                       (T23.3 owns the translation from a budget)
//
//	--tool_parser                          the catalog's parser for the model (T27.8)
//	--config                               an options file that always turns on
//	                                       guided decoding (trtllmConfig)
//
// trtllm-serve has no served-model-name: it lists the model under the base
// name of the directory it was given, or the repo id, and answers whatever
// `model` a request names. So the worker records THAT name as this model's
// native one, or its heartbeat would report a name the leader cannot place
// (read on the cell, 2026-10-19). No sleep mode, no runtime LoRA.
func (s *Server) launchTRTLLM(model, servedName string) error {
	host, port := s.engineAddr(8000)
	if servedName == "" {
		servedName = model
	}
	cmdline, servedAs, err := s.trtllmCmdline(model, servedName, host, port)
	if err != nil {
		return err
	}
	s.noteToolParser("trtllm", servedName)
	s.Aliases.Forget(model)
	s.Aliases.Note(servedAs, servedName)
	s.launchedSlots.Store(int64(s.EngineFlags.LaunchSlots("trtllm")))
	_ = s.Supervisor.Stop("trtllm-serve") // exclusive: one model per worker
	_, err = s.Supervisor.Start(context.Background(), ProcessSpec{
		ID:          "trtllm-serve",
		Command:     "/bin/sh",
		Args:        []string{"-lc", cmdline},
		ServeAddr:   net.JoinHostPort(host, strconv.Itoa(port)),
		Restart:     true,
		MaxRestarts: 3,
	})
	return err
}

// trtllmCmdline is the shell line launchTRTLLM runs, and the name the engine
// will list the model under: a directory's base name, else the repo id.
// --revision is spelled as vLLM's and SGLang's (pinnedSource); servedName is
// the catalog id the tool-call parser is looked up by.
func (s *Server) trtllmCmdline(model, servedName, host string, port int) (cmdline, servedAs string, err error) {
	source, revArgs, err := s.pinnedSource(model)
	if err != nil {
		return "", "", err
	}
	servedAs = source
	if filepath.IsAbs(source) {
		servedAs = filepath.Base(source)
	}
	if revArgs != "" {
		revArgs += " "
	}
	config, err := s.trtllmConfig()
	if err != nil {
		return "", "", err
	}
	flagOverrides, flagArgs := s.EngineFlags.trtllmShellOverrides(config)
	if ta := s.toolParserArgs("trtllm", servedName); ta != "" {
		flagArgs = strings.TrimSpace(flagArgs + " " + ta)
	}
	return portFreeShell(host, port) + gpuCountShell + fmt.Sprintf(
		"%s exec trtllm-serve '%s' %s--host %s --port %d --backend pytorch --tp_size \"$TP\" --trust_remote_code %s",
		flagOverrides, source, revArgs, host, port, flagArgs), servedAs, nil
}

// portFreeShell is the shell that waits, up to 75 s, until a plain bind of the
// address works. trtllm-serve binds without SO_REUSEADDR, and Linux keeps a
// closed connection on the port for 60 s (TIME_WAIT). An engine that died with
// connections open therefore failed each restart with "Address already in use"
// until its three were spent, and stayed dead (design-partner cell, 2026-12-27,
// PLAN T10.47); a model loaded right after another one ended meets the same
// port. Past 75 s something else holds it, and trtllm-serve says so itself.
func portFreeShell(host string, port int) string {
	return fmt.Sprintf(`i=0; while [ $i -lt 75 ] && command -v python3 >/dev/null && ! python3 -c 'import socket as s; f, t, p, _, a = s.getaddrinfo("%s", %d, type=s.SOCK_STREAM)[0]; s.socket(f, t, p).bind(a)' 2>/dev/null; do `+
		`[ $i = 0 ] && echo "waiting for port %d: connections of the engine before are still closing" >&2; i=$((i+1)); sleep 1; done; `, host, port, port)
}

// trtllmGuidedDecoding turns on structured output (`response_format`): the
// LLM-API option has no command-line flag on release 1.2.1, only the
// --config file. Without it trtllm-serve accepts a json_schema request and
// answers it in prose (PLAN T27.8).
const trtllmGuidedDecoding = "guided_decoding_backend: xgrammar"

// trtllmConfig writes the one options file trtllm-serve reads and returns its
// path: the file the plan's extra names (the control plane's KV tier, T26.10),
// with guided decoding added unless that file already chooses a backend.
// trtllm-serve takes one --config, so the two are merged here. The file lives
// in the container's temp directory: it belongs to this process, not to the
// shared model cache.
func (s *Server) trtllmConfig() (string, error) {
	extra, _ := s.EngineFlags.get("extra")
	var body []byte
	if p := trtllmConfigPath(extra); p != "" {
		b, err := os.ReadFile(p)
		if err != nil {
			return "", fmt.Errorf("read trtllm-serve options %s: %w", p, err)
		}
		body = b
	}
	if v, ok := s.EngineFlags.get("kv_cache_dtype"); ok && isToken(v) {
		merged, err := withKVCacheDtype(body, v)
		if err != nil {
			return "", fmt.Errorf("trtllm-serve options %s: %w", trtllmConfigPath(extra), err)
		}
		body = merged
	}
	if !yamlHasTopKey(body, "guided_decoding_backend") {
		if len(body) > 0 && body[len(body)-1] != '\n' {
			body = append(body, '\n')
		}
		body = append(body, trtllmGuidedDecoding+"\n"...)
	}
	out := filepath.Join(os.TempDir(), "opod-trtllm-options.yaml")
	if err := os.WriteFile(out, body, 0o644); err != nil {
		return "", fmt.Errorf("write trtllm-serve options %s: %w", out, err)
	}
	return out, nil
}

// withKVCacheDtype sets kv_cache_config.dtype (the KV cache's element type,
// "fp8" …; PLAN T27.13) in a trtllm-serve options document. trtllm-serve has
// no flag for it on release 1.2.1, and the control plane's KV tier file
// already carries a kv_cache_config block, so the key is merged into that
// block — a second top-level kv_cache_config would replace the first. A file
// that already chooses a dtype keeps it, as it keeps its decoding backend.
func withKVCacheDtype(doc []byte, dtype string) ([]byte, error) {
	opts := map[string]any{}
	if err := yaml.Unmarshal(doc, &opts); err != nil {
		return nil, fmt.Errorf("parse: %w", err)
	}
	if opts == nil {
		opts = map[string]any{}
	}
	kv, _ := opts["kv_cache_config"].(map[string]any)
	if kv == nil {
		if _, set := opts["kv_cache_config"]; set {
			return nil, fmt.Errorf("kv_cache_config is not a mapping")
		}
		kv = map[string]any{}
	}
	if _, chosen := kv["dtype"]; chosen {
		return doc, nil
	}
	kv["dtype"] = dtype
	opts["kv_cache_config"] = kv
	out, err := yaml.Marshal(opts)
	if err != nil {
		return nil, fmt.Errorf("marshal: %w", err)
	}
	return out, nil
}

// yamlHasTopKey reports whether a YAML document sets key at its top level.
func yamlHasTopKey(doc []byte, key string) bool {
	for _, line := range strings.Split(string(doc), "\n") {
		if strings.HasPrefix(line, key+":") {
			return true
		}
	}
	return false
}
