package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/opod-io/opod-core/internal/cache"
	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/store"
)

// The operator's side of the admin routes only curl reached (PLAN T24.195):
// a worker's sleep tier, one real request through the router, the response
// cache. Each needs a running leader: none has a store to fall back to.

// nodeSleep puts a worker's engine to sleep or wakes it.
func nodeSleep(id, verb string) {
	cfg := loadConfigOrExit()
	if _, err := adminCall(context.Background(), cfg, "POST", "/admin/v1/nodes/"+url.PathEscape(id)+"/"+verb, nil); err != nil {
		die("%s %s: %v", verb, id, err)
	}
	if verb == "resume" {
		ok(os.Stdout, "%s is awake: its model is back on the GPU", id)
		return
	}
	ok(os.Stdout, "%s sleeps: its engine gave the GPU memory back and keeps running", id)
	note(os.Stdout, "the next request for its model wakes it, or: opod node resume %s", id)
}

// statusCheck sends one real request through the router, as a client's would
// go; empty model = one a ready worker has loaded, else the leader's default.
// A managed leader's default is the catalog's, which it may not hold.
func statusCheck(cfg *config.Config, model string, asJSON bool) {
	if model == "" {
		rows, _, err := nodesFromLeader(cfg)
		if err != nil {
			die("status --check: %v", err)
		}
		model = loadedModel(rows)
	}
	body, _ := json.Marshal(map[string]string{"model": model})
	raw, err := adminCall(context.Background(), cfg, "POST", "/admin/v1/healthcheck", body)
	if err != nil {
		die("status --check: %v", err)
	}
	var r struct {
		OK        bool   `json:"ok"`
		LatencyMS int64  `json:"latency_ms"`
		Model     string `json:"model"`
		Engine    string `json:"engine"`
		Reply     string `json:"reply,omitempty"`
		Error     string `json:"error,omitempty"`
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		die("status --check: read the leader's answer: %v", err)
	}
	if asJSON {
		emitJSON(r)
		if !r.OK {
			os.Exit(1)
		}
		return
	}
	if !r.OK {
		die("%s did not answer: %s — `opod model ls` lists what is installed, `opod node ls` who can serve it", orDefaultModel(r.Model), r.Error)
	}
	ok(os.Stdout, "%s answered in %d ms (%s)", orDefaultModel(r.Model), r.LatencyMS, r.Engine)
}

// loadedModel is the first model a ready node has resident; "" = none.
func loadedModel(rows []leaderNode) string {
	for _, r := range rows {
		if r.Live == store.NodeStateReady && len(r.Placements) > 0 {
			return r.Placements[0].ModelID
		}
	}
	return ""
}

func orDefaultModel(id string) string {
	if id == "" {
		return "the default model"
	}
	return id
}

// cacheResponses prints the leader's response cache, or empties it.
func cacheResponses(args []string) {
	fs := flag.NewFlagSet("cache responses", flag.ExitOnError)
	flush := fs.Bool("flush", false, "drop cached answers: every one, or --namespace's")
	namespace := fs.String("namespace", "", "with --flush: only this namespace's answers")
	asJSON := fs.Bool("json", false, "JSON output")
	parseFlags(fs, "cache", args)
	switch {
	case fs.NArg() > 0:
		dieUsageOf("cache", "cache responses takes only flags (got %q)", fs.Arg(0))
	case *namespace != "" && !*flush:
		dieUsageOf("cache", "--namespace goes with --flush")
	}
	cfg := loadConfigOrExit()
	raw, err := adminCall(context.Background(), cfg, "GET", "/admin/v1/cache/stats", nil)
	if err != nil {
		die("cache responses: %v", err)
	}
	var out struct {
		Enabled bool         `json:"enabled"`
		Stats   *cache.Stats `json:"stats,omitempty"`
		Flushed bool         `json:"flushed,omitempty"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		die("cache responses: read the leader's answer: %v", err)
	}
	if *flush && out.Enabled {
		q := "all=1"
		if *namespace != "" {
			q = "namespace=" + url.QueryEscape(*namespace)
		}
		if _, err := adminCall(context.Background(), cfg, "DELETE", "/admin/v1/cache?"+q, nil); err != nil {
			die("cache responses --flush: %v", err)
		}
		out.Flushed = true
	}
	switch {
	case *asJSON:
		emitJSON(out)
	case !out.Enabled:
		ok(os.Stdout, "this leader keeps no response cache — nothing to show or drop")
	case out.Flushed && *namespace != "":
		ok(os.Stdout, "dropped the cached answers of namespace %s: the next request for each goes to a model", *namespace)
	case out.Flushed:
		ok(os.Stdout, "dropped every cached answer: the next request for each goes to a model")
	case out.Stats != nil:
		s := out.Stats
		fmt.Printf("%d answer(s) cached, %.1f MiB, driver %s\n", s.Entries, float64(s.BytesStored)/(1<<20), s.Driver)
		fmt.Printf("%d hit(s), %d miss(es), %d evicted since the leader started\n", s.HitsTotal, s.MissesTotal, s.EvictedTotal)
		note(os.Stdout, "drop them: opod cache responses --flush")
	}
}

// frontDoor is one gateway replica, as the leader last heard from it.
type frontDoor struct {
	Gateway   string `json:"gateway"`
	Live      bool   `json:"live"`
	LastPushS int    `json:"last_push_s"`
}

// frontDoors is GET /admin/v1/gateways; none for a leader with no doors, or
// one that does not answer the route.
func frontDoors(ctx context.Context, cfg *config.Config) []frontDoor {
	raw, err := adminCall(ctx, cfg, "GET", "/admin/v1/gateways", nil)
	if err != nil {
		return nil
	}
	var v struct {
		Gateways []frontDoor `json:"gateways"`
	}
	_ = json.Unmarshal(raw, &v)
	return v.Gateways
}

// frontDoorsLine says how many doors serve and names the silent ones.
func frontDoorsLine(doors []frontDoor) string {
	live, silent := 0, []string{}
	for _, d := range doors {
		if d.Live {
			live++
			continue
		}
		silent = append(silent, fmt.Sprintf("%s (silent %d s)", d.Gateway, d.LastPushS))
	}
	s := fmt.Sprintf("front doors: %d (%d live)", len(doors), live)
	if len(silent) > 0 {
		s += " — " + strings.Join(silent, ", ")
	}
	return s
}
