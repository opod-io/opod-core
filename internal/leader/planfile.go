package leader

// Plan as a watched file (§13 item 2, v1): in managed mode the executor
// mounts the endpoint's plan at /etc/opod/plan.json (a ConfigMap the
// kubelet syncs in place), and the leader watches it — no restart, no
// call from the manager. What the leader takes from it today:
//
//   - its ONE model identity (§13 item 8 / D5): gateway requests for any
//     other model are refused with a pointer to what this endpoint serves;
//   - the plan revision, surfaced on /loadz so operators and rollouts can
//     see which revision a leader actually observes;
//   - the ADAPTER NAMES the plan declares (R15.15). "<model>:<name>" used to
//     pass on its shape alone, so a typo reached the router, found no
//     placement and came back as a routing failure. The plan knows the set, so
//     an unknown suffix is refused here by name, listing what does exist;
//   - the GANGS it declares, so the leader can form one that is entirely
//     absent without being asked (planheal.go, §13 item 3). The shape was in
//     this file all along and was read past;
//   - the endpoint's CONTEXT from its workload block (T23.11): the longest
//     request a worker must hold (maxContext, else inputTokens +
//     outputTokens — the control plane's Workload.Context). Admission divides
//     each engine's KV pool by it and queues at the smaller of that and the
//     engine's slots (admission_slots.go). No workload, no KV bound.
//
// SQLite stays the rebuildable cache; auth.yaml is the next file (TARGET).

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"sync"
	"time"
)

const defaultPlanPath = "/etc/opod/plan.json"

type planFileState struct {
	mu        sync.RWMutex
	revision  int
	modelID   string
	adapters  []string   // names the plan declares; empty = the plan states none
	gangs     []planGang // the gangs the plan declares (planheal.go)
	present   bool
	zeroFloor bool // autoscale floor 0: all workers parked is a HEALTHY state
	context   int  // the workload's longest request in tokens; 0 = the plan states none
}

// endpointContext is the longest request the plan's workload says a worker
// must hold, in tokens; 0 when it states none.
func (p *planFileState) endpointContext() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.context
}

func (p *planFileState) get() (int, string) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.revision, p.modelID
}

// adapterNames is the LoRA set the plan declares, copied out under the lock.
func (p *planFileState) adapterNames() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return append([]string(nil), p.adapters...)
}

// sleepsByDesign reports a mounted plan with autoscale floor 0 — zero
// serving capacity is then deliberate, not degraded.
func (p *planFileState) sleepsByDesign() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.present && p.zeroFloor
}

// StartPlanWatcher polls the plan file for changes. No file → no-op
// (standalone `opod up` has no plan and no restrictions).
func (s *Server) StartPlanWatcher(ctx context.Context) {
	path := s.cfg.Env.PlanFile
	if path == "" {
		path = defaultPlanPath
	}
	if _, err := os.Stat(path); err != nil {
		return
	}
	var lastMod time.Time
	load := func() {
		st, err := os.Stat(path)
		if err != nil || !st.ModTime().After(lastMod) {
			return
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return
		}
		var doc struct {
			Revision int `json:"revision"`
			Model    struct {
				ID string `json:"id"`
			} `json:"model"`
			Autoscale struct {
				Floor int `json:"floor"`
				Max   int `json:"max"`
			} `json:"autoscale"`
			Adapters []struct {
				Name string `json:"name"`
			} `json:"adapters"`
			// Workload is the traffic the operator expects (the manager's
			// plan.workload); only the context it implies is read.
			Workload struct {
				InputTokens  int `json:"inputTokens"`
				OutputTokens int `json:"outputTokens"`
				MaxContext   int `json:"maxContext"`
			} `json:"workload"`
			ShardGroups []struct {
				ID string `json:"id"`
				// Head is the node the plan puts the coordinator on; the part
				// on it is the gang's head, else the first part (the
				// manager's rule). A part's node also places a worker that
				// states only the node it runs on (OPOD_GANG_PART "<gang>/@<node>").
				Head  string `json:"head"`
				Parts []struct {
					Node string `json:"node"`
				} `json:"parts"`
				Parallelism struct {
					Tensor   int `json:"tensor"`
					Pipeline int `json:"pipeline"`
					// Expert: a heal re-forms an expert gang as one, never as
					// the tensor/pipeline gang its degrees would otherwise read as.
					Expert bool `json:"expert"`
				} `json:"parallelism"`
				DevicesPerPart int `json:"devicesPerPart"`
				// Flags are the gang's engine knobs (the manager's plan carries
				// them as shardGroups[].flags); a heal that re-forms the gang
				// passes them to its coordinator like the create did (T14.26).
				// Without this a leader restart formed the gang bare — no -c,
				// no tensor split — whatever the plan said.
				Flags map[string]string `json:"flags"`
				// Parked: the manager scaled the gang to zero on purpose — an
				// autoscaler at rest, or a gang the heal gave up on (T22.4).
				// It is not a gang to form.
				Parked bool `json:"parked"`
			} `json:"shardGroups"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			s.log.Warn("plan file unreadable — keeping last good plan", "path", path, "err", err)
			return
		}
		lastMod = st.ModTime()
		s.plan.mu.Lock()
		changed := s.plan.revision != doc.Revision || s.plan.modelID != doc.Model.ID
		names := make([]string, 0, len(doc.Adapters))
		for _, a := range doc.Adapters {
			if a.Name != "" {
				names = append(names, a.Name)
			}
		}
		gangs := make([]planGang, 0, len(doc.ShardGroups))
		for _, g := range doc.ShardGroups {
			if len(g.Parts) == 0 || g.Parked {
				continue // a gang with no parts, or parked, is not a gang to form
			}
			head := -1
			nodes := make([]string, len(g.Parts))
			for i, part := range g.Parts {
				nodes[i] = part.Node
				if head < 0 && g.Head != "" && part.Node == g.Head {
					head = i
				}
			}
			gangs = append(gangs, planGang{ID: g.ID, Parts: len(g.Parts), Head: max(head, 0), Nodes: nodes,
				TP: g.Parallelism.Tensor, PP: g.Parallelism.Pipeline, Devices: g.DevicesPerPart, Flags: g.Flags, Expert: g.Parallelism.Expert})
		}
		s.plan.revision, s.plan.modelID, s.plan.adapters, s.plan.gangs = doc.Revision, doc.Model.ID, names, gangs
		s.plan.present = true
		s.plan.zeroFloor = doc.Autoscale.Max > 0 && doc.Autoscale.Floor == 0
		context := doc.Workload.MaxContext
		if context <= 0 {
			context = doc.Workload.InputTokens + doc.Workload.OutputTokens
		}
		contextChanged := s.plan.context != max(context, 0)
		s.plan.context = max(context, 0)
		s.plan.mu.Unlock()
		if contextChanged {
			s.capacityChanged() // the KV bound of every pool moves with it (T23.11)
		}
		if changed {
			s.log.Info("plan file applied", "revision", doc.Revision, "model", doc.Model.ID)
			s.logEvent("plan.updated", doc.Model.ID, map[string]any{"revision": doc.Revision})
		}
	}
	load()
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				load()
			}
		}
	}()
}

// planAllowsModel enforces one model identity per leader when a plan file
// is present: the plan's catalog id, or any engine-native alias of it,
// passes; everything else is refused.
func (s *Server) planAllowsModel(model string) (string, bool) {
	_, planModel := s.plan.get()
	if planModel == "" {
		return "", true // no plan file — unrestricted (standalone mode)
	}
	if model == planModel || s.catalogIDForNative(model) == planModel {
		return planModel, true
	}
	// A LoRA adapter is a variant of the one identity (feature "lora"):
	// "<model>:<adapter>" is served by the workers holding the base. The plan
	// names the set, so a suffix it does not name is refused HERE — before the
	// router turns a typo into "no placement for this model".
	if strings.HasPrefix(model, planModel+":") && len(model) > len(planModel)+1 {
		want := model[len(planModel)+1:]
		names := s.plan.adapterNames()
		if len(names) == 0 {
			// The plan declares no adapters. It may still be an older plan
			// document that never carried the field, so this is not the place
			// to refuse: the worker that holds the adapter answers, or the
			// router says it has no placement.
			return planModel, true
		}
		for _, n := range names {
			if n == want {
				return planModel, true
			}
		}
		return planModel + " with adapters " + strings.Join(names, ", "), false
	}
	return planModel, false
}
