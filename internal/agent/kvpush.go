package agent

// Prefix-cache batches on their own call (feature "kv_block_stream", ADR-130).
//
// The heartbeat carried each batch, so every router heard of a cached block up
// to one heartbeat (5 s) late, and a burst of one new prompt reached every
// worker before any router knew which one held it. The worker now sends a
// batch as it forms, at most every kvPushEvery and only when something
// changed. A leader without the route (404) gets the batches on the heartbeat
// as before; the worker asks again every kvPushProbeEvery.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/opod-io/opod-core/pkg/nodeapi"
)

const (
	kvPushEvery      = 100 * time.Millisecond
	kvPushProbeEvery = time.Minute
	kvPushRetryAfter = time.Second // after a failed batch, so a leader that is down is not asked ten times a second
)

// pushBlocks runs until ctx ends. It drains the translator only while the
// leader takes the route (blocksPushed); otherwise the heartbeat drains it.
func (a *Agent) pushBlocks(ctx context.Context) {
	if a.Blocks == nil {
		return
	}
	t := time.NewTicker(kvPushEvery)
	defer t.Stop()
	var probeAt, retryAt time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			if !a.blocksPushed.Load() {
				if now.Before(probeAt) {
					continue
				}
				probeAt = now.Add(kvPushProbeEvery)
				if code, err := a.postBlocks(ctx, nil); err == nil {
					a.blocksPushed.Store(true)
					a.Log.Info("prefix-cache batches go on their own call now", "leader", a.LeaderURL)
				} else if !routeMissing(code) {
					a.Log.Debug("kv-blocks probe failed; batches stay on the heartbeat", "err", err)
				}
				continue
			}
			if now.Before(retryAt) {
				continue
			}
			kb := a.Blocks.Drain()
			if kb == nil {
				continue
			}
			code, err := a.postBlocks(ctx, kb)
			if err == nil {
				continue
			}
			// The batch did not land whole: whatever the reason, the next one
			// states everything held (the leader's 409 asks exactly that).
			a.Blocks.Resync()
			retryAt = now.Add(kvPushRetryAfter)
			if routeMissing(code) {
				a.blocksPushed.Store(false) // a leader without the route: back to the heartbeat
				probeAt = now.Add(kvPushProbeEvery)
				a.Log.Info("the leader has no kv-blocks route; batches go on the heartbeat", "leader", a.LeaderURL)
			} else if code != http.StatusConflict {
				a.Log.Debug("kv-blocks batch failed; the next one is a full statement", "err", err)
			}
		}
	}
}

func (a *Agent) postBlocks(ctx context.Context, kb *nodeapi.KVBlocks) (int, error) {
	body, err := json.Marshal(nodeapi.KVBlocksReport{ID: a.NodeID, BootID: a.BootID, KVBlocks: kb})
	if err != nil {
		return 0, err
	}
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	code, err := a.post(pctx, nodeapi.PathKVBlocks, body)
	if err == nil && code/100 != 2 {
		err = errors.New(nodeapi.PathKVBlocks + ": " + http.StatusText(code))
	}
	return code, err
}

// routeMissing: the leader does not serve the route at all (an older core).
// The route itself never answers 404 (an unknown worker is a 409), so a 404
// is the router's; 405 is its answer to a path it knows for another method.
func routeMissing(code int) bool {
	return code == http.StatusNotFound || code == http.StatusMethodNotAllowed
}
