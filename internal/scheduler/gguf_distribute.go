package scheduler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/models"
	"github.com/opod-io/opod-core/internal/store"
)

// coordinatorGGUF puts a llama.cpp gang's GGUF on the coordinator's host and
// returns its path THERE — the `-m` llama-server is started with. Only the
// coordinator opens the file; the rpc-servers get their tensors from it over
// the network, so no other part gets a copy (PLAN T33.14: an 84 GB file on a
// ten-part gang was pulled to the leader and uploaded to every part).
//
//	source.type huggingface  the coordinator's host pulls it itself: the leader
//	                         when it is the host (ensureLocalGGUF), else the
//	                         worker (nodeapi.PathProcessFetch) — the cached
//	                         pull a single worker makes, so a manager's
//	                         prefetch onto that node is what it finds
//	source.type file         the file is the leader's: used where it is, or
//	                         uploaded to the coordinator's worker alone
//	                         (sha256-skipped when already there)
//	anything else            source.path as given
func (o *Orchestrator) coordinatorGGUF(ctx context.Context, entry models.Entry, coord coordinatorChoice) (string, error) {
	switch entry.Source.Type {
	case "huggingface":
		if coord.local {
			p, err := o.ensureLocalGGUF(ctx, entry)
			if err != nil {
				return "", fmt.Errorf("fetch GGUF on the leader (the coordinator's host): %w", err)
			}
			return p, nil
		}
		if entry.Source.Repo == "" || entry.Source.File == "" {
			return "", fmt.Errorf("catalog %s: source.type=huggingface requires both source.repo and source.file", entry.ID)
		}
		p, err := o.callWorkerFetch(ctx, *coord.node, entry.Source.Repo, entry.Source.File)
		if err != nil {
			return "", fmt.Errorf("fetch GGUF on coordinator %s (%s): %w", coord.node.ID, coord.node.Hostname, err)
		}
		return p, nil
	case "file":
		local, err := o.ensureLocalGGUF(ctx, entry)
		if err != nil {
			return "", fmt.Errorf("resolve GGUF on leader: %w", err)
		}
		if coord.local {
			return local, nil
		}
		sum, err := sha256File(local)
		if err != nil {
			return "", fmt.Errorf("read %s: %w", local, err)
		}
		p, err := o.ensureGGUFOnNode(ctx, *coord.node, local, filepath.Base(local), sum)
		if err != nil {
			return "", fmt.Errorf("upload GGUF to coordinator %s (%s): %w", coord.node.ID, coord.node.Hostname, err)
		}
		return p, nil
	default:
		return entry.Source.Path, nil
	}
}

// ensureGGUFOnNode returns the absolute path of the GGUF on the worker
// (reported by the worker via the X-File-Path header / upload "path" field).
func (o *Orchestrator) ensureGGUFOnNode(ctx context.Context, node store.Node, localPath, name, sum string) (string, error) {
	// Cheap probe first.
	checkURL := workerURL(node.Address) + "/v1/process/file?" + url.Values{
		"name":   {name},
		"sha256": {sum},
	}.Encode()
	req, _ := http.NewRequestWithContext(ctx, http.MethodHead, checkURL, nil)
	req.Header.Set("Authorization", "Bearer "+node.WorkerToken)
	auth.SignRequest(req, node.ID, node.WorkerToken)
	resp, err := o.HTTP.Do(req)
	if err != nil {
		return "", fmt.Errorf("file check: %w", err)
	}
	resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		o.Log.Info("gguf already on worker — skipping upload",
			"node", node.ID, "name", name, "sha256", sum[:12])
		if p := resp.Header.Get("X-File-Path"); p != "" {
			return p, nil
		}
		// Older worker that doesn't report its path — fall back to the
		// leader-local path (pre-existing behavior).
		o.Log.Warn("worker file check did not report a path — assuming leader-local layout",
			"node", node.ID, "name", name)
		return localPath, nil
	case http.StatusNotFound:
		// fall through to upload
	case http.StatusServiceUnavailable:
		return "", fmt.Errorf("worker has no models_dir configured (set storage.models_dir on the worker)")
	default:
		return "", fmt.Errorf("file check returned %s", resp.Status)
	}

	// Upload. Stream the file body to avoid loading the whole GGUF into RAM
	// just to hand it to net/http — Request.Body is an io.Reader.
	f, err := os.Open(localPath)
	if err != nil {
		return "", fmt.Errorf("open %s: %w", localPath, err)
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		// An unstat-able file can't be given a Content-Length, and the
		// upload would be ambiguous anyway — bail out.
		return "", fmt.Errorf("stat %s: %w", localPath, err)
	}

	uploadURL := workerURL(node.Address) + "/v1/process/upload?" + url.Values{
		"name":   {name},
		"sha256": {sum},
	}.Encode()
	upReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, uploadURL, f)
	upReq.Header.Set("Authorization", "Bearer "+node.WorkerToken)
	// Sign like every other worker call (file check, process start/stop) so
	// a worker running OPOD_REJECT_BEARER=1 accepts the upload. SignRequest
	// signs method/path/ts only, so it doesn't consume the streamed body.
	auth.SignRequest(upReq, node.ID, node.WorkerToken)
	upReq.Header.Set("Content-Type", "application/octet-stream")
	upReq.ContentLength = stat.Size()

	o.Log.Info("uploading gguf to worker",
		"node", node.ID, "name", name, "bytes", stat.Size(), "sha256", sum[:12])

	// Streaming a multi-GB GGUF over the overlay is a weights call, not a control
	// call: o.HTTP's 60 s 502'd it mid-upload (cancellation still flows through
	// the request ctx).
	upResp, err := o.weightsHTTP().Do(upReq)
	if err != nil {
		return "", fmt.Errorf("upload: %w", err)
	}
	defer upResp.Body.Close()
	if upResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(upResp.Body, 1024))
		return "", fmt.Errorf("upload returned %s: %s", upResp.Status, bytes.TrimSpace(body))
	}
	var upBody struct {
		Path string `json:"path"`
	}
	if err := json.NewDecoder(upResp.Body).Decode(&upBody); err != nil || upBody.Path == "" {
		// Older worker that doesn't report its path — fall back to the
		// leader-local path (pre-existing behavior).
		o.Log.Warn("worker upload response did not report a path — assuming leader-local layout",
			"node", node.ID, "name", name)
		o.Log.Info("gguf uploaded", "node", node.ID, "name", name)
		return localPath, nil
	}
	o.Log.Info("gguf uploaded", "node", node.ID, "name", name, "path", upBody.Path)
	return upBody.Path, nil
}

// sha256File mirrors agent.sha256File — duplicated here to avoid an awkward
// scheduler→agent dependency just for one helper.
func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
