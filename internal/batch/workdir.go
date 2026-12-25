package batch

// Who may use a work directory, and for what (see the package comment).
//
// The record's never-twice rule holds only if one process at a time reads and
// writes it, and only if its line numbers mean the same lines every time. So a
// run owns the directory (a kernel lock, which a killed process cannot leave
// behind) and the directory names the one input it is the record of (the
// manifest).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// ErrDirInUse is a run refused because another process is running on its work
// directory.
var ErrDirInUse = errors.New("another batch run is using this work directory")

// ErrDirMismatch is a run refused because its work directory is the record of
// a different batch.
var ErrDirMismatch = errors.New("the work directory holds the record of a different batch")

// lockPoll is how often a waiting run asks for the directory again.
const lockPoll = 200 * time.Millisecond

// lockDir takes dir for this process until the returned file is closed. A
// directory in use is waited for up to wait: a pod that replaces an evicted one
// starts while the first still drains.
func lockDir(ctx context.Context, opt Options) (*os.File, error) {
	path := filepath.Join(opt.Dir, LockFile)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return nil, fmt.Errorf("batch: work directory: %w", err)
	}
	deadline := time.Now().Add(opt.ReadyTimeout)
	for told := false; ; told = true {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			f.Close()
			return nil, fmt.Errorf("batch: lock %s: %w", path, err)
		}
		if !time.Now().Before(deadline) {
			f.Close()
			return nil, fmt.Errorf("batch: %w (%s) — wait for that run to end (--ready-timeout waits for it), or give this one its own --dir", ErrDirInUse, opt.Dir)
		}
		if !told {
			opt.Log.Info("waiting for the run that is using the work directory to end", "dir", opt.Dir, "for", opt.ReadyTimeout)
		}
		select {
		case <-ctx.Done():
			f.Close()
			return nil, ctx.Err()
		case <-time.After(lockPoll):
		}
	}
}

const manifestVersion = 1

// manifest is what a work directory is the record of.
type manifest struct {
	Version     int    `json:"version"`
	InputSHA256 string `json:"input_sha256"`
	Lines       int    `json:"lines"`
	// Source is the input's URL without its query or user info ("" = a local
	// file): a staged copy is read instead of the URL, so its checksum alone
	// could not show that a later run names another input. A presigned URL's
	// query is a credential, and new each time it is minted.
	Source   string            `json:"source,omitempty"`
	ModelMap map[string]string `json:"model_map,omitempty"`
}

// readManifest is the directory's manifest, nil when it has none.
func readManifest(dir string) (*manifest, error) {
	b, err := os.ReadFile(filepath.Join(dir, ManifestFile))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("batch: %w", err)
	}
	var m manifest
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("batch: read %s: %w", filepath.Join(dir, ManifestFile), err)
	}
	if m.Version != manifestVersion {
		return nil, fmt.Errorf("batch: %s is version %d and this opod reads version %d — finish the batch with the opod that started it, or use a new --dir", filepath.Join(dir, ManifestFile), m.Version, manifestVersion)
	}
	return &m, nil
}

// checkSource refuses a run whose input is not where the record's came from.
func (m *manifest) checkSource(source string) error {
	if m.Source == source {
		return nil
	}
	name := func(s string) string {
		if s == "" {
			return "a local file"
		}
		return s
	}
	return mismatch("its input came from %s, this run's from %s", name(m.Source), name(source))
}

// check refuses a run that differs from the one the directory records.
func (m *manifest) check(now manifest) error {
	switch {
	case m.InputSHA256 != now.InputSHA256:
		return mismatch("the input file is not the same (%d lines then, %d now)", m.Lines, now.Lines)
	case !maps.Equal(m.ModelMap, now.ModelMap):
		return mismatch("the model map was %v and is now %v", m.ModelMap, now.ModelMap)
	}
	return nil
}

func mismatch(format string, args ...any) error {
	return fmt.Errorf("batch: %w: %s — run the same batch again to resume it, or give this one its own --dir", ErrDirMismatch, fmt.Sprintf(format, args...))
}

// writeManifest writes m durably, before the first line is recorded as sent.
// A directory that already has a record and no manifest cannot say what it is
// the record of, and is refused.
func writeManifest(dir string, m manifest) error {
	for _, name := range []string{SentFile, OutputFile, ErrorFile} {
		if st, err := os.Stat(filepath.Join(dir, name)); err == nil && st.Size() > 0 {
			return mismatch("%s is there and %s is not, so nothing says which input it belongs to", name, ManifestFile)
		}
	}
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return fmt.Errorf("batch: %w", err)
	}
	return writeFileAtomic(dir, ManifestFile, func(w io.Writer) error {
		_, err := w.Write(append(b, '\n'))
		return err
	})
}

// writeFileAtomic writes dir/name through a temporary file, a rename and a sync
// of the directory: after a crash it is there whole, or not at all.
func writeFileAtomic(dir, name string, write func(io.Writer) error) error {
	tmp, err := os.CreateTemp(dir, "."+name+"-*")
	if err != nil {
		return fmt.Errorf("batch: write %s: %w", name, err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	err = write(tmp)
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), filepath.Join(dir, name))
	}
	if err != nil {
		return fmt.Errorf("batch: write %s: %w", name, err)
	}
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("batch: write %s: %w", name, err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("batch: write %s: sync the directory: %w", name, err)
	}
	return nil
}

// inputURL is opt.Input as an http(s) URL, nil when it is a local path.
func inputURL(opt Options) *url.URL {
	u, err := url.Parse(opt.Input)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return nil
	}
	return u
}

// sourceOf is what the manifest keeps of the input's URL ("" = a local file).
func sourceOf(opt Options) string {
	u := inputURL(opt)
	if u == nil {
		return ""
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
}
