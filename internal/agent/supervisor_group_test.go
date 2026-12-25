//go:build unix

package agent

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// When a process's context ends — a failed health probe, a stop — the kill
// reaches the process's whole group: an engine's own children (vLLM's Ray
// workers) must not outlive it holding the card (T22.4). The default kill
// reached only the direct child.
func TestAProcessContextEndKillsItsChildrenToo(t *testing.T) {
	dir := t.TempDir()
	pidfile := filepath.Join(dir, "child.pid")
	sup := NewSupervisor(slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer sup.StopAll()
	if _, err := sup.Start(context.Background(), ProcessSpec{ID: "engine", Command: "/bin/sh",
		Args: []string{"-c", "sleep 300 & echo $! > " + pidfile + "; wait"}}); err != nil {
		t.Fatal(err)
	}
	child := forkedChild(t, pidfile)
	sup.mu.RLock()
	p := sup.procs["engine"]
	sup.mu.RUnlock()
	p.mu.Lock()
	cancel := p.cancel
	p.mu.Unlock()
	cancel() // what a failed health probe does (markFailed)
	waitGone(t, child)
}

// When the engine's own process dies — an out-of-memory kill, a crash — its
// children go with it, before the restart: vLLM's EngineCore outlived a killed
// API server holding the card, and every restart failed for want of memory.
func TestACrashedProcessLeavesNoChildren(t *testing.T) {
	pidfile := filepath.Join(t.TempDir(), "child.pid")
	sup := NewSupervisor(slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer sup.StopAll()
	info, err := sup.Start(context.Background(), ProcessSpec{ID: "engine", Command: "/bin/sh",
		Args: []string{"-c", "sleep 300 & echo $! > " + pidfile + "; wait"}})
	if err != nil {
		t.Fatal(err)
	}
	child := forkedChild(t, pidfile)
	t.Cleanup(func() { _ = syscall.Kill(child, syscall.SIGKILL) })
	if err := syscall.Kill(info.PID, syscall.SIGKILL); err != nil { // the engine only, not its group
		t.Fatal(err)
	}
	waitGone(t, child)
}

func forkedChild(t *testing.T, pidfile string) int {
	t.Helper()
	for i := 0; i < 200; i++ {
		if b, err := os.ReadFile(pidfile); err == nil {
			if pid, _ := strconv.Atoi(strings.TrimSpace(string(b))); pid != 0 {
				return pid
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the engine never forked its child")
	return 0
}

func waitGone(t *testing.T, child int) {
	t.Helper()
	for i := 0; i < 500; i++ {
		if syscall.Kill(child, 0) != nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the engine's child %d outlived the engine", child)
}
