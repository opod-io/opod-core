package images

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// worker-tt/start-engine.sh, run with stand-ins for the vendor's Python and for
// the two tools that need root. It must hand the spec and the weights over under
// both the old and the new variable names, key the converted-weights cache by the
// tt-metal build, and turn a SIGTERM into a clean engine stop that it waits for:
// an engine Kubernetes has to SIGKILL can leave the chip hung.
func TestTenstorrentEngineStartsAndStopsCleanly(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash")
	}
	for _, tc := range []struct{ name, server, wantArgs string }{
		{"a base that insists on the device", "parser.add_argument('--tt-device', required=True)", "run_vllm_api_server.py --tt-device p150"},
		{"an older base", "# no such flag", "run_vllm_api_server.py"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			write := func(name, body string) string {
				p := filepath.Join(dir, name)
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
					t.Fatal(err)
				}
				return p
			}
			write("bin/chown", "#!/bin/sh\nexit 0\n")
			write("bin/setpriv", "#!/bin/sh\nshift 5\nexec \"$@\"\n") // --reuid U --regid U --init-groups
			write("bin/python", `#!/bin/bash
if [ "$1" = -c ]; then echo p150; exit 0; fi
{ echo "args=$*"; echo "spec=$RUNTIME_MODEL_SPEC_JSON_PATH"; echo "weights=$MODEL_WEIGHTS_DIR"; echo "cache=$TT_CACHE_PATH"; } > "$OUT/env"
trap 'sleep 0.3; : > "$OUT/stopped"; exit 0' TERM
: > "$OUT/up"
while :; do sleep 0.05; done
`)
			write("venv/bin/activate", "")
			write("home/app/src/run_vllm_api_server.py", tc.server)
			spec := write("spec.json", `{"device_type":"P150"}`)

			cmd := exec.Command(bash, "worker-tt/start-engine.sh")
			cmd.Env = []string{
				"PATH=" + filepath.Join(dir, "bin") + ":" + os.Getenv("PATH"), "OUT=" + dir,
				"TT_ENGINE_HOME=" + filepath.Join(dir, "home"), "PYTHON_ENV_DIR=" + filepath.Join(dir, "venv"),
				"TT_MODEL_SPEC_JSON_PATH=" + spec, "MODEL_WEIGHTS_PATH=/weights", "TT_METAL_COMMIT_SHA_OR_TAG=abc123",
				"CACHE_ROOT=" + filepath.Join(dir, "cache"), "TT_CACHE_PATH=" + filepath.Join(dir, "cache", "m"),
			}
			var log strings.Builder
			cmd.Stdout, cmd.Stderr = &log, &log
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cmd.Process.Kill() })
			for i := 0; ; i++ {
				if _, err := os.Stat(filepath.Join(dir, "up")); err == nil {
					break
				}
				if i > 200 {
					t.Fatalf("the engine never started: %s", log.String())
				}
				time.Sleep(50 * time.Millisecond)
			}
			got, err := os.ReadFile(filepath.Join(dir, "env"))
			if err != nil {
				t.Fatal(err)
			}
			want := "args=" + tc.wantArgs + "\nspec=" + spec + "\nweights=/weights\ncache=" + filepath.Join(dir, "cache", "m", "abc123") + "\n"
			if string(got) != want {
				t.Errorf("the engine saw\n%swant\n%s", got, want)
			}
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			if err := cmd.Wait(); err != nil {
				t.Errorf("a clean stop exits 0: %v: %s", err, log.String())
			}
			if _, err := os.Stat(filepath.Join(dir, "stopped")); err != nil {
				t.Error("the script returned before the engine had stopped")
			}
		})
	}
}
