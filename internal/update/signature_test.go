package update

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// noCosign makes the updater see no cosign on PATH for one test.
func noCosign(t *testing.T) {
	t.Helper()
	old := lookCosign
	lookCosign = func() (string, bool) { return "", false }
	t.Cleanup(func() { lookCosign = old })
}

// fakeCosign stands in for cosign for one test. Its "bundle" is a copy of the
// blob it signs: verify-blob passes only when the bundle matches exactly the
// checksums.txt it is given, the property a real bundle has. Like cosign v2.4
// to v2.6 reading the standard bundle the release writes, it refuses one read
// without --new-bundle-format.
func fakeCosign(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	script := `#!/bin/sh
[ "$1" = verify-blob ] || { echo "unexpected: $*" >&2; exit 2; }
case " $* " in *" --new-bundle-format "*) ;; *) echo "Error: bundle does not contain cert for verification, please provide public key" >&2; exit 1 ;; esac
while [ $# -gt 1 ]; do [ "$1" = --bundle ] && b=$2; shift; done
cmp -s "$b" "$1" && exit 0
echo "Error: none of the expected identities matched what was in the certificate" >&2
exit 1
`
	p := filepath.Join(dir, "cosign")
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	old := lookCosign
	lookCosign = func() (string, bool) { return p, true }
	t.Cleanup(func() { lookCosign = old })
}

// signs is the fake bundle of a release's checksums.txt.
func signs(sums []byte) []byte { return sums }

// installWith runs installFrom against a fake release of version and returns
// the error, the progress lines and what the target holds afterwards.
func installWith(t *testing.T, version string, bundle func(sums []byte) []byte) (lines, installed string, err error) {
	t.Helper()
	srv := fakeSignedRelease(t, "linux-amd64", true, bundle)
	defer srv.Close()
	target := filepath.Join(t.TempDir(), "opod")
	if err := os.WriteFile(target, []byte("old"), 0o755); err != nil {
		t.Fatal(err)
	}
	var progress []string
	err = installFrom(srv.URL+"/"+version, version, "linux-amd64", target, func(f string, a ...any) { progress = append(progress, fmt.Sprintf(f, a...)) })
	b, _ := os.ReadFile(target)
	return strings.Join(progress, "\n"), string(b), err
}

func TestASignedReleaseInstallsWhenItsSignatureVerifies(t *testing.T) {
	fakeCosign(t)
	lines, got, err := installWith(t, "v9.9.9", signs)
	if err != nil {
		t.Fatalf("a good signature: %v", err)
	}
	if !strings.Contains(got, "echo new") || !strings.Contains(lines, "signature verified") {
		t.Fatalf("installed=%q progress=%s", got, lines)
	}
}

func TestASignatureThatDoesNotMatchIsRefused(t *testing.T) {
	fakeCosign(t)
	// The bundle signs some other checksums.txt: what replacing the archive and
	// its checksum line, but not the signature, looks like.
	_, got, err := installWith(t, "v9.9.9", func([]byte) []byte { return []byte("another checksums.txt\n") })
	if err == nil || !strings.Contains(err.Error(), "signature check FAILED") || !strings.Contains(err.Error(), "expected identities") {
		t.Fatalf("a bad signature must be refused with cosign's reason: %v", err)
	}
	if got != "old" {
		t.Fatalf("the installed binary changed: %q", got)
	}
}

func TestASignedLineReleaseWithNoSignatureIsRefused(t *testing.T) {
	fakeCosign(t)
	_, got, err := installWith(t, "v9.9.9", nil)
	if err == nil || !strings.Contains(err.Error(), "could not be read") {
		t.Fatalf("a release after %s with no bundle must be refused: %v", LastUnsigned, err)
	}
	if got != "old" {
		t.Fatalf("the installed binary changed: %q", got)
	}
}

func TestAReleaseFromBeforeSignaturesInstallsOnItsChecksum(t *testing.T) {
	fakeCosign(t)
	lines, got, err := installWith(t, LastUnsigned, nil)
	if err != nil || !strings.Contains(got, "echo new") || !strings.Contains(lines, "released before signatures") {
		t.Fatalf("%s carries no signature and installs on its checksum: err=%v progress=%s", LastUnsigned, err, lines)
	}
}

func TestOnlyReleasesAfterTheLastUnsignedAreSigned(t *testing.T) {
	for v, want := range map[string]bool{"v0.4.7": false, "v0.4.8": false, "v0.4.9": true, "v0.5.0": true, "v0.4.9-rc1": true, "dev-1a2b3c": true} {
		if got := signed(v); got != want {
			t.Errorf("signed(%s) = %v, want %v", v, got, want)
		}
	}
}
