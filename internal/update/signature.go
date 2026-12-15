package update

// The release's signature (PLAN T10.33).
//
// A checksum fetched from the same release as the archive proves the download
// was not corrupted; it does not prove who published it — whoever can replace
// the archive can replace checksums.txt beside it. From the first release after
// LastUnsigned the release workflow signs checksums.txt keyless with cosign
// (.goreleaser.yaml `signs`): the Sigstore bundle binds it to this repository's
// release workflow through GitHub's OIDC identity, so there is no key to lose.
//
// cosign is not a dependency of opod. When it is on PATH the updater checks the
// bundle and refuses a release whose signature is missing or does not verify;
// without it the updater installs on the checksum, as before, and says how to
// check the signature by hand. installer/install.sh holds the same rule and the
// same three values — a change here is a change there.

import (
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
)

// LastUnsigned is the newest release published without a signature. A newer
// release with no bundle is refused when cosign can check it: a missing
// signature on a signed line is what removing it to pass a tampered file
// would look like.
const LastUnsigned = "v0.4.8"

// SignerIdentity is the certificate identity a release signature must carry:
// this repository's release workflow, run for a tag (or by dispatch on main,
// which re-releases an existing tag).
const SignerIdentity = `^https://github\.com/opod-io/opod-core/\.github/workflows/release\.yml@refs/(tags/v[0-9].*|heads/main)$`

// SignerIssuer is the OIDC issuer of that identity.
const SignerIssuer = "https://token.actions.githubusercontent.com"

// bundleName is the Sigstore bundle published beside checksums.txt.
const bundleName = "checksums.txt.sigstore.json"

// lookCosign finds cosign; a variable so tests can point it at a stand-in.
var lookCosign = func() (string, bool) {
	p, err := exec.LookPath("cosign")
	return p, err == nil
}

// signed says whether version was released with a signature.
func signed(version string) bool {
	v, ok := ParseVersion(version)
	last, _ := ParseVersion(LastUnsigned)
	if !ok {
		return true // a version we cannot read is held to the stricter rule
	}
	return Compare(v, last) > 0
}

// verifySignature checks checksums.txt (sumPath) against the release's bundle
// when cosign is on PATH and the release is signed. It downloads the bundle
// from base into dir.
func verifySignature(base, version, sumPath, dir string, report func(format string, a ...any)) error {
	cosign, ok := lookCosign()
	if !ok {
		report("signature not checked: cosign is not installed (to check it by hand: %s)", VerifyCommand(version))
		return nil
	}
	if !signed(version) {
		report("%s was released before signatures (newer than %s are signed): checked by its checksum only", version, LastUnsigned)
		return nil
	}
	bundle := filepath.Join(dir, bundleName)
	if err := download(base+"/"+bundleName, bundle); err != nil {
		return fmt.Errorf("the signature of %s's checksums.txt could not be read (%w) — refusing to install: every release after %s is signed", version, err, LastUnsigned)
	}
	// --new-bundle-format: the release writes the standard Sigstore bundle;
	// cosign v2.4 to v2.6 read it only with the flag, v3 with or without.
	out, err := exec.Command(cosign, "verify-blob", "--new-bundle-format", "--bundle", bundle,
		"--certificate-identity-regexp", SignerIdentity,
		"--certificate-oidc-issuer", SignerIssuer, sumPath).CombinedOutput()
	if err != nil {
		return fmt.Errorf("signature check FAILED for %s's checksums.txt — refusing to install: %s", version, strings.TrimSpace(string(out)))
	}
	report("signature verified (cosign: %s's release workflow)", Repo)
	return nil
}

// VerifyCommand is how a person checks a release's signature by hand, with
// checksums.txt and its bundle downloaded beside each other.
func VerifyCommand(version string) string {
	return fmt.Sprintf("download checksums.txt and %s from %s/releases/tag/%s, then: cosign verify-blob --new-bundle-format --bundle %s --certificate-identity-regexp '%s' --certificate-oidc-issuer %s checksums.txt",
		bundleName, RepoURL, version, bundleName, SignerIdentity, SignerIssuer)
}
