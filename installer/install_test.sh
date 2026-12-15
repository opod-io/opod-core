#!/usr/bin/env bash
# install_test.sh — the installer's checks, against a fake release (T10.33).
#
# curl and cosign are stand-ins on PATH: curl serves files from a fixture
# directory by name, and cosign's "bundle" is a copy of the checksums.txt it
# signs, so verify-blob passes only for exactly that file — the property a real
# bundle has. What is tested is install.sh's rule, not cosign:
#
#   - a signed release with a good signature installs;
#   - a tampered archive, a bad signature, or a missing signature is refused,
#     and nothing is installed;
#   - a release from before signatures installs on its checksum;
#   - without cosign it installs on the checksum and says how to check by hand.
#
# Run: bash installer/install_test.sh   (CI runs it on ubuntu, bash 5)
set -uo pipefail
cd "$(dirname "$0")/.." || exit 2

fails=0
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64)  platform=linux-amd64 ;;
  Linux-aarch64|Linux-arm64) platform=linux-arm64 ;;
  Darwin-x86_64) platform=darwin-amd64 ;;
  Darwin-arm64)  platform=darwin-arm64 ;;
  *) echo "install_test.sh: no release platform for $(uname -s)-$(uname -m)" >&2; exit 2 ;;
esac

# The fake curl: `curl -fsSL URL -o DEST` copies $FIXTURE/<basename of URL>,
# and fails like curl -f when the file is not there.
mkdir -p "$work/bin"
cat > "$work/bin/curl" <<'EOF'
#!/bin/sh
dest=""; url=""
while [ $# -gt 0 ]; do
  case "$1" in -o) dest=$2; shift 2 ;; -*) shift ;; *) url=$1; shift ;; esac
done
src="$FIXTURE/$(basename "$url")"
[ -f "$src" ] || { echo "curl: (22) The requested URL returned error: 404" >&2; exit 22; }
if [ -n "$dest" ]; then cp "$src" "$dest"; else cat "$src"; fi
EOF
cat > "$work/cosign" <<'EOF'
#!/bin/sh
[ "$1" = verify-blob ] || { echo "unexpected: $*" >&2; exit 2; }
case " $* " in *" --new-bundle-format "*) ;; *) echo "Error: bundle does not contain cert for verification, please provide public key" >&2; exit 1 ;; esac
while [ $# -gt 1 ]; do [ "$1" = --bundle ] && b=$2; shift; done
cmp -s "$b" "$1" && exit 0
echo "Error: none of the expected identities matched what was in the certificate" >&2
exit 1
EOF
chmod +x "$work/bin/curl" "$work/cosign"

sha() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | awk '{print $1}'; }

# release VERSION: a fixture directory for one release, signed.
release() {
  local dir="$work/rel-$1-$RANDOM"
  mkdir -p "$dir/pkg"
  printf '#!/bin/sh\necho "opod %s"\n' "$1" > "$dir/pkg/opod"
  chmod +x "$dir/pkg/opod"
  tar -czf "$dir/opod-$platform.tar.gz" -C "$dir/pkg" opod
  echo "$(sha "$dir/opod-$platform.tar.gz")  opod-$platform.tar.gz" > "$dir/checksums.txt"
  cp "$dir/checksums.txt" "$dir/checksums.txt.sigstore.json"
  echo "$dir"
}

# run NAME FIXTURE VERSION WITH_COSIGN: runs the installer, keeps its output.
run() {
  local name=$1 fixture=$2 version=$3 cosign=$4 path="$work/bin:/usr/bin:/bin"
  if [ "$cosign" = 1 ]; then path="$work:$path"; fi
  out="$work/$name.out"; dest="$work/$name-dest"; mkdir -p "$dest"
  FIXTURE=$fixture PATH="$path" NO_COLOR=1 sh installer/install.sh \
    --version "$version" --install-dir "$dest" --no-engine >"$out" 2>&1
  rc=$?
}
pass() { printf 'ok   %s\n' "$1"; }
fail() { printf 'FAIL %s\n' "$1"; sed 's/^/     /' "$out"; fails=$((fails + 1)); }
has() { grep -q -- "$1" "$out"; }

r=$(release v0.5.0)
run good "$r" v0.5.0 1
if [ $rc = 0 ] && [ -x "$dest/opod" ] && has "signature verified"; then pass "a good signature installs"; else fail "a good signature installs"; fi

r=$(release v0.5.0); printf 'tampered' >> "$r/opod-$platform.tar.gz"
run tampered "$r" v0.5.0 1
if [ $rc != 0 ] && [ ! -e "$dest/opod" ] && has "checksum MISMATCH"; then pass "a tampered archive is refused"; else fail "a tampered archive is refused"; fi

r=$(release v0.5.0); echo "a different checksums.txt" > "$r/checksums.txt.sigstore.json"
run badsig "$r" v0.5.0 1
if [ $rc != 0 ] && [ ! -e "$dest/opod" ] && has "signature check FAILED" && has "expected identities"; then pass "a bad signature is refused, with cosign's reason"; else fail "a bad signature is refused, with cosign's reason"; fi

r=$(release v0.5.0); rm "$r/checksums.txt.sigstore.json"
run nosig "$r" v0.5.0 1
if [ $rc != 0 ] && [ ! -e "$dest/opod" ] && has "could not be fetched"; then pass "a signed-line release with no signature is refused"; else fail "a signed-line release with no signature is refused"; fi

r=$(release v0.4.8); rm "$r/checksums.txt.sigstore.json"
run old "$r" v0.4.8 1
if [ $rc = 0 ] && [ -x "$dest/opod" ] && has "released before signatures"; then pass "a release from before signatures installs on its checksum"; else fail "a release from before signatures installs on its checksum"; fi

r=$(release v0.5.0)
run nocosign "$r" v0.5.0 0
if [ $rc = 0 ] && [ -x "$dest/opod" ] && has "cosign is not installed" && [ "$(grep -c 'cosign is not installed' "$out")" = 1 ]; then pass "no cosign installs, with one line on how to check"; else fail "no cosign installs, with one line on how to check"; fi

if [ $fails -gt 0 ]; then echo "install_test.sh: $fails failed"; exit 1; fi
echo "install_test.sh: all passed"
