#!/usr/bin/env bash
# Keel quality gate for the nested module sandbox/boxlite.
# tools/check.sh judges the root module, and ./... never enters a nested one.
# This script runs the compiled checks there, so CI and the workstation agree.
#
# It must fail on a native library that differs from the pinned digest, on code
# that vet, staticcheck or the convention checker refuses, on a failed test, and
# on a machine without a usable /dev/kvm. It must pass on a clean tree.
# The two content scans and gofmt in tools/check.sh already read these files.

set -euo pipefail

repo_root=$(git rev-parse --show-toplevel 2>/dev/null) || true
if [ -z "$repo_root" ]; then
    echo "FAIL setup: run this script from inside the keel git repository" >&2
    exit 1
fi
cd "$repo_root"

fail() {
    echo "FAIL $1: $2" >&2
    exit 1
}

# The SDK links a native library that Go does not download or verify.
# The SDK's own setup command fetches it without a digest check.
# Move these three pins together with the SDK version in go.mod.
sdk_module="github.com/boxlite-ai/boxlite/sdks/go"
sdk_version="v0.18.0"
archive="boxlite-c-${sdk_version}-linux-x64-gnu"
archive_sha256="5285b0aed4879d6e603aa86e1b976f4b1fa9bc4571452fcc87d79ac4d02da186"
library_sha256="f8bd4cc0d722b2e24fe42fdd31793512b9fcd7ea898b4068b8472a3bee68b87a"

# Keep this version equal to the pin in tools/check.sh.
staticcheck_version="v0.8.2"

# Use the Go version the module names, as tools/check.sh does for the root.
GOTOOLCHAIN="go$(awk '$1 == "go" { print $2; exit }' sandbox/boxlite/go.mod)"
export GOTOOLCHAIN

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# The convention checker lives in the root module and walks its working directory.
go build -o "$tmp/conventions" ./tools/conventions || fail "setup" "the convention checker did not build"

cd sandbox/boxlite

echo "== boxlite native library =="
found=$(go list -m -f '{{.Version}}' "$sdk_module") || fail "native library" "go.mod could not be read"
[ "$found" = "$sdk_version" ] || fail "native library" "go.mod names ${found}, and the digests here are for ${sdk_version}"
[ "$(go env GOOS)/$(go env GOARCH)" = "linux/amd64" ] || fail "native library" "this gate runs on linux/amd64 only"
go mod download || fail "native library" "the modules could not be downloaded"
sdk_dir=$(go list -m -f '{{.Dir}}' "$sdk_module")
library_ok() {
    [ -f "$sdk_dir/libboxlite.a" ] \
        && echo "${library_sha256}  $sdk_dir/libboxlite.a" | sha256sum -c --status -
}
# One run installs at a time. A partial or foreign library is replaced, not trusted.
exec 9<"$sdk_dir"
flock 9
if ! library_ok; then
    curl -fsSL --retry 3 -o "$tmp/archive.tar.gz" \
        "https://github.com/boxlite-ai/boxlite/releases/download/${sdk_version}/${archive}.tar.gz" \
        || fail "native library" "the download failed"
    echo "${archive_sha256}  $tmp/archive.tar.gz" | sha256sum -c --quiet - \
        || fail "native library" "the archive does not match its pinned digest"
    tar -xzf "$tmp/archive.tar.gz" -C "$tmp"
    # The module cache is read only, and the SDK links the library from there.
    # The rename makes the library appear whole or not at all.
    trap 'rm -f "$sdk_dir/libboxlite.a.partial"; chmod u-w "$sdk_dir"; rm -rf "$tmp"' EXIT
    chmod u+w "$sdk_dir"
    install -D -m 0644 "$tmp/$archive/include/boxlite.h" "$sdk_dir/include/boxlite.h"
    install -m 0644 "$tmp/$archive/lib/libboxlite.a" "$sdk_dir/libboxlite.a.partial"
    mv -f "$sdk_dir/libboxlite.a.partial" "$sdk_dir/libboxlite.a"
    library_ok || fail "native library" "the installed library does not match its pinned digest"
fi
flock -u 9
echo "ok"

echo "== boxlite go.mod =="
go mod tidy -diff || fail "go.mod" "go mod tidy would change the files"
echo "ok"

echo "== boxlite vet, staticcheck, conventions =="
go vet ./... || fail "vet" "go vet found problems"
go run "honnef.co/go/tools/cmd/staticcheck@${staticcheck_version}" ./... || fail "staticcheck" "staticcheck found problems"
"$tmp/conventions" || fail "conventions" "the convention breaches above must be fixed"
echo "ok"

echo "== boxlite test =="
KEEL_REQUIRE_KVM=1 go test -race -count=1 -timeout 5m ./... || fail "test" "tests failed under the race detector"
# The race detector hides the crash this test guards against.
KEEL_REQUIRE_KVM=1 go test -count=1 -timeout 2m -run '^TestFloodDoesNotCrashTheProcess$' . || fail "test" "the flood test failed in a plain build"
echo "ok"

echo "all boxlite checks passed"
