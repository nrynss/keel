#!/usr/bin/env bash
# Exercise committed release records through the real freeze/check tooling.
# The fixture permanently owns only its synthetic module and file:// remote.
set -euo pipefail

repo_root=$(git rev-parse --show-toplevel 2>/dev/null) || true
if [ -z "$repo_root" ]; then
    echo "FAIL api check test: run from inside the keel git repository" >&2
    exit 1
fi
# Release CI needs base history, unlike an ordinary pull request's depth-one
# checkout. Restrict this assertion to the release job in the actual workflow.
release_checkout=$(awk '/^  release:/,/^  release-boxlite:/' "$repo_root/.github/workflows/ci.yml")
grep -E '^[[:space:]]+fetch-depth: 0$' <<< "$release_checkout" >/dev/null || {
    echo 'FAIL api check test: release CI must check out full history' >&2
    exit 1
}

fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
repository="$fixture/repository"
git init --quiet --initial-branch main "$repository"
cd "$repository"
git config user.name 'API check test'
git config user.email 'api-check-test@invalid'
mkdir -p tools/conventions .githooks
cp "$repo_root/tools/check.sh" tools/check.sh
cp "$repo_root/tools/freeze.sh" tools/freeze.sh
cp "$repo_root/tools/conventions/main.go" tools/conventions/main.go
cp "$repo_root/go.mod" go.mod
cp "$repo_root/go.sum" go.sum
cp "$repo_root/.githooks/pre-push" .githooks/pre-push
cat > fixture.go <<'GO'
package fixture

// Answer returns the fixed answer.
func Answer() int { return 42 }
GO
cat > removed.go <<'GO'
package fixture

// Removed tests compatibility against the previous release.
func Removed() {}
GO
chmod +x tools/check.sh tools/freeze.sh .githooks/pre-push
git config core.hooksPath .githooks
git add go.mod go.sum tools .githooks/pre-push fixture.go removed.go
git commit --quiet -m 'Add the quality gates to a fixture module'
before_release=$(git rev-parse HEAD)

expect_api_failure() {
    local name=$1 want=$2
    if tools/check.sh >"$fixture/${name}.log" 2>&1; then
        cat "$fixture/${name}.log" >&2
        echo "FAIL api check test: ${name} was accepted" >&2
        exit 1
    fi
    grep -F "$want" "$fixture/${name}.log" >/dev/null || {
        cat "$fixture/${name}.log" >&2
        echo "FAIL api check test: ${name} did not fail on the intended API error" >&2
        exit 1
    }
}

# A valid committed pair must use the old main as its previous version, not
# the release commit currently at HEAD. This also verifies clean-source reads.
tools/freeze.sh v0.11.0 >"$fixture/initial-freeze.log"
git add api
git commit --quiet -m 'Release v0.11.0'
main_v011=$(git rev-parse HEAD)
git switch --quiet -c api-check-test
tools/freeze.sh v0.12.0 >"$fixture/valid-freeze.log"
git commit --quiet -m 'Release v0.12.0'
tools/check.sh >"$fixture/valid-committed.log" 2>&1 || {
    cat "$fixture/valid-committed.log" >&2
    echo 'FAIL api check test: a clean, valid committed release was rejected' >&2
    exit 1
}
grep -F 'all checks passed' "$fixture/valid-committed.log" >/dev/null

# Reproduce the original issue with the same package and release version.
git reset --hard --quiet "$main_v011"
printf 'garbage\n' >api/v0.12.0.txt
printf 'garbage\n' >api/v0.12.0.export
git add api
git commit --quiet -m 'Commit invalid release records'
expect_api_failure committed \
    'staged transcript api/v0.12.0.txt does not match the regenerated record'

# A committed export must retain compatible additions too: without them the
# next release would have an incomplete compatibility baseline. Preserve the
# genuine transcript and replace only the export after freezing an addition.
git reset --hard --quiet "$main_v011"
cat >> fixture.go <<'GO'

// Added is a compatible addition in the frozen release.
func Added() {}
GO
git add fixture.go
tools/freeze.sh v0.12.0 >"$fixture/additive-freeze.log"
git add api
git commit --quiet -m 'Freeze a release with an additive API change'
git show "$main_v011:api/v0.11.0.export" >api/v0.12.0.export
git add api/v0.12.0.export
git commit --quiet -m 'Replace the additive export with the previous export'
expect_api_failure stale-additive-export \
    'staged api/v0.12.0.export does not match the build'

# Preserve the staged check used during freezing. Reset to clean sources so
# the mixed-view guard cannot obscure the staged-record mismatch.
git reset --hard --quiet "$main_v011"
printf 'garbage\n' >api/v0.12.0.txt
printf 'garbage\n' >api/v0.12.0.export
git add api
expect_api_failure staged \
    'staged transcript api/v0.12.0.txt does not match the regenerated record'

# A local, valid release must not hide a bad pair already committed on the
# branch. Freeze supplies genuine staged bytes and therefore cannot satisfy
# this mixed-view rejection merely by supplying an invalid staged pair too.
git reset --hard --quiet "$main_v011"
printf 'garbage\n' >api/v0.10.2.txt
printf 'garbage\n' >api/v0.10.2.export
git add api
git commit --quiet -m 'Commit older invalid release records'
if tools/freeze.sh v0.12.0 >"$fixture/mixed.log" 2>&1; then
    cat "$fixture/mixed.log" >&2
    echo 'FAIL api check test: a staged release hid committed invalid records' >&2
    exit 1
fi
grep -F 'committed api/ changes cannot be combined' "$fixture/mixed.log" >/dev/null || {
    cat "$fixture/mixed.log" >&2
    echo 'FAIL api check test: the mixed state did not reach the dedicated guard' >&2
    exit 1
}

# Build committed records from HEAD, not from untracked or ignored sources.
# Restoring an ignored file from the valid frozen tree from before its recorded
# deletion must not make the old export look current again.
git reset --hard --quiet "$main_v011"
cat > extra.go <<'GO'
package fixture

// Extra was part of this release before its committed deletion.
func Extra() {}
GO
git add extra.go
tools/freeze.sh v0.12.0 >"$fixture/source-freeze.log"
git commit --quiet -m 'Commit a valid pair for source checks'
cat > untracked.go <<'GO'
package fixture

// Untracked must not affect a committed release validation.
func Untracked() {}
GO
tools/check.sh >"$fixture/untracked-source.log" 2>&1 || {
    cat "$fixture/untracked-source.log" >&2
    echo 'FAIL api check test: untracked source changed committed-tree validation' >&2
    exit 1
}
rm untracked.go
git rm --quiet extra.go
git commit --quiet -m 'Delete exported source after freezing'
git show HEAD^:extra.go >extra.go
printf '%s\n' 'extra.go' >> .git/info/exclude
expect_api_failure ignored-source \
    'staged transcript api/v0.12.0.txt does not match the regenerated record'
rm extra.go

# An untracked, ignored nested module boundary must not hide a committed package.
# Start without the separate extra-export case, then use the same HEAD to test
# export-ignore attributes. Both must expose the missing committed package.
git reset --hard --quiet "$main_v011"
tools/freeze.sh v0.12.0 >"$fixture/nested-freeze.log"
git commit --quiet -m 'Commit a clean pair before adding a package'
mkdir nested
cat > nested/nested.go <<'GO'
package nested

// NewPackage was added after the release was frozen.
func NewPackage() {}
GO
git add nested/nested.go
git commit --quiet -m 'Add a package after freezing'
cat > nested/go.mod <<'GO'
module ignored.example/nested

go 1.26.0
GO
printf '%s\n' 'nested/go.mod' >> .git/info/exclude
expect_api_failure nested-module \
    'staged transcript api/v0.12.0.txt does not match the regenerated record'
grep -F '+########## github.com/nrynss/keel/nested' "$fixture/nested-module.log" >/dev/null
rm nested/go.mod
git update-ref refs/remotes/origin/main "$main_v011"
printf 'nested export-ignore\n' > .git/info/attributes
expect_api_failure export-ignore \
    'staged transcript api/v0.12.0.txt does not match the regenerated record'
grep -F '+########## github.com/nrynss/keel/nested' "$fixture/export-ignore.log" >/dev/null

# A committed pair must also not be approved using tracked local source edits.
git reset --hard --quiet "$main_v011"
tools/freeze.sh v0.12.0 >"$fixture/tracked-source-freeze.log"
git commit --quiet -m 'Commit a valid pair for tracked source checks'
cat >> fixture.go <<'GO'

// Later is exported after this release was frozen.
func Later() {}
GO
git add fixture.go
git commit --quiet -m 'Change exported source after freezing'
git restore --source=HEAD^ -- fixture.go
expect_api_failure dirty-source \
    'committed release records need clean tracked sources'

# An ordinary branch has no added records, so it takes the cheap no-additions
# path even when main has an established release history.
git switch --quiet --force main
git switch --quiet -c ordinary-branch
printf 'No release records.\n' >fixture-note
git add fixture-note
git commit --quiet -m 'Change an ordinary file'
tools/check.sh >"$fixture/ordinary.log" 2>&1 || {
    cat "$fixture/ordinary.log" >&2
    echo 'FAIL api check test: an ordinary branch without release records failed' >&2
    exit 1
}

# Check 14 prefers the exact main supplied by pre-push. A stale tracking ref
# otherwise treats a valid, historical main release as a new ordinary-branch
# release; source legitimately changed after that release then fails validation.
cat >> fixture.go <<'GO'

// AfterRelease changes normally after v0.11.0 shipped.
func AfterRelease() {}
GO
git add fixture.go
git commit --quiet -m 'Change fixture API after the established release'
actual_main=$(git rev-parse main)
git update-ref refs/remotes/origin/main "$before_release"
if KEEL_API_MAIN="$actual_main" tools/check.sh >"$fixture/explicit-main.log" 2>&1; then
    :
else
    cat "$fixture/explicit-main.log" >&2
    echo 'FAIL api check test: explicit current main did not distinguish ordinary work' >&2
    exit 1
fi
expect_api_failure stale-tracking-main \
    'staged transcript api/v0.11.0.txt does not match the regenerated record'

# Run the actual pre-push against a synthetic file:// remote. The no-verify
# seeding push only creates this disposable fixture remote and cannot publish
# or change any real repository branch.
git init --quiet --bare "$fixture/upstream"
git remote add origin "$fixture/upstream"
git switch --quiet main
git push --no-verify --quiet --set-upstream origin main
git -C "$fixture/upstream" fetch --quiet "$repository" main:main
git update-ref refs/remotes/origin/main "$before_release"
git switch --quiet ordinary-branch
zero=0000000000000000000000000000000000000000
head=$(git rev-parse HEAD)
if printf 'refs/heads/main %s refs/heads/%s %s\n' "$head" api-check-test "$zero" \
        | .githooks/pre-push origin "$fixture/upstream" >"$fixture/pre-push.log" 2>&1; then
    grep -F 'all checks passed' "$fixture/pre-push.log" >/dev/null
else
    cat "$fixture/pre-push.log" >&2
    echo 'FAIL api check test: pre-push with actual remote main rejected ordinary work' >&2
    exit 1
fi

# Compatibility against the previous release must also use committed sources.
# Record the removal of an export as a patch deliberately, then restore its old
# source only as an ignored file. That file must not conceal the breaking bump.
git switch --quiet --force -c previous-apidiff main
# Isolate compatibility testing from the earlier stale-tracking-ref case.
git update-ref refs/remotes/origin/main "$actual_main"
git rm --quiet removed.go
if tools/freeze.sh v0.11.1 >"$fixture/previous-apidiff-freeze.log" 2>&1; then
    echo 'FAIL api check test: fixture freeze unexpectedly allowed an incompatible patch' >&2
    exit 1
fi
grep -F 'v0.11.1 breaks the surface v0.11.0 shipped' "$fixture/previous-apidiff-freeze.log" >/dev/null || {
    cat "$fixture/previous-apidiff-freeze.log" >&2
    echo 'FAIL api check test: fixture could not produce the intended breaking pair' >&2
    exit 1
}
git add api
git commit --quiet -m 'Commit breaking pair to test past-release comparison'
git show "$main_v011:removed.go" >removed.go
printf '%s\n' 'removed.go' >> .git/info/exclude
expect_api_failure previous-apidiff \
    'v0.11.1 breaks the surface v0.11.0 shipped'
head=$(git rev-parse HEAD)
if printf 'refs/heads/main %s refs/heads/previous-apidiff %s\n' "$head" "$zero" \
        | .githooks/pre-push origin "$fixture/upstream" >"$fixture/previous-apidiff-pre-push.log" 2>&1; then
    cat "$fixture/previous-apidiff-pre-push.log" >&2
    echo 'FAIL api check test: pre-push hid a breaking change behind ignored source' >&2
    exit 1
fi
grep -F 'v0.11.1 breaks the surface v0.11.0 shipped' "$fixture/previous-apidiff-pre-push.log" >/dev/null || {
    cat "$fixture/previous-apidiff-pre-push.log" >&2
    echo 'FAIL api check test: pre-push stopped before previous-release compatibility' >&2
    exit 1
}

echo 'api check tests passed'
