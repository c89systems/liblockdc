#!/usr/bin/env bash
set -euo pipefail

root=$1
build_dir=$2
mkdir -p "$build_dir"
scratch=$(mktemp -d "$build_dir/release-identity.XXXXXX")
trap 'rm -rf -- "$scratch"' EXIT

unset LOCKDC_VERSION_OVERRIDE LOCKDC_VERSION_SOURCE_DIR
unset LOCKDC_RELEASE_DRY_RUN LOCKDC_LIFECYCLE_VERSION_CONTRACT_DRY_RUN
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
export LOCKDC_TIMING_DIR="$scratch/timings" LOCKDC_TEST_RELEASE_STEPS="$scratch/steps"
export LOCKDC_TEST_GIT=$(command -v git)
export OSXCROSS_ROOT="$scratch/osxcross"
mkdir -p "$scratch/repo/scripts" "$scratch/bin"
cp "$root/scripts/"{lifecycle-version-contract,osxcross_available,release,release_version,run_timed}.sh "$scratch/repo/scripts/"
cd "$scratch/repo"
git init -q -b trunk
git symbolic-ref refs/remotes/origin/HEAD refs/remotes/origin/trunk
git -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm base --allow-empty
git tag v99.99.99
git -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm candidate --allow-empty

cat > Makefile <<'EOF'
.PHONY: print-release-version __lifecycle-version-contract __clean __release-pipeline
print-release-version:
	@bash ./scripts/release_version.sh
__lifecycle-version-contract:
	@bash ./scripts/lifecycle-version-contract.sh
__clean __release-pipeline:
	@printf '%s\n' '$@' >> "$$LOCKDC_TEST_RELEASE_STEPS"
EOF
cat > .git/info/exclude <<'EOF'
Makefile
scripts/
EOF

reject_release() {
    local diagnostic=$1 refs_before refs_after
    shift
    refs_before=$(git show-ref --tags)
    if "$@" bash scripts/release.sh > "$scratch/output" 2>&1 ||
        ! grep -Fq -- "$diagnostic" "$scratch/output"; then
        cat "$scratch/output" >&2
        printf 'Expected release rejection containing %s\n' "$diagnostic" >&2
        exit 1
    fi
    refs_after=$(git show-ref --tags)
    test "$refs_before" = "$refs_after"
    test ! -e "$LOCKDC_TEST_RELEASE_STEPS"
}

reject_release 'exact lightweight release tag' env
git tag v1.2.3
reject_release 'verified signature' env
reject_release 'candidate version override' env LOCKDC_VERSION_OVERRIDE=1.2.3
reject_release 'version source override' env LOCKDC_VERSION_SOURCE_DIR="$scratch"
touch untracked.txt
reject_release 'clean worktree' env
rm -- untracked.txt

git switch -qc feature
reject_release 'default branch trunk' env
git switch -q --detach
reject_release 'attached to the default branch' env
git switch -q trunk

git -c user.name=Fixture -c user.email=fixture@example.invalid tag -a v1.2.4 -m annotated
reject_release 'must be a lightweight tag' env
git tag -d v1.2.4 >/dev/null
git tag v1.2.5
reject_release 'multiple exact lightweight release tags' env
git tag -d v1.2.5 >/dev/null

# Test the successful transition without requiring a workstation signing key.
# The unsigned case above uses real git verify-commit.
cat > "$scratch/bin/git" <<'EOF'
#!/usr/bin/env bash
if [ "$#" = 2 ] && [ "$1" = verify-commit ] && [ "$2" = HEAD ]; then
    exit 0
fi
exec "$LOCKDC_TEST_GIT" "$@"
EOF
chmod +x "$scratch/bin/git"
reject_release 'arm64-apple-darwin requires a complete local osxcross toolchain' \
    env PATH="$scratch/bin:$PATH"

# Supply the Darwin SDK and toolchain discovery result without building one.
mkdir -p "$OSXCROSS_ROOT/SDK/MacOSX15.sdk" "$OSXCROSS_ROOT/bin"
cat > scripts/cpkt-toolchains.sh <<'EOF'
#!/usr/bin/env bash
test "$#" = 2 && test "$1" = discover && test "$2" = arm64-apple-darwin
printf '%s\n' prefix=arm64-apple-darwin24
EOF
touch "$OSXCROSS_ROOT/bin/arm64-apple-darwin24-install_name_tool"
chmod +x scripts/cpkt-toolchains.sh "$OSXCROSS_ROOT/bin/arm64-apple-darwin24-install_name_tool"
refs_before=$(git show-ref --tags)
PATH="$scratch/bin:$PATH" bash scripts/release.sh
test "$(git show-ref --tags)" = "$refs_before"
printf '%s\n' __clean __release-pipeline | cmp - "$LOCKDC_TEST_RELEASE_STEPS"
