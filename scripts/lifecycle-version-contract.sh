#!/usr/bin/env bash
set -euo pipefail

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
repo_root=$(CDPATH= cd -- "$script_dir/.." && pwd -P)
cd "$repo_root"

fail() {
    printf 'lifecycle-version-contract: %s\n' "$*" >&2
    exit 1
}

[ -z "${LOCKDC_VERSION_OVERRIDE:-}" ] ||
    fail 'unset the candidate version override before running make release'
[ -z "${LOCKDC_VERSION_SOURCE_DIR:-}" ] ||
    fail 'unset the version source override before running make release'

git_root=$(git rev-parse --show-toplevel 2>/dev/null) ||
    fail 'release requires the project Git checkout'
[ "$(CDPATH= cd -- "$git_root" && pwd -P)" = "$repo_root" ] ||
    fail 'release requires the project Git checkout'
default_ref=$(git symbolic-ref --quiet refs/remotes/origin/HEAD) ||
    fail 'the origin default branch is required (set the origin/HEAD tracking ref)'
case "$default_ref" in
    refs/remotes/origin/*) default_branch=${default_ref#refs/remotes/origin/} ;;
    *) fail 'origin/HEAD must identify a branch of origin' ;;
esac
head_ref=$(git symbolic-ref --quiet HEAD) ||
    fail "HEAD must be attached to the default branch $default_branch"
[ "$head_ref" = "refs/heads/$default_branch" ] ||
    fail "release requires the default branch $default_branch"

status=$(git --no-optional-locks status --porcelain --untracked-files=normal)
[ -z "$status" ] || fail 'release requires a clean worktree'

head=$(git rev-parse --verify HEAD)
version=$(bash "$script_dir/release_version.sh")
tag_ref="refs/tags/v$version"
tag_commit=$(git rev-parse --verify "$tag_ref" 2>/dev/null) ||
    fail 'release requires an exact lightweight release tag on HEAD'
[ "$(git cat-file -t "$tag_ref")" = commit ] && [ "$tag_commit" = "$head" ] ||
    fail 'release requires an exact lightweight release tag on HEAD'

if ! signature=$(git verify-commit HEAD 2>&1); then
    [ -z "$signature" ] || printf '%s\n' "$signature" >&2
    fail 'release requires a verified signature on HEAD'
fi

printf 'Release identity verified for %s at %s on %s\n' "v$version" "$head" "$default_branch"
