#!/usr/bin/env bash
set -euo pipefail

script_dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
repo_root="$(CDPATH= cd -- "$script_dir/.." && pwd -P)"
make_bin="${MAKE:-make}"
timed_bin="$repo_root/scripts/run_timed.sh"

run_step() {
    "$timed_bin" "release $1" "$make_bin" "$1"
}

cd "$repo_root"

run_step __lifecycle-version-contract
if ! "$script_dir/osxcross_available.sh" --prepare; then
    printf '%s\n' 'release: arm64-apple-darwin requires a complete local osxcross toolchain' >&2
    exit 1
fi
run_step __clean
run_step __release-pipeline
