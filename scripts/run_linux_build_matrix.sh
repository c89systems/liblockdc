#!/usr/bin/env bash

set -euo pipefail

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
repo_root=$(CDPATH= cd -- "$script_dir/.." && pwd -P)
timed_bin="$script_dir/run_timed.sh"
mode=${1:-artifacts}
case "$mode" in
  artifacts|with-tests) ;;
  *) printf 'usage: %s [artifacts|with-tests]\n' "$0" >&2; exit 2 ;;
esac

presets=(
  x86_64-linux-gnu-release
  x86_64-linux-musl-release
  aarch64-linux-gnu-release
  aarch64-linux-musl-release
  armhf-linux-gnu-release
  armhf-linux-musl-release
)

unset LD_LIBRARY_PATH
cd "$repo_root"

configure_args=()
deps_args=()
case "${LOCKDC_BUILD_POSTGRES:-}" in
  ON|TRUE|1|on|true) postgres=ON; deps_args=(--with-postgres) ;;
  OFF|FALSE|0|off|false) postgres=OFF; deps_args=(--without-postgres) ;;
  '') postgres= ;;
  *) echo 'LOCKDC_BUILD_POSTGRES must be ON or OFF' >&2; exit 2 ;;
esac
if [ -n "$postgres" ]; then
  configure_args=(-DLOCKDC_BUILD_POSTGRES="$postgres")
fi
if [ "$mode" = with-tests ] || [ "${LOCKDC_VERSION_OVERRIDE+x}" = x ]; then
  configure_args+=(-DLOCKDC_VERSION_OVERRIDE="${LOCKDC_VERSION_OVERRIDE:-}")
fi

source "$script_dir/darwin_release.sh"
if [[ -f "$darwin_build/CMakeCache.txt" ]]; then
  cached_host=$(darwin_cache_value LOCKDC_OSXCROSS_HOST)
  if [[ -n "$cached_host" ]]; then
    requested_host=${CPKT_OSXCROSS_HOST:-${LOCKDC_OSXCROSS_HOST:-}}
    if [[ -n "$requested_host" && "$requested_host" != "$cached_host" ]]; then
      printf 'Requested Darwin prefix %s conflicts with cached prefix %s. Run make clean before switching toolchains.\n' \
        "$requested_host" "$cached_host" >&2
      exit 1
    fi
    export CPKT_OSXCROSS_HOST=$cached_host
  fi
fi
if "$script_dir/osxcross_available.sh" --prepare; then
  # Configure and smoke-test the selected SDK before building any target.
  presets=(arm64-apple-darwin-release "${presets[@]}")
elif [[ "$mode" == with-tests || -v OSXCROSS_SDKROOT ]]; then
  printf 'release-matrix: required Darwin toolchain unavailable (prefix %s)\n' "${CPKT_OSXCROSS_HOST:-auto}" >&2
  exit 1
else
  printf '[build] skipping arm64-apple-darwin-release: osxcross toolchain not available\n'
fi

for preset in "${presets[@]}"; do
  "$script_dir/deps.sh" "deps-${preset%-release}" \
    --for-build "$repo_root/build/$preset" "${deps_args[@]}"
  targets=(lockdc_release_artifacts)
  if [ "$mode" = with-tests ]; then
    case "$preset" in
      x86_64-linux-*) targets=() ;;
      *-linux-*) targets+=(lockdc_cross_runtime_tests) ;;
    esac
  fi
  cmake --preset "$preset" "${configure_args[@]}"
  if [[ "$preset" == arm64-apple-darwin-release ]]; then
    darwin_smoke
  fi
  build_args=()
  if [ "${#targets[@]}" -gt 0 ]; then
    build_args=(--target "${targets[@]}")
  fi
  "$timed_bin" "release-matrix build $preset" cmake --build --preset "$preset" "${build_args[@]}"
done
