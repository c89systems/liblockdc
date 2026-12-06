#!/usr/bin/env bash
set -euo pipefail

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
repo_root=$(CDPATH= cd -- "$script_dir/.." && pwd -P)
preset=${1:-deps-x86_64-linux-gnu}
postgres=${LOCKDC_BUILD_POSTGRES:-OFF}
cache_args=()
if [ "$#" -gt 0 ]; then
  shift
fi
if [ "${1:-}" = --for-build ]; then
  [ -n "${2:-}" ] || { echo '--for-build requires a build directory' >&2; exit 2; }
  cache="$2/CMakeCache.txt"
  shift 2
  if [ -f "$cache" ]; then
    selection=$(sed -n '/^LOCKDC_BUILD_POSTGRES:[^=]*=/{p;q;}' "$cache")
    if [ -n "$selection" ]; then
      selection=$(LC_ALL=C tr '[:lower:]' '[:upper:]' <<<"${selection#*=}")
      case "$selection" in
        ''|0|OFF|NO|FALSE|N|IGNORE|NOTFOUND|*-NOTFOUND) postgres=OFF ;;
        *) postgres=ON ;;
      esac
    fi
    if [ -z "${CPKT_DEPENDENCY_CACHE:-}" ]; then
      cache_path=$(sed -n 's/^CPKT_DEPENDENCY_CACHE:[^=]*=//p' "$cache")
      if [ -n "$cache_path" ]; then
        cache_args+=(-DCPKT_DEPENDENCY_CACHE="$cache_path")
      fi
    fi
  fi
fi
case "${1:-}" in
  --with-postgres) postgres=ON ;;
  --without-postgres) postgres=OFF ;;
  '') ;;
  *) printf 'Unsupported dependency option: %s\n' "$1" >&2; exit 2 ;;
esac
if [ "$#" -gt 1 ]; then
  echo 'too many dependency arguments' >&2
  exit 2
fi
postgres=$(LC_ALL=C tr '[:lower:]' '[:upper:]' <<<"$postgres")
case "$postgres" in
  ON|TRUE|1) postgres=ON ;;
  OFF|FALSE|0) postgres=OFF ;;
  *) echo 'LOCKDC_BUILD_POSTGRES must be ON or OFF' >&2; exit 2 ;;
esac

platform=${preset#deps-}
target=${platform%-native}
case "$preset" in
  deps-x86_64-linux-gnu|deps-x86_64-linux-musl|deps-aarch64-linux-gnu|deps-aarch64-linux-musl|deps-armhf-linux-gnu|deps-armhf-linux-musl|deps-arm64-apple-darwin)
    if [ -z "${CPKT_OSXCROSS_HOST:-}" ] && [ -n "${LOCKDC_OSXCROSS_HOST:-}" ]; then
      export CPKT_OSXCROSS_HOST=$LOCKDC_OSXCROSS_HOST
    fi
    description=$("$script_dir/cpkt-toolchains.sh" discover "$target")
    if ! grep -qx 'status=ready' <<<"$description"; then
      "$script_dir/cpkt-toolchains.sh" ensure "$target"
    fi
    ;;
  deps-aarch64-linux-gnu-native)
    [ "$(uname -s):$(uname -m)" = Linux:aarch64 ] && [ -x /usr/bin/gcc-15 ] || {
      echo 'The native AArch64 dependency preset requires Linux AArch64 and GCC 15' >&2; exit 2;
    }
    ;;
  deps-arm64-apple-darwin-native)
    [ "$(uname -s):$(uname -m)" = Darwin:arm64 ] && xcrun --find clang >/dev/null || {
      echo 'The native Darwin dependency preset requires Apple Silicon and Xcode' >&2; exit 2;
    }
    ;;
  *) printf 'Unsupported dependency preset: %s\n' "$preset" >&2; exit 2 ;;
esac

exec cmake -DLOCKDC_ROOT="$repo_root" \
  -DLOCKDC_EXTERNAL_ROOT="$repo_root/.cache/deps/$platform" \
  -DLOCKDC_TARGET_ID="$target" -DLOCKDC_BUILD_POSTGRES="$postgres" \
  -DLOCKDC_ARCHIVE_TIMEOUT="${LOCKDC_DEPENDENCY_DOWNLOAD_TIMEOUT:-300}" \
  "${cache_args[@]}" -P "$repo_root/cmake/prepare_dependencies.cmake"
