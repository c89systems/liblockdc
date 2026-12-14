#!/usr/bin/env bash
set -euo pipefail

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
preset=${1:-debug}
shift || true

unset LD_LIBRARY_PATH

case "$preset" in
  debug|e2e|release|x86_64-linux-gnu-release|x86_64-linux-musl-release|aarch64-linux-gnu-release|aarch64-linux-musl-release|armhf-linux-gnu-release|armhf-linux-musl-release|arm64-apple-darwin-release|coverage|fuzz|pouch-integration-fuzz)
    ;;
  *)
    echo "usage: scripts/build.sh [debug|e2e|release|x86_64-linux-gnu-release|x86_64-linux-musl-release|aarch64-linux-gnu-release|aarch64-linux-musl-release|armhf-linux-gnu-release|armhf-linux-musl-release|arm64-apple-darwin-release|coverage|fuzz|pouch-integration-fuzz]" >&2
    exit 2
    ;;
esac

if [ "$preset" = fuzz ]; then
  env -u MAKEFLAGS -u MFLAGS "$script_dir/cpkt-aflpp.sh" ensure
fi

cmake --preset "$preset"
if [ "$#" -gt 0 ]; then
  cmake --build --preset "$preset" --target "$@"
else
  cmake --build --preset "$preset"
fi
