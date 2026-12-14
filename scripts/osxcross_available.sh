#!/usr/bin/env bash
set -euo pipefail
script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
if [ -z "${CPKT_OSXCROSS_HOST:-}" ] && [ -n "${LOCKDC_OSXCROSS_HOST:-}" ]; then
  export CPKT_OSXCROSS_HOST=$LOCKDC_OSXCROSS_HOST
fi
# Explicit SDK discovery requires host MIG to be ready. Only preparation
# entry points may provision it before checking availability.
if [[ ${1:-} == --prepare && -v OSXCROSS_SDKROOT ]]; then
  exec "$script_dir/cpkt-toolchains.sh" ensure arm64-apple-darwin >/dev/null
fi
description=$("$script_dir/cpkt-toolchains.sh" discover arm64-apple-darwin)
grep -q '^prefix=.' <<<"$description"
