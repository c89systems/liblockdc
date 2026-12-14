#!/usr/bin/env bash
set -euo pipefail

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
output=${1:?release-matrix requires an output directory}

exec bash "$script_dir/run_linux_package_matrix.sh" release "$output"
