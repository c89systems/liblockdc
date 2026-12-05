#!/usr/bin/env bash

set -euo pipefail

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
check=0
if [ "${1:-}" = --check ]; then
  check=1
  shift
fi
repo_root=${1:-$(CDPATH= cd -- "$script_dir/.." && pwd)}
formatter=${CLANG_FORMAT:-clang-format}

if [ ! -d "$repo_root" ]; then
  printf 'format root is not a directory: %s\n' "$repo_root" >&2
  exit 2
fi

if [[ "$formatter" == */* ]]; then
  if [ ! -x "$formatter" ]; then
    printf 'clang-format is not executable: %s\n' "$formatter" >&2
    exit 2
  fi
elif ! command -v "$formatter" >/dev/null 2>&1; then
  printf 'clang-format is not available: %s\n' "$formatter" >&2
  exit 2
fi

format_dir=$(mktemp -d "${TMPDIR:-/tmp}/lockdc-format.XXXXXX")
trap 'rm -rf "$format_dir"' EXIT

list_sources() (
  cd -- "$repo_root" || exit
  if [ -e .git ]; then
    git ls-files -z --cached --others --exclude-standard -- '*.c' '*.h'
  else
    # Source archives and standalone source directories have no Git index.
    find . \( \( -name '.*' ! -name . \) -o -path ./build -o -path ./dist \
      -o -path ./stash -o -path ./logs -o -name 'cmake-build-*' \) -prune \
      -o -type f \( -name '*.c' -o -name '*.h' \) -print0
  fi
)

sources="$format_dir/sources"
if ! list_sources > "$sources" ||
   [ ! -s "$sources" ]; then
  printf 'cannot enumerate C sources: %s\n' "$repo_root" >&2
  exit 2
fi

index=0
status=0
while IFS= read -r -d '' source; do
  source=${source#./}
  if [ ! -f "$repo_root/$source" ] || [ -L "$repo_root/$source" ]; then
    continue
  fi
  index=$((index + 1))
  formatted="$format_dir/$index"
  "$formatter" "$repo_root/$source" > "$formatted"
  if ! cmp -s "$repo_root/$source" "$formatted"; then
    if [ "$check" = 1 ]; then
      printf 'formatting differs: %s\n' "$source" >&2
      status=1
    else
      cp "$formatted" "$repo_root/$source"
    fi
  fi
done < "$sources"
if [ "$index" = 0 ]; then
  printf 'cannot enumerate C sources: %s\n' "$repo_root" >&2
  exit 2
fi
exit "$status"
