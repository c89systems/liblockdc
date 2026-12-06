#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 2 || $# -gt 3 ]]; then
    printf 'usage: %s <repo-root> <stage-dir> [release-version]\n' "$0" >&2
    exit 1
fi

repo_root=$(CDPATH= cd -- "$1" && pwd -P)
stage_dir=$2
release_version=${3:-}
manifest_path="$repo_root/RELEASE_MANIFEST"

# shellcheck source=assert_generated_path.sh
source "$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)/assert_generated_path.sh"

git_root=$(git -C "$repo_root" rev-parse --show-toplevel 2>/dev/null || true)
if [[ -n "$git_root" ]]; then
    git_root=$(CDPATH= cd -- "$git_root" && pwd -P)
fi
if [[ "$git_root" != "$repo_root" && ! -s "$manifest_path" ]]; then
    printf 'stage_release_sources.sh: source must own a Git checkout or contain RELEASE_MANIFEST\n' >&2
    exit 1
fi

lockdc_assert_generated_path "$repo_root" "$stage_dir"
rm -rf "$stage_dir"
mkdir -p "$stage_dir"

if [[ "$git_root" = "$repo_root" ]]; then
    git -C "$repo_root" ls-files --cached | sort -u | while IFS= read -r path; do
        if [[ -e "$repo_root/$path" || -L "$repo_root/$path" ]]; then
            printf '%s\n' "$path"
        fi
    done >"$stage_dir/RELEASE_MANIFEST"
    tar -C "$repo_root" -cf - -T "$stage_dir/RELEASE_MANIFEST" | tar -xf - -C "$stage_dir"
else
    cp "$manifest_path" "$stage_dir/RELEASE_MANIFEST"
    tar -C "$repo_root" -cf - -T "$manifest_path" | tar -xf - -C "$stage_dir"
fi

if [[ -n "$release_version" ]]; then
    printf '%s\n' "$release_version" >"$stage_dir/VERSION"
    if ! grep -qx 'VERSION' "$stage_dir/RELEASE_MANIFEST" 2>/dev/null; then
        printf '%s\n' 'VERSION' >>"$stage_dir/RELEASE_MANIFEST"
    fi
    if ! grep -qx 'RELEASE_MANIFEST' "$stage_dir/RELEASE_MANIFEST" 2>/dev/null; then
        printf '%s\n' 'RELEASE_MANIFEST' >>"$stage_dir/RELEASE_MANIFEST"
    fi
fi
