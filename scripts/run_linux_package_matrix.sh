#!/usr/bin/env bash

set -euo pipefail

script_dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
repo_root="$(CDPATH= cd -- "$script_dir/.." && pwd -P)"
timed_bin="$script_dir/run_timed.sh"
if [ "$#" -ne 2 ] || { [ "$1" != stage ] && [ "$1" != release ] && [ "$1" != verify ]; }; then
    printf 'usage: %s stage|release|verify OUTPUT_DIR\n' "$0" >&2
    exit 2
fi
mode=$1
output=$2

require_command() {
    if ! command -v "$1" >/dev/null 2>&1; then
        printf 'missing required command: %s\n' "$1" >&2
        exit 1
    fi
}

require_build_tree() {
    local preset="$1"
    local build_dir="$repo_root/build/$preset"
    local cache_file="$build_dir/CMakeCache.txt"

    if [ ! -f "$cache_file" ]; then
        printf 'missing required build tree for %s at %s\n' "$preset" "$build_dir" >&2
        exit 1
    fi
}

package_target() {
    local preset="$1"
    local build_dir="$repo_root/build/$preset"

    printf '\n== %s ==\n' "$preset"
    require_build_tree "$preset"
    "$timed_bin" "release-matrix package ${preset}" cmake \
        -DLOCKDC_BINARY_DIR="$build_dir" \
        -DLOCKDC_ROOT="$repo_root" \
        -DLOCKDC_DIST_DIR="$output" \
        -P "$repo_root/cmake/package_archive.cmake"
}

require_command cmake

cd "$repo_root"

if [[ "$mode" == release ]]; then
    unset LD_LIBRARY_PATH

    LOCKDC_BUILD_POSTGRES=${LOCKDC_BUILD_POSTGRES:-OFF} bash "$script_dir/run_linux_build_matrix.sh" with-tests

    for preset in x86_64-linux-gnu-release x86_64-linux-musl-release; do
      "$script_dir/run_timed.sh" "release-matrix test $preset" \
        ctest --preset "$preset" --output-on-failure --progress --stop-on-failure \
          --timeout "${LOCKDC_CTEST_TIMEOUT:-300}" --parallel "${LOCKDC_CTEST_PARALLEL_LEVEL:-4}" \
          -LE 'lifecycle-host|release-artifact|native-behavior' --no-tests=error
    done

    "$script_dir/run_timed.sh" "release-matrix cross tests" \
      bash "$script_dir/cross_test.sh" release
fi

release_presets=(
    x86_64-linux-gnu-release
    x86_64-linux-musl-release
    aarch64-linux-gnu-release
    aarch64-linux-musl-release
    armhf-linux-gnu-release
    armhf-linux-musl-release
    arm64-apple-darwin-release
)
release_preset_list=$(IFS=';'; printf '%s' "${release_presets[*]}")
for release_preset in "${release_presets[@]}"; do
    require_build_tree "$release_preset"
done

# Verification follows the tools that produced the archive. Staging also
# requires the selected installation to agree with the configured graph.
source "$script_dir/darwin_release.sh"
compiler=$(darwin_cache_value CMAKE_C_COMPILER)
linker=$(darwin_cache_value CMAKE_LINKER)
sdk=$(darwin_cache_value CMAKE_OSX_SYSROOT)
prefix=${compiler##*/}
prefix=${prefix%-clang}
if [[ "$mode" == verify ]]; then
    export OSXCROSS_ROOT=${compiler%/bin/*} CPKT_OSXCROSS_HOST=$prefix OSXCROSS_SDKROOT=$sdk
else
    export CPKT_OSXCROSS_HOST=${CPKT_OSXCROSS_HOST:-${LOCKDC_OSXCROSS_HOST:-$prefix}}
fi
description=$("$script_dir/cpkt-toolchains.sh" discover arm64-apple-darwin)
resolved_sdk=$(sed -n 's/^sysroot=//p' <<<"$description")
if ! grep -Fxq 'status=ready' <<<"$description" ||
   ! grep -Fxq "cc=$compiler" <<<"$description" ||
   ! grep -Fxq "ld=$linker" <<<"$description" ||
   [[ ${sdk##*/} != "${resolved_sdk##*/}" || ! ${sdk%/*} -ef ${resolved_sdk%/*} ]]; then
    echo 'Darwin toolchain unavailable or inconsistent with the Release build. Check osxcross and rebuild the matrix.' >&2
    exit 1
fi
export OSXCROSS_SDKROOT=$sdk

host_release_preset=x86_64-linux-gnu-release
host_lua_runner="$repo_root/build/$host_release_preset/lockdc_lua_runner"
release_version=$(sed -n 's/^set(LOCKDC_VERSION "\(.*\)")$/\1/p' "$repo_root/build/$host_release_preset/package-metadata.cmake")
if [[ ! "$release_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    printf 'Missing release version for %s\n' "$host_release_preset" >&2
    exit 1
fi

if [[ "$mode" == stage ]]; then
    darwin_smoke
fi
if [[ "$mode" != verify ]]; then
    "$timed_bin" "release-matrix package clean-dist" cmake \
        -DLOCKDC_ROOT="$repo_root" -DLOCKDC_DIST_DIR="$output" \
        -P "$repo_root/cmake/package_clean_dist.cmake"

    for release_preset in "${release_presets[@]}"; do
        package_target "$release_preset"
        if [ "$release_preset" = "arm64-apple-darwin-release" ]; then
            "$timed_bin" "release-matrix package ${release_preset} smoke" cmake \
                -DLOCKDC_BINARY_DIR="$repo_root/build/$release_preset" \
                -DLOCKDC_ROOT="$repo_root" \
                -DLOCKDC_DIST_DIR="$output" \
                -P "$repo_root/cmake/package_darwin_smoke_bundle.cmake"
        fi
    done

    # Source and Lua artifacts are produced from the native, pinned Bootlin GNU
    # build; never select release artifacts from an ambient host compiler.
    "$timed_bin" "release-matrix package source" cmake \
        -DLOCKDC_ROOT="$repo_root" \
        -DLOCKDC_BINARY_DIR="$repo_root/build/$host_release_preset" \
        -DLOCKDC_DIST_DIR="$output" \
        -P "$repo_root/cmake/package_source.cmake"
    "$timed_bin" "release-matrix package lua" cmake \
        -DLOCKDC_ROOT="$repo_root" \
        -DLOCKDC_BINARY_DIR="$repo_root/build/$host_release_preset" \
        -DLOCKDC_DIST_DIR="$output" \
        -P "$repo_root/cmake/package_lua_rock.cmake"
    "$timed_bin" "release-matrix package checksums" cmake \
        -DLOCKDC_ROOT="$repo_root" \
        -DLOCKDC_BINARY_DIR="$repo_root/build/$host_release_preset" \
        -DLOCKDC_DIST_DIR="$output" \
        -P "$repo_root/cmake/package_checksums.cmake"
else
    (cd "$output" && sha256sum --check "liblockdc-$release_version-CHECKSUMS")
fi

source_archive="$output/liblockdc-$release_version.tar.gz"
"$timed_bin" "release-matrix package source-smoke" \
    bash "$repo_root/scripts/test_release_from_source.sh" "$repo_root" "$source_archive"
"$timed_bin" "release-matrix package tarball-sdk-matrix" cmake \
    -DLOCKDC_ROOT="$repo_root" \
    -DLOCKDC_DIST_DIR="$output" \
    -DLOCKDC_RELEASE_PRESETS="$release_preset_list" \
    -P "$repo_root/tests/release_tarball_sdk_matrix_test.cmake"
"$timed_bin" "release-matrix package lua-verify" cmake \
    -DLOCKDC_ROOT="$repo_root" \
    -DLOCKDC_BINARY_DIR="$repo_root/build/$host_release_preset" \
    -DLOCKDC_DIST_DIR="$output" \
    -DLOCKDC_USE_EXISTING_ARCHIVE=ON \
    -DLOCKDC_LUA_BIN="$host_lua_runner" \
    -P "$repo_root/tests/lua_release_package_test.cmake"
"$timed_bin" "release-matrix package archive-verify" cmake \
    -DLOCKDC_ROOT="$repo_root" \
    -DLOCKDC_DIST_DIR="$output" \
    -DLOCKDC_VERIFY_WORK_DIR="$repo_root/build/release-matrix-verify" \
    -DLOCKDC_RELEASE_PRESETS="$release_preset_list" \
    -P "$repo_root/tests/release_matrix_archives_test.cmake"

printf '\nLinux release package matrix completed successfully.\n'
