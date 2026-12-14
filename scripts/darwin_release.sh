#!/usr/bin/env bash
# Shared by the build and package matrices after resolving the checkout root.
source "$script_dir/assert_generated_path.sh"
darwin_build="$repo_root/build/arm64-apple-darwin-release"
lockdc_assert_generated_path "$repo_root" "$darwin_build"

darwin_cache_value() {
    sed -n "s/^$1:[^=]*=//p" "$darwin_build/CMakeCache.txt"
}

if [[ -f "$darwin_build/CMakeCache.txt" && $(darwin_cache_value CMAKE_HOME_DIRECTORY) != "$repo_root" ]]; then
    echo 'Darwin CMake cache belongs to another source tree. Run make clean.' >&2
    exit 1
fi

darwin_smoke() {
    local deployment_target
    deployment_target=$(darwin_cache_value CMAKE_OSX_DEPLOYMENT_TARGET)
    CPKT_OSXCROSS_HOST=$(darwin_cache_value LOCKDC_OSXCROSS_HOST) \
        OSXCROSS_SDKROOT=$(darwin_cache_value CMAKE_OSX_SYSROOT) \
        "$timed_bin" "release-matrix Darwin SDK preflight" \
        "$script_dir/cpkt-toolchains.sh" smoke arm64-apple-darwin "$darwin_build" "$deployment_target"
}
