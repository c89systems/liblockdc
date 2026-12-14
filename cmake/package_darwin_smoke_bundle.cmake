if(NOT DEFINED LOCKDC_BINARY_DIR)
    message(FATAL_ERROR "LOCKDC_BINARY_DIR is required")
endif()
if(NOT DEFINED LOCKDC_ROOT)
    message(FATAL_ERROR "LOCKDC_ROOT is required")
endif()
include("${CMAKE_CURRENT_LIST_DIR}/LcGeneratedPath.cmake")
get_filename_component(LOCKDC_BINARY_DIR "${LOCKDC_BINARY_DIR}" ABSOLUTE)
get_filename_component(LOCKDC_ROOT "${LOCKDC_ROOT}" ABSOLUTE)
if(DEFINED LOCKDC_DIST_DIR AND NOT "${LOCKDC_DIST_DIR}" STREQUAL "")
    set(lockdc_dist_dir "${LOCKDC_DIST_DIR}")
else()
    set(lockdc_dist_dir "${LOCKDC_ROOT}/dist")
endif()

function(lockdc_import_cache_path var_name)
    if(DEFINED ${var_name} AND NOT "${${var_name}}" STREQUAL "")
        return()
    endif()
    file(STRINGS "${LOCKDC_BINARY_DIR}/CMakeCache.txt" cache_line
         REGEX "^${var_name}(:[^=]+)?=" LIMIT_COUNT 1)
    if(cache_line)
        string(REGEX REPLACE "^[^=]*=" "" cache_value "${cache_line}")
        set(${var_name} "${cache_value}" PARENT_SCOPE)
    endif()
endfunction()

lockdc_import_cache_path(CMAKE_C_COMPILER)
lockdc_import_cache_path(CMAKE_LINKER)
lockdc_import_cache_path(CMAKE_TOOLCHAIN_FILE)
lockdc_import_cache_path(CMAKE_OSX_DEPLOYMENT_TARGET)
lockdc_import_cache_path(CMAKE_BUILD_TYPE)
lockdc_import_cache_path(LOCKDC_OTOOL)

include("${LOCKDC_BINARY_DIR}/package-metadata.cmake")
if(NOT LOCKDC_TARGET_ID STREQUAL "arm64-apple-darwin")
    message(FATAL_ERROR "Darwin smoke bundle requires arm64-apple-darwin, got ${LOCKDC_TARGET_ID}")
endif()

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()
if(NOT CMAKE_LINKER OR NOT EXISTS "${CMAKE_LINKER}")
    message(FATAL_ERROR "Darwin smoke bundle requires a configured target linker")
endif()

get_filename_component(lockdc_darwin_tool_bin "${CMAKE_LINKER}" DIRECTORY)
set(lockdc_darwin_tool_path "${lockdc_darwin_tool_bin}:$ENV{PATH}")

set(bundle_root "${LOCKDC_BINARY_DIR}/darwin-smoke-bundle")
set(extract_root "${bundle_root}/release")
set(consumer_src_dir "${bundle_root}/consumer")
set(consumer_bin_dir "${bundle_root}/consumer-build")
set(stage_name "liblockdc-${LOCKDC_VERSION}-${LOCKDC_TARGET_ID}-smoke")
set(stage_root "${bundle_root}/${stage_name}")
set(release_archive "${lockdc_dist_dir}/liblockdc-${LOCKDC_VERSION}-${LOCKDC_TARGET_ID}.tar.gz")
set(release_prefix "${extract_root}/liblockdc-${LOCKDC_VERSION}-${LOCKDC_TARGET_ID}")
set(smoke_archive "${bundle_root}/${stage_name}.zip")

lockdc_assert_generated_path("${LOCKDC_ROOT}" "${LOCKDC_BINARY_DIR}")
lockdc_assert_generated_path("${LOCKDC_ROOT}" "${lockdc_dist_dir}")
lockdc_assert_generated_path("${LOCKDC_ROOT}" "${bundle_root}")
if(NOT EXISTS "${release_archive}")
    message(FATAL_ERROR "missing staged Darwin archive: ${release_archive}")
endif()
file(REMOVE_RECURSE "${bundle_root}")
file(MAKE_DIRECTORY "${extract_root}" "${consumer_src_dir}" "${consumer_bin_dir}")

execute_process(
    COMMAND "${CMAKE_COMMAND}" -E tar xf "${release_archive}"
    WORKING_DIRECTORY "${extract_root}"
    RESULT_VARIABLE extract_result
    OUTPUT_VARIABLE extract_stdout
    ERROR_VARIABLE extract_stderr
)
if(NOT extract_result EQUAL 0)
    message(FATAL_ERROR
        "failed to extract Darwin release archive for smoke bundle\n"
        "stdout:\n${extract_stdout}\n"
        "stderr:\n${extract_stderr}")
endif()

file(WRITE "${consumer_src_dir}/CMakeLists.txt" [=[
cmake_minimum_required(VERSION 3.21)
project(lockdc_darwin_smoke C)

find_package(lockdc CONFIG REQUIRED)

function(lockdc_assert_no_raw_dependency_links target_name)
  get_target_property(link_items "${target_name}" INTERFACE_LINK_LIBRARIES)
  foreach(link_item IN LISTS link_items)
    if(link_item MATCHES "^-l(curl|pslog|nghttp2|ssh2|ssl|crypto|z|lonejson|lql)$" OR
       link_item MATCHES "^(curl|pslog|nghttp2|ssh2|ssl|crypto|z|lonejson|lql)$")
      message(FATAL_ERROR
        "${target_name} exposes raw dependency link item '${link_item}' instead of an imported CMake target")
    endif()
  endforeach()
endfunction()

lockdc_assert_no_raw_dependency_links(lockdc::static)
lockdc_assert_no_raw_dependency_links(lockdc::shared)

add_executable(lockdc_static_smoke smoke.c)
target_link_libraries(lockdc_static_smoke PRIVATE lockdc::static)

add_executable(lockdc_shared_smoke smoke.c)
target_link_libraries(lockdc_shared_smoke PRIVATE lockdc::shared)
set_target_properties(lockdc_shared_smoke PROPERTIES
  BUILD_RPATH "@executable_path/../lib"
  INSTALL_RPATH "@executable_path/../lib"
)
]=])

file(WRITE "${consumer_src_dir}/smoke.c" [=[
#include <lc/lc.h>

#include <stdio.h>
#include <string.h>

int main(void) {
    lc_client_config config;
    const char *version;

    lc_client_config_init(&config);
    version = lc_version_string();
    if (version == NULL || strcmp(version, LC_VERSION_STRING) != 0) {
        return 10;
    }

    puts(version);
    return 0;
}
]=])

set(lockdc_consumer_prefix_path
    "${release_prefix}"
    "${LOCKDC_EXTERNAL_ROOT}/cpkt/install"
    "${LOCKDC_EXTERNAL_ROOT}/pslog/install"
    "${LOCKDC_EXTERNAL_ROOT}/lonejson/install"
    "${LOCKDC_EXTERNAL_ROOT}/liblql/install")
string(REPLACE ";" "\\;" lockdc_consumer_prefix_path_arg "${lockdc_consumer_prefix_path}")

set(configure_args
    -S "${consumer_src_dir}"
    -B "${consumer_bin_dir}"
    "-DCMAKE_C_COMPILER=${CMAKE_C_COMPILER}"
    "-DLOCKDC_MACOS_DEPLOYMENT_TARGET=${CMAKE_OSX_DEPLOYMENT_TARGET}"
    "-DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}"
    "-DCMAKE_PREFIX_PATH=${lockdc_consumer_prefix_path_arg}"
    "-Dlockdc_DIR=${release_prefix}/lib/cmake/lockdc"
    "-DCURL_DIR=${LOCKDC_EXTERNAL_ROOT}/cpkt/install/lib/cmake/CURL"
    "-DOpenSSL_DIR=${LOCKDC_EXTERNAL_ROOT}/cpkt/install/lib/cmake/OpenSSL"
    "-DZLIB_DIR=${LOCKDC_EXTERNAL_ROOT}/cpkt/install/lib/cmake/zlib"
    "-Dnghttp2_DIR=${LOCKDC_EXTERNAL_ROOT}/cpkt/install/lib/cmake/nghttp2"
    "-DLibssh2_DIR=${LOCKDC_EXTERNAL_ROOT}/cpkt/install/lib/cmake/libssh2"
    "-Dpslog_DIR=${LOCKDC_EXTERNAL_ROOT}/pslog/install/lib/cmake/pslog"
    "-Dlonejson_DIR=${LOCKDC_EXTERNAL_ROOT}/lonejson/install/lib/cmake/lonejson"
    "-Dliblql_DIR=${LOCKDC_EXTERNAL_ROOT}/liblql/install/lib/cmake/liblql"
    "-DCMAKE_FIND_USE_PACKAGE_REGISTRY=OFF"
    "-DCMAKE_FIND_USE_SYSTEM_PACKAGE_REGISTRY=OFF"
    "-DCMAKE_FIND_PACKAGE_NO_PACKAGE_REGISTRY=ON"
)
if(CMAKE_TOOLCHAIN_FILE)
    list(APPEND configure_args "-DCMAKE_TOOLCHAIN_FILE=${CMAKE_TOOLCHAIN_FILE}")
endif()

execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env "PATH=${lockdc_darwin_tool_path}"
        "${CMAKE_COMMAND}" ${configure_args}
    RESULT_VARIABLE configure_result
    OUTPUT_VARIABLE configure_stdout
    ERROR_VARIABLE configure_stderr
)
if(NOT configure_result EQUAL 0)
    message(FATAL_ERROR
        "failed to configure Darwin smoke bundle consumer\n"
        "stdout:\n${configure_stdout}\n"
        "stderr:\n${configure_stderr}")
endif()

execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env "PATH=${lockdc_darwin_tool_path}"
        "${CMAKE_COMMAND}" --build "${consumer_bin_dir}"
    RESULT_VARIABLE build_result
    OUTPUT_VARIABLE build_stdout
    ERROR_VARIABLE build_stderr
)
if(NOT build_result EQUAL 0)
    message(FATAL_ERROR
        "failed to build Darwin smoke bundle consumer\n"
        "stdout:\n${build_stdout}\n"
        "stderr:\n${build_stderr}")
endif()

file(MAKE_DIRECTORY "${stage_root}/bin" "${stage_root}/lib")
file(COPY
    "${consumer_bin_dir}/lockdc_static_smoke"
    "${consumer_bin_dir}/lockdc_shared_smoke"
    DESTINATION "${stage_root}/bin"
)
file(GLOB smoke_dylibs LIST_DIRECTORIES false "${release_prefix}/lib/*.dylib")
if(NOT smoke_dylibs)
    message(FATAL_ERROR "Darwin smoke bundle has no dylibs to package from ${release_prefix}/lib")
endif()
file(COPY ${smoke_dylibs} DESTINATION "${stage_root}/lib")
file(WRITE "${stage_root}/run-smoke.sh" [=[
#!/bin/sh
set -eu
DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
"$DIR/bin/lockdc_static_smoke"
"$DIR/bin/lockdc_shared_smoke"
]=])
file(CHMOD "${stage_root}/run-smoke.sh"
    PERMISSIONS
        OWNER_READ OWNER_WRITE OWNER_EXECUTE
        GROUP_READ GROUP_EXECUTE
        WORLD_READ WORLD_EXECUTE
)

if(LOCKDC_OTOOL AND EXISTS "${LOCKDC_OTOOL}")
    foreach(smoke_binary lockdc_static_smoke lockdc_shared_smoke)
        execute_process(
            COMMAND "${LOCKDC_OTOOL}" -hv "${stage_root}/bin/${smoke_binary}"
            RESULT_VARIABLE otool_result
            OUTPUT_VARIABLE otool_output
            ERROR_VARIABLE otool_error
        )
        if(NOT otool_result EQUAL 0 OR NOT otool_output MATCHES "ARM64")
            message(FATAL_ERROR
                "Darwin smoke binary is not an arm64 Mach-O executable: ${smoke_binary}\n"
                "${otool_output}${otool_error}")
        endif()
    endforeach()
endif()

file(REMOVE "${smoke_archive}")
execute_process(
    COMMAND "${CMAKE_COMMAND}" -E tar cf "${smoke_archive}" --format=zip "${stage_name}"
    WORKING_DIRECTORY "${bundle_root}"
    RESULT_VARIABLE zip_result
    OUTPUT_VARIABLE zip_stdout
    ERROR_VARIABLE zip_stderr
)
if(NOT zip_result EQUAL 0)
    message(FATAL_ERROR
        "failed to create Darwin smoke bundle zip\n"
        "stdout:\n${zip_stdout}\n"
        "stderr:\n${zip_stderr}")
endif()
