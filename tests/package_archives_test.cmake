include("${LOCKDC_BINARY_DIR}/package-metadata.cmake")
set(manifest "${LOCKDC_EXTERNAL_ROOT}/manifest.txt")
string(RANDOM LENGTH 12 ALPHABET 0123456789abcdef lockdc_test_suffix)
set(lockdc_test_dist_dir "${LOCKDC_BINARY_DIR}/test-artifacts/package-archives-test-${lockdc_test_suffix}")

set(release_archive "${lockdc_test_dist_dir}/liblockdc-${LOCKDC_VERSION}-${LOCKDC_TARGET_ID}.tar.gz")

file(REMOVE_RECURSE "${lockdc_test_dist_dir}")
file(MAKE_DIRECTORY "${lockdc_test_dist_dir}")

execute_process(
    COMMAND "${CMAKE_COMMAND}"
        -DLOCKDC_BINARY_DIR=${LOCKDC_BINARY_DIR}
        -DLOCKDC_ROOT=${LOCKDC_ROOT}
        -DLOCKDC_DIST_DIR=${lockdc_test_dist_dir}
        -P "${LOCKDC_ROOT}/cmake/package_archive.cmake"
    RESULT_VARIABLE package_build_result
)
if(NOT package_build_result EQUAL 0)
    message(FATAL_ERROR "failed to build release package archive")
endif()

include("${LOCKDC_ROOT}/tests/package_archive_assertions.cmake")

assert_archive_layout("${release_archive}" "${LOCKDC_VERSION}" "${LOCKDC_TARGET_ID}"
    "${LOCKDC_SHARED_LIB_NAME}" "${LOCKDC_SHARED_SONAME}" "${LOCKDC_SHARED_LINK_NAME}"
    "${manifest}")

set(mismatched_build "${lockdc_test_dist_dir}/mismatched-build")
file(MAKE_DIRECTORY "${mismatched_build}/deps")
file(WRITE "${mismatched_build}/CMakeCache.txt" "")
file(WRITE "${mismatched_build}/package-metadata.cmake"
    "include(\"${LOCKDC_BINARY_DIR}/package-metadata.cmake\")\n"
    "set(LOCKDC_BINARY_DIR \"${mismatched_build}\")\n"
    "set(LOCKDC_EXTERNAL_ROOT \"${mismatched_build}/deps\")\n")
file(READ "${manifest}" manifest_text)
function(assert_manifest_rejected mismatched_manifest expected_error)
    file(WRITE "${mismatched_build}/deps/manifest.txt" "${mismatched_manifest}")
    execute_process(
        COMMAND "${CMAKE_COMMAND}"
            -DLOCKDC_BINARY_DIR=${mismatched_build}
            -DLOCKDC_ROOT=${LOCKDC_ROOT}
            -DLOCKDC_DIST_DIR=${mismatched_build}/dist
            -P "${LOCKDC_ROOT}/cmake/package_archive.cmake"
        RESULT_VARIABLE mismatch_result
        ERROR_VARIABLE mismatch_error)
    if(mismatch_result EQUAL 0 OR NOT mismatch_error MATCHES "${expected_error}")
        message(FATAL_ERROR "Expected packaging to report '${expected_error}'\n${mismatch_error}")
    endif()
endfunction()

set(dependencies cpkt openssl zlib curl nghttp2 libssh2 pslog lonejson liblql)
if(LOCKDC_BUILD_POSTGRES)
    list(APPEND dependencies cpktdb)
endif()
foreach(dependency IN LISTS dependencies)
    string(REGEX REPLACE "(^|\n)${dependency}_version=[^\n]*" "\\1${dependency}_version=0.1.0"
        mismatched_manifest "${manifest_text}")
    assert_manifest_rejected("${mismatched_manifest}" "${dependency} build and manifest versions differ")
endforeach()

# The acquisition version keeps this check active even if its hash is lost
# from build metadata. Compatible SDKs without a known pin rely on the manifest.
if(LOCKDC_PSLOG_BUILD_VERSION STREQUAL LOCKDC_PSLOG_PIN_VERSION
   OR NOT "${LOCKDC_PSLOG_BUILD_ASSET_HASH}" STREQUAL "")
    string(REPEAT "0" 64 wrong_hash)
    string(REGEX REPLACE "(^|\n)pslog_asset_hash=[^\n]*" "\\1pslog_asset_hash=${wrong_hash}"
        mismatched_manifest "${manifest_text}")
    assert_manifest_rejected("${mismatched_manifest}" "pslog archive checksum differs")
endif()
