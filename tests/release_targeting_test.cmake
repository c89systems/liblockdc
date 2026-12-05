if(NOT DEFINED LOCKDC_ROOT)
    message(FATAL_ERROR "LOCKDC_ROOT is required")
endif()

execute_process(
    COMMAND make -n __release
    WORKING_DIRECTORY "${LOCKDC_ROOT}"
    RESULT_VARIABLE release_result
    OUTPUT_VARIABLE release_stdout
    ERROR_VARIABLE release_stderr
)

if(NOT release_result EQUAL 0)
    message(FATAL_ERROR
        "Expected make -n __release to succeed\n"
        "stdout:\n${release_stdout}\n"
        "stderr:\n${release_stderr}")
endif()

string(FIND "${release_stdout}" "bash ./scripts/release.sh" release_match)
if(release_match EQUAL -1)
    message(FATAL_ERROR
        "Expected __release to invoke release.sh\n"
        "stdout:\n${release_stdout}\n"
        "stderr:\n${release_stderr}")
endif()

string(FIND "${release_stdout}" "bash ./scripts/run_linux_release_matrix.sh" matrix_match)
if(NOT matrix_match EQUAL -1)
    message(FATAL_ERROR
        "Did not expect __release to invoke run_linux_release_matrix.sh directly\n"
        "stdout:\n${release_stdout}\n"
        "stderr:\n${release_stderr}")
endif()

execute_process(
    COMMAND make -n __release-matrix
    WORKING_DIRECTORY "${LOCKDC_ROOT}"
    RESULT_VARIABLE matrix_result
    OUTPUT_VARIABLE matrix_stdout
    ERROR_VARIABLE matrix_stderr
)

if(NOT matrix_result EQUAL 0)
    message(FATAL_ERROR
        "Expected make -n __release-matrix to succeed\n"
        "stdout:\n${matrix_stdout}\n"
        "stderr:\n${matrix_stderr}")
endif()

string(FIND "${matrix_stdout}" "bash ./scripts/run_linux_release_matrix.sh" matrix_script_match)
if(matrix_script_match EQUAL -1)
    message(FATAL_ERROR
        "Expected __release-matrix to invoke the standard release matrix script\n"
        "stdout:\n${matrix_stdout}\n"
        "stderr:\n${matrix_stderr}")
endif()

file(READ "${LOCKDC_ROOT}/scripts/run_linux_release_matrix.sh" matrix_script)
foreach(expected_step
    "unset LD_LIBRARY_PATH"
    "\"$make_bin\" __build-release"
    "for preset in x86_64-linux-gnu-release x86_64-linux-musl-release"
    "ctest --preset \"$preset\""
    "-LE 'lifecycle-host|release-artifact|native-behavior'"
    "--no-tests=error"
    "bash \"$script_dir/cross_test.sh\" release"
    "bash \"$script_dir/run_linux_package_matrix.sh\""
)
    string(FIND "${matrix_script}" "${expected_step}" step_match)
    if(step_match EQUAL -1)
        message(FATAL_ERROR
            "Expected run_linux_release_matrix.sh to include '${expected_step}'")
    endif()
endforeach()

# The supported Darwin SDK is mandatory for the release matrix. Use an
# impossible toolchain path and a failing producer to keep this probe read-only.
execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env "OSXCROSS_ROOT=${LOCKDC_ROOT}/CMakeLists.txt"
        "MAKE=false" "LOCKDC_TIMING_LOG=/dev/null"
        bash "${LOCKDC_ROOT}/scripts/run_linux_release_matrix.sh"
    RESULT_VARIABLE missing_darwin_result
    OUTPUT_VARIABLE missing_darwin_stdout
    ERROR_VARIABLE missing_darwin_stderr
)
if(missing_darwin_result EQUAL 0
   OR NOT missing_darwin_stderr MATCHES "arm64-apple-darwin requires a complete local osxcross toolchain"
   OR missing_darwin_stderr MATCHES "start release-matrix build")
    message(FATAL_ERROR
        "Expected the release matrix to reject a missing Darwin toolchain before building\n"
        "${missing_darwin_stdout}\n${missing_darwin_stderr}")
endif()

execute_process(
    COMMAND make -n verify-release-archives
    WORKING_DIRECTORY "${LOCKDC_ROOT}"
    RESULT_VARIABLE verify_result
    OUTPUT_VARIABLE verify_stdout
)
file(READ "${LOCKDC_ROOT}/tests/release_matrix_archives_test.cmake" archive_verifier)
if(NOT verify_result EQUAL 0 OR verify_stdout MATCHES "osxcross_available|LOCKDC_RELEASE_PRESETS"
   OR NOT archive_verifier MATCHES "arm64-apple-darwin-release")
    message(FATAL_ERROR "The archive verifier must always require the declared Darwin SDK")
endif()
