if(NOT DEFINED LOCKDC_ROOT OR LOCKDC_ROOT STREQUAL "")
    message(FATAL_ERROR "LOCKDC_ROOT is required")
endif()

find_program(python NAMES python3 REQUIRED)
execute_process(
    COMMAND "${python}" "${LOCKDC_ROOT}/scripts/gen-pouch-follow.py"
    RESULT_VARIABLE result
    OUTPUT_VARIABLE generated
    ERROR_VARIABLE diagnostics)
if(NOT result EQUAL 0)
    message(FATAL_ERROR "Pouch forwarding generation failed:\n${diagnostics}")
endif()

file(READ "${LOCKDC_ROOT}/src/lc_pouch_follow_methods.inc" checked_in)
# The checked-in output is formatted with clang-format. Compare the generated
# code without depending on a formatter version in the test environment.
string(REGEX REPLACE "[ \t\r\n]+" "" generated "${generated}")
string(REGEX REPLACE "[ \t\r\n]+" "" checked_in "${checked_in}")
if(NOT generated STREQUAL checked_in)
    message(FATAL_ERROR "Pouch forwarding output differs from the checked-in include")
endif()
