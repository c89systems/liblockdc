if(NOT DEFINED TEST_BINARY OR NOT IS_ABSOLUTE "${TEST_DIRECTORY}" OR
   NOT TEST_MODE MATCHES "^(nosync|durable)$")
    message(FATAL_ERROR "pass TEST_BINARY, TEST_DIRECTORY and TEST_MODE")
endif()

string(RANDOM LENGTH 12 ALPHABET 0123456789abcdef suffix)
set(fixture "${TEST_DIRECTORY}/fixture-${suffix}")
file(MAKE_DIRECTORY "${fixture}")
execute_process(
    COMMAND ${TEST_RUNNER} "${TEST_BINARY}" "${fixture}" "${TEST_MODE}"
    RESULT_VARIABLE result TIMEOUT 25)
file(REMOVE_RECURSE "${fixture}")
if(NOT result STREQUAL "0")
    message(FATAL_ERROR "Pouch replacement failed (${TEST_MODE}, ${result})")
endif()
