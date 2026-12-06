foreach(binary "${LOCKDC_CORE_STATIC}" "${LOCKDC_CORE_SHARED}")
    execute_process(COMMAND "${LOCKDC_NM}" -u "${binary}"
        RESULT_VARIABLE result OUTPUT_VARIABLE output ERROR_VARIABLE error)
    if(NOT result EQUAL 0 OR output MATCHES "cpkt_postgres_|[ \t]_?PQ[A-Za-z0-9_]+")
        message(FATAL_ERROR "Core has native PostgreSQL references\n${output}\n${error}")
    endif()
endforeach()
execute_process(COMMAND "${LOCKDC_READELF}" -d "${LOCKDC_CORE_SHARED}"
    RESULT_VARIABLE result OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT result EQUAL 0 OR output MATCHES "NEEDED[^\n]*(libpq|libcpkt_postgres)")
    message(FATAL_ERROR "Core has a mandatory PostgreSQL loader dependency\n${output}\n${error}")
endif()
