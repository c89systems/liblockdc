find_program(LOCKDC_TAR_BIN NAMES tar REQUIRED)
find_program(LOCKDC_GZIP_BIN NAMES gzip REQUIRED)

function(lockdc_try_write_tarball stage prefix output error_var)
    # Normalize staging metadata while preserving executable files and symlinks.
    execute_process(
        COMMAND "${LOCKDC_TAR_BIN}" --format=gnu --sort=name --mtime=@0
                --numeric-owner --owner=0 --group=0 --mode=u+rwX,go+rX,go-w
                -cf - "${prefix}"
        COMMAND "${LOCKDC_GZIP_BIN}" -9 -n
        WORKING_DIRECTORY "${stage}"
        OUTPUT_FILE "${output}.tmp"
        RESULTS_VARIABLE results)
    if(NOT "${results}" STREQUAL "0;0")
        set(error "Could not write ${output}: tar and gzip returned ${results}")
    else()
        file(RENAME "${output}.tmp" "${output}" RESULT publish_result)
        if(publish_result STREQUAL "0")
            set(${error_var} "" PARENT_SCOPE)
            return()
        endif()
        set(error "Could not publish ${output}: ${publish_result}")
    endif()
    file(REMOVE "${output}.tmp")
    set(${error_var} "${error}" PARENT_SCOPE)
endfunction()

function(lockdc_write_tarball stage prefix output)
    lockdc_try_write_tarball("${stage}" "${prefix}" "${output}" archive_error)
    if(archive_error)
        message(FATAL_ERROR "${archive_error}")
    endif()
endfunction()
