function(lockdc_assert_pkgconfig_requires path expected)
    file(READ "${path}" pc)
    string(REGEX MATCH "(^|\n)Requires: ([^\n]*)" public_requirements "${pc}")
    if(NOT public_requirements OR NOT CMAKE_MATCH_2 STREQUAL expected OR
       pc MATCHES "(^|\n)Requires\\.private:[ \t]*[^ \t\n]")
        message(FATAL_ERROR "Unexpected pkg-config dependencies in ${path}\nExpected: ${expected}\n${pc}")
    endif()
endfunction()

function(lockdc_assert_core_pkgconfig_requires path)
    lockdc_assert_pkgconfig_requires("${path}"
        "pslog >= 0.13.0, lonejson >= 0.50.0, libcurl >= 8.22.0, libssh2 >= 1.11.1, openssl >= 3.6.5, libnghttp2 >= 1.70.0, zlib >= 1.3.2, liblql >= 0.4.1")
endfunction()
