function(lockdc_import_cmake_cache_value binary_dir var_name)
    if(DEFINED ${var_name} AND NOT "${${var_name}}" STREQUAL "")
        set(${var_name} "${${var_name}}" PARENT_SCOPE)
        return()
    endif()

    file(STRINGS "${binary_dir}/CMakeCache.txt" cache_line
        REGEX "^${var_name}(:[^=]+)?="
        LIMIT_COUNT 1)
    if(cache_line)
        # file(STRINGS) escapes list separators within a line (e.g. QEMU;-L;sysroot).
        list(GET cache_line 0 cache_line)
        string(FIND "${cache_line}" "=" cache_separator)
        math(EXPR cache_value_start "${cache_separator} + 1")
        string(SUBSTRING "${cache_line}" ${cache_value_start} -1 cache_value)
        set(${var_name} "${cache_value}" PARENT_SCOPE)
    endif()
endfunction()

# Linux SDK consumers use the same runner and sysroot as the target tests.
function(lockdc_sdk_runner)
    if(NOT CMAKE_TOOLCHAIN_FILE OR LOCKDC_TARGET_ID MATCHES "-linux-")
        lockdc_import_cmake_cache_value("${LOCKDC_BINARY_DIR}" CMAKE_CROSSCOMPILING_EMULATOR)
        if(LOCKDC_TARGET_ID MATCHES "^(aarch64|armhf)-" AND CMAKE_TOOLCHAIN_FILE AND
           NOT CMAKE_CROSSCOMPILING_EMULATOR)
            message(FATAL_ERROR "Missing Linux SDK runner for ${LOCKDC_TARGET_ID}")
        endif()
        set(CMAKE_CROSSCOMPILING_EMULATOR "${CMAKE_CROSSCOMPILING_EMULATOR}" PARENT_SCOPE)
        set(LOCKDC_RUN_DOWNSTREAM_BINARIES ON PARENT_SCOPE)
    else()
        set(LOCKDC_RUN_DOWNSTREAM_BINARIES OFF PARENT_SCOPE)
    endif()
endfunction()

function(lockdc_resolve_bootlin_runtime sysroot external_root primary_lib_dir
         output_loader output_dirs)
    set(runtime_loader "")
    set(runtime_dirs "${primary_lib_dir}")
    if(NOT "${sysroot}" STREQUAL "")
        file(GLOB runtime_loaders
            "${sysroot}/lib/ld-linux*.so.*"
            "${sysroot}/lib64/ld-linux*.so.*"
            "${sysroot}/lib/ld-musl-*.so.*"
            "${sysroot}/lib64/ld-musl-*.so.*")
        list(LENGTH runtime_loaders runtime_loader_count)
        if(runtime_loader_count EQUAL 0)
            message(FATAL_ERROR "Bootlin sysroot has no dynamic loader: ${sysroot}")
        endif()
        list(GET runtime_loaders 0 runtime_loader)
        list(APPEND runtime_dirs
            "${sysroot}/lib"
            "${sysroot}/usr/lib"
            "${sysroot}/lib64"
            "${sysroot}/usr/lib64")
    endif()

    foreach(runtime_dir
        "${external_root}/cpkt/install/lib"
        "${external_root}/cpktdb/install/lib"
        "${external_root}/pslog/install/lib"
        "${external_root}/lonejson/install/lib"
        "${external_root}/liblql/install/lib")
        list(APPEND runtime_dirs "${runtime_dir}")
    endforeach()
    list(REMOVE_DUPLICATES runtime_dirs)
    set(${output_loader} "${runtime_loader}" PARENT_SCOPE)
    set(${output_dirs} "${runtime_dirs}" PARENT_SCOPE)
endfunction()

function(lockdc_bootlin_runtime_link_flags runtime_loader runtime_dirs output)
    set(runtime_flags)
    if(runtime_loader)
        list(APPEND runtime_flags "-Wl,--dynamic-linker,${runtime_loader}")
    endif()
    # Linux needs transitive RPATH lookup even when using the native loader.
    if(LOCKDC_TARGET_ID MATCHES "-linux-")
        list(APPEND runtime_flags "-Wl,--disable-new-dtags")
    endif()
    foreach(runtime_dir IN LISTS runtime_dirs)
        list(APPEND runtime_flags "-Wl,-rpath,${runtime_dir}")
    endforeach()
    set(${output} "${runtime_flags}" PARENT_SCOPE)
endfunction()
