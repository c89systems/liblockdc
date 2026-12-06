include("${LOCKDC_ROOT}/tests/bootlin_runtime_test_support.cmake")
include("${LOCKDC_ROOT}/tests/package_config_dependency_provenance.cmake")
include("${LOCKDC_ROOT}/cmake/LcGeneratedPath.cmake")
lockdc_import_cmake_cache_value("${LOCKDC_BINARY_DIR}" CMAKE_TOOLCHAIN_FILE)
lockdc_import_cmake_cache_value("${LOCKDC_BINARY_DIR}" CMAKE_C_COMPILER)
lockdc_import_cmake_cache_value("${LOCKDC_BINARY_DIR}" CMAKE_SYSROOT)
foreach(flag CMAKE_BUILD_TYPE CMAKE_C_FLAGS CMAKE_C_FLAGS_DEBUG
    CMAKE_C_FLAGS_RELEASE CMAKE_C_FLAGS_RELWITHDEBINFO CMAKE_C_FLAGS_MINSIZEREL
    CMAKE_EXE_LINKER_FLAGS CMAKE_CXX_FLAGS CMAKE_CXX_FLAGS_DEBUG)
  lockdc_import_cmake_cache_value("${LOCKDC_BINARY_DIR}" ${flag})
endforeach()
include("${LOCKDC_BINARY_DIR}/package-metadata.cmake")
string(REGEX MATCHALL "-fsanitize=[^ ]+" sanitizer_options
  "${CMAKE_C_FLAGS} ${CMAKE_C_FLAGS_DEBUG} ${CMAKE_EXE_LINKER_FLAGS}")
if(NOT LOCKDC_SANITIZER_INSTRUMENTED)
  set(sanitizer_options)
endif()
set(root "${LOCKDC_BINARY_DIR}/postgres-sdk-test")
lockdc_assert_generated_path("${LOCKDC_ROOT}" "${root}")
file(REMOVE_RECURSE "${root}")
set(sdk "${root}/sdk")
foreach(component runtime dev)
  execute_process(COMMAND "${CMAKE_COMMAND}" --install "${LOCKDC_BINARY_DIR}"
    --prefix "${sdk}" --component ${component}
    RESULT_VARIABLE rc OUTPUT_VARIABLE output ERROR_VARIABLE error)
  if(NOT rc EQUAL 0)
    message(FATAL_ERROR "Core install failed: ${output}\n${error}")
  endif()
endforeach()
if(EXISTS "${sdk}/include/lc/postgres.h" OR EXISTS "${sdk}/lib/liblockdc_postgres.a"
   OR EXISTS "${sdk}/lib/cmake/lockdc_postgres" OR EXISTS "${sdk}/lib/pkgconfig/lockdc-postgres.pc")
  message(FATAL_ERROR "Optional PostgreSQL payload leaked into core install components")
endif()
foreach(component postgres-runtime postgres-dev)
  execute_process(COMMAND "${CMAKE_COMMAND}" --install "${LOCKDC_BINARY_DIR}"
    --prefix "${sdk}" --component ${component}
    RESULT_VARIABLE rc OUTPUT_VARIABLE output ERROR_VARIABLE error)
  if(NOT rc EQUAL 0)
    message(FATAL_ERROR "PostgreSQL install failed: ${output}\n${error}")
  endif()
endforeach()
file(RENAME "${sdk}" "${root}/relocated")
set(sdk "${root}/relocated")
lockdc_assert_pkgconfig_requires("${sdk}/lib/pkgconfig/lockdc-postgres.pc"
  "lockdc >= ${LOCKDC_COMPATIBLE_SINCE}, cpkt-postgres >= 18.6")
foreach(provider core db)
  if(provider STREQUAL "core")
    set(bundle cpkt)
  else()
    set(bundle cpktdb)
  endif()
  file(SHA256 "${LOCKDC_EXTERNAL_ROOT}/${bundle}/install/share/cpkt/packages/${provider}.json" expected)
  file(SHA256 "${sdk}/share/doc/liblockdc_postgres/sdk-provenance/${provider}.json" actual)
  if(NOT expected STREQUAL actual)
    message(FATAL_ERROR "Installed ${provider} SDK provenance differs from the consumed SDK")
  endif()
endforeach()
foreach(license cpkt cpktdb postgresql openldap cyrus-sasl krb5 curl openssl zlib nghttp2 libssh2)
  if(NOT EXISTS "${sdk}/share/doc/liblockdc_postgres/licenses/${license}/LICENSE")
    message(FATAL_ERROR "Provider license missing: ${license}")
  endif()
endforeach()
set(dist "${root}/dist")
execute_process(COMMAND "${CMAKE_COMMAND}" -DLOCKDC_ROOT=${LOCKDC_ROOT}
    -DLOCKDC_BINARY_DIR=${LOCKDC_BINARY_DIR} -DLOCKDC_DIST_DIR=${dist}
    -P "${LOCKDC_ROOT}/cmake/package_archive.cmake"
    RESULT_VARIABLE rc OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT rc EQUAL 0)
  message(FATAL_ERROR "PostgreSQL archive assembly failed\n${output}\n${error}")
endif()
include("${LOCKDC_BINARY_DIR}/package-metadata.cmake")
set(core_name "liblockdc-${LOCKDC_VERSION}-${LOCKDC_TARGET_ID}")
set(provider_name "liblockdc-postgres-${LOCKDC_VERSION}-${LOCKDC_TARGET_ID}")
set(extract "${root}/archive-extract")
file(MAKE_DIRECTORY "${extract}")
foreach(package ${core_name} ${provider_name})
  if(NOT EXISTS "${dist}/${package}.tar.gz")
    message(FATAL_ERROR "Missing selected archive: ${package}")
  endif()
  execute_process(COMMAND "${CMAKE_COMMAND}" -E tar xf "${dist}/${package}.tar.gz"
    WORKING_DIRECTORY "${extract}" RESULT_VARIABLE rc)
  if(NOT rc EQUAL 0)
    message(FATAL_ERROR "Cannot extract ${package}")
  endif()
endforeach()
file(RENAME "${extract}/${core_name}" "${root}/relocated-core-archive")
file(RENAME "${extract}/${provider_name}" "${root}/relocated-provider-archive")
set(core_sdk "${root}/relocated-core-archive")
set(sdk "${root}/relocated-provider-archive")
lockdc_assert_pkgconfig_requires("${sdk}/lib/pkgconfig/lockdc-postgres.pc"
  "lockdc >= ${LOCKDC_COMPATIBLE_SINCE}, cpkt-postgres >= 18.6")
foreach(public_doc CHANGELOG.md docs/postgres.md docs/xa.md docs/lua.md)
  get_filename_component(doc_name "${public_doc}" NAME)
  set(packaged_doc "${sdk}/share/doc/liblockdc_postgres/${doc_name}")
  if(NOT EXISTS "${packaged_doc}")
    message(FATAL_ERROR "Provider archive is missing documentation: ${doc_name}")
  endif()
  file(SHA256 "${LOCKDC_ROOT}/${public_doc}" expected_doc_digest)
  file(SHA256 "${packaged_doc}" packaged_doc_digest)
  if(NOT expected_doc_digest STREQUAL packaged_doc_digest)
    message(FATAL_ERROR "Provider archive contains stale documentation: ${doc_name}")
  endif()
endforeach()
foreach(provider core db)
  if(provider STREQUAL "core")
    set(bundle cpkt)
  else()
    set(bundle cpktdb)
  endif()
  file(SHA256 "${LOCKDC_EXTERNAL_ROOT}/${bundle}/install/share/cpkt/packages/${provider}.json" expected)
  file(SHA256 "${sdk}/share/doc/liblockdc_postgres/sdk-provenance/${provider}.json" actual)
  if(NOT expected STREQUAL actual)
    message(FATAL_ERROR "Archived ${provider} SDK provenance changed")
  endif()
  file(READ "${sdk}/share/doc/liblockdc_postgres/sdk-provenance/${provider}.json" provider_manifest)
  string(JSON ${provider}_release GET "${provider_manifest}" release_version)
endforeach()
foreach(license cpkt cpktdb postgresql openldap cyrus-sasl krb5 curl openssl zlib nghttp2 libssh2)
  if(NOT EXISTS "${sdk}/share/doc/liblockdc_postgres/licenses/${license}/LICENSE")
    message(FATAL_ERROR "Archived provider license missing: ${license}")
  endif()
endforeach()
if(EXISTS "${sdk}/include/lc/lc.h" OR EXISTS "${sdk}/lib/liblockdc.a" OR
   EXISTS "${sdk}/lib/libpq.a" OR EXISTS "${sdk}/lib/cmake/lockdc")
  message(FATAL_ERROR "Provider archive bundles core/native SDK payload")
endif()
if(EXISTS "${core_sdk}/include/lc/postgres.h" OR EXISTS "${core_sdk}/lib/liblockdc_postgres.a")
  message(FATAL_ERROR "Core archive bundles optional provider payload")
endif()
foreach(required lib/liblockdc_postgres.a lib/liblockdc_postgres.so
    include/lc/postgres.h lib/cmake/lockdc_postgres/lockdc_postgresConfig.cmake
    lib/pkgconfig/lockdc-postgres.pc share/lockdc_postgres/package-metadata.cmake)
  if(NOT EXISTS "${sdk}/${required}")
    message(FATAL_ERROR "Provider archive is missing ${required}")
  endif()
endforeach()
include("${sdk}/share/lockdc_postgres/package-metadata.cmake")
set(notices_path "${sdk}/share/doc/liblockdc_postgres/lockdc-postgres-notices.txt")
file(READ "${notices_path}" notices)
string(FIND "${notices}" "Consumed SDK releases: cpkt ${core_release}, cpktdb ${db_release}." version_notice)
if(NOT LOCKDC_POSTGRES_CPKT_VERSION STREQUAL core_release
   OR NOT LOCKDC_POSTGRES_CPKTDB_VERSION STREQUAL db_release OR version_notice EQUAL -1)
  message(FATAL_ERROR "Archived PostgreSQL SDK versions differ from the selected SDK manifests")
endif()
execute_process(COMMAND "${CMAKE_COMMAND}" -DLOCKDC_ROOT=${LOCKDC_ROOT}
    -DLOCKDC_BINARY_DIR=${LOCKDC_BINARY_DIR} -DLOCKDC_DIST_DIR=${dist}
    -P "${LOCKDC_ROOT}/cmake/package_checksums.cmake"
    RESULT_VARIABLE rc OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT rc EQUAL 0)
  message(FATAL_ERROR "Provider checksum generation failed\n${output}\n${error}")
endif()
file(READ "${dist}/liblockdc-${LOCKDC_VERSION}-CHECKSUMS" checksums)
string(FIND "${checksums}" "${provider_name}.tar.gz" selected_checksum)
if(selected_checksum EQUAL -1)
  message(FATAL_ERROR "Optional provider archive is absent from release checksums")
endif()
set(source "${root}/consumer")
file(MAKE_DIRECTORY "${source}")
file(WRITE "${source}/main.c" [=[
#include <lc/postgres.h>
int main(void) {
  lc_xa_connection_view view;
  lc_postgres *resource = (lc_postgres *)1;
  lc_postgres_config config;
  lc_xa_coordinator *coordinator = (lc_xa_coordinator *)1;
  const lc_xa_driver *driver = lc_postgres_driver();
  config.resource_id = "invalid";
  config.connection_info = "host=/invalid";
  lc_xa_connection_view_init(&view);
  return driver->size != sizeof(*driver) || driver->abi_version != LC_XA_DRIVER_ABI ||
         view.size != sizeof(view) || view.abi_version != LC_XA_CONNECTION_VIEW_ABI ||
         lc_postgres_open(0, &config, &resource, 0) != LC_ERR_INVALID ||
         resource != 0 || lc_xa_coordinator_open(0, 0, &coordinator, 0) != LC_ERR_INVALID ||
         coordinator != 0 || cpkt_postgres_library_version() < 180000;
}
]=])
file(WRITE "${source}/main.cpp" [=[
#include <lc/postgres.h>
int main() {
  lc_xa_connection_view view = {};
  lc_postgres_wait wait = {};
  lc_xa_coordinator *coordinator = 0;
  const lc_xa_driver *driver = lc_postgres_driver();
  lc_xa_connection_view_init(&view);
  return driver->size != sizeof(*driver) || driver->abi_version != LC_XA_DRIVER_ABI ||
         view.size != sizeof(view) || view.abi_version != LC_XA_CONNECTION_VIEW_ABI ||
         lc_postgres_operation_wait(0, &wait, 0) != LC_ERR_INVALID ||
         lc_xa_coordinator_open(0, 0, &coordinator, 0) != LC_ERR_INVALID ||
         cpkt_postgres_library_version() < 180000;
}
]=])
file(WRITE "${source}/CMakeLists.txt" [=[
cmake_minimum_required(VERSION 3.21)
project(postgres_sdk_consumer C CXX)
list(APPEND CMAKE_FIND_ROOT_PATH ${CMAKE_PREFIX_PATH})
find_package(lockdc_postgres ${LOCKDC_SDK_FLOOR} CONFIG REQUIRED COMPONENTS static shared)
if(NOT lockdc_VERSION VERSION_EQUAL LOCKDC_SDK_VERSION)
  message(FATAL_ERROR "PostgreSQL did not select the expected core SDK ${LOCKDC_SDK_VERSION}")
endif()
find_package(lockdc ${LOCKDC_SDK_VERSION} EXACT CONFIG REQUIRED COMPONENTS static shared)
foreach(variant static shared)
  foreach(language c cpp)
    add_executable(consumer_${variant}_${language} main.${language})
    set_target_properties(consumer_${variant}_${language} PROPERTIES
      C_STANDARD 90 C_STANDARD_REQUIRED YES C_EXTENSIONS NO
      CXX_STANDARD 98 CXX_STANDARD_REQUIRED YES CXX_EXTENSIONS NO
      SKIP_BUILD_RPATH TRUE)
    target_compile_options(consumer_${variant}_${language} PRIVATE -Wall -Wextra -Werror -pedantic-errors)
    target_link_libraries(consumer_${variant}_${language} PRIVATE lockdc::postgres_${variant})
    target_link_options(consumer_${variant}_${language} PRIVATE ${PROBE_RUNTIME_FLAGS})
    target_link_options(consumer_${variant}_${language} PRIVATE ${SANITIZER_OPTIONS})
  endforeach()
endforeach()
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND NOT SANITIZER_OPTIONS)
  add_executable(consumer_fully_static main.c)
  set_target_properties(consumer_fully_static PROPERTIES
    C_STANDARD 90 C_STANDARD_REQUIRED YES C_EXTENSIONS NO)
  target_compile_options(consumer_fully_static PRIVATE -Wall -Wextra -Werror -pedantic-errors)
  target_link_libraries(consumer_fully_static PRIVATE lockdc::postgres_static)
  target_link_options(consumer_fully_static PRIVATE -static)
endif()
]=])
get_filename_component(compiler_dir "${CMAKE_C_COMPILER}" DIRECTORY)
get_filename_component(compiler_name "${CMAKE_C_COMPILER}" NAME)
string(REGEX REPLACE "gcc$" "c++" cxx_name "${compiler_name}")
set(prefixes "${sdk};${core_sdk}")
foreach(component cpkt cpktdb pslog lonejson liblql)
  list(APPEND prefixes "${LOCKDC_EXTERNAL_ROOT}/${component}/install")
endforeach()
lockdc_resolve_bootlin_runtime("${CMAKE_SYSROOT}" "${LOCKDC_EXTERNAL_ROOT}"
    "${sdk}/lib" loader runtime_dirs)
list(APPEND runtime_dirs "${core_sdk}/lib")
lockdc_bootlin_runtime_link_flags("${loader}" "${runtime_dirs}" runtime_flags)
execute_process(COMMAND "${CMAKE_COMMAND}" -S "${source}" -B "${root}/build"
    "-DCMAKE_TOOLCHAIN_FILE=${CMAKE_TOOLCHAIN_FILE}"
    "-DCMAKE_CXX_COMPILER=${compiler_dir}/${cxx_name}"
    "-DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}"
    "-DCMAKE_C_FLAGS=${CMAKE_C_FLAGS}"
    "-DCMAKE_C_FLAGS_DEBUG=${CMAKE_C_FLAGS_DEBUG}"
    "-DCMAKE_C_FLAGS_RELEASE=${CMAKE_C_FLAGS_RELEASE}"
    "-DCMAKE_C_FLAGS_RELWITHDEBINFO=${CMAKE_C_FLAGS_RELWITHDEBINFO}"
    "-DCMAKE_C_FLAGS_MINSIZEREL=${CMAKE_C_FLAGS_MINSIZEREL}"
    "-DCMAKE_CXX_FLAGS=${CMAKE_CXX_FLAGS}"
    "-DCMAKE_CXX_FLAGS_DEBUG=${CMAKE_CXX_FLAGS_DEBUG}"
    "-DCMAKE_EXE_LINKER_FLAGS=${CMAKE_EXE_LINKER_FLAGS}"
    "-DLOCKDC_SDK_VERSION=${LOCKDC_VERSION}"
    "-DLOCKDC_SDK_FLOOR=${LOCKDC_COMPATIBLE_SINCE}"
    "-DSANITIZER_OPTIONS=${sanitizer_options}"
    "-DCMAKE_PREFIX_PATH=${prefixes}" "-DPROBE_RUNTIME_FLAGS=${runtime_flags}"
    RESULT_VARIABLE rc OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT rc EQUAL 0)
  message(FATAL_ERROR "Relocated PostgreSQL configure failed\n${output}\n${error}")
endif()

set(wrong_abi_sdk "${root}/wrong-abi-core")
file(COPY "${core_sdk}/include" "${core_sdk}/lib" DESTINATION "${wrong_abi_sdk}")
file(READ "${wrong_abi_sdk}/include/lc/version.h" core_header)
math(EXPR wrong_abi "${LOCKDC_ABI_VERSION} + 1")
string(REPLACE "#define LC_ABI_VERSION ${LOCKDC_ABI_VERSION}"
  "#define LC_ABI_VERSION ${wrong_abi}" core_header "${core_header}")
file(WRITE "${wrong_abi_sdk}/include/lc/version.h" "${core_header}")
set(static_provider "${root}/static-provider")
file(MAKE_DIRECTORY "${static_provider}/lib")
file(COPY "${sdk}/lib/cmake" "${sdk}/lib/liblockdc_postgres.a"
  DESTINATION "${static_provider}/lib")
file(COPY "${sdk}/include" DESTINATION "${static_provider}")
set(shared_core "${root}/shared-only-core")
file(MAKE_DIRECTORY "${shared_core}/lib")
file(COPY "${core_sdk}/include" DESTINATION "${shared_core}")
file(COPY "${core_sdk}/lib/cmake"
  "${core_sdk}/lib/${LOCKDC_SHARED_LIB_NAME}"
  "${core_sdk}/lib/${LOCKDC_SHARED_SONAME}"
  "${core_sdk}/lib/${LOCKDC_SHARED_LINK_NAME}"
  DESTINATION "${shared_core}/lib")

file(MAKE_DIRECTORY "${root}/abi-probe")
file(WRITE "${root}/abi-probe/CMakeLists.txt" [=[
cmake_minimum_required(VERSION 3.21)
project(postgres_core_abi C)
list(APPEND CMAKE_FIND_ROOT_PATH ${CMAKE_PREFIX_PATH})

if(scenario STREQUAL "wrong-core" OR scenario STREQUAL "wrong-static")
  if(scenario STREQUAL "wrong-static")
    find_package(lockdc "${LOCKDC_SDK_FLOOR}" CONFIG REQUIRED COMPONENTS static shared)
    set_property(TARGET lockdc::static PROPERTY INTERFACE_INCLUDE_DIRECTORIES "${wrong_core_include}")
  endif()
  # CpktPostgres requires OpenLDAP even for a quiet lookup.
  set(CMAKE_DISABLE_FIND_PACKAGE_OpenLDAP TRUE)
  find_package(lockdc_postgres "${LOCKDC_SDK_FLOOR}" CONFIG QUIET COMPONENTS static shared)
  if(NOT lockdc_CONFIG STREQUAL "${expected_core_config}")
    message(FATAL_ERROR "ABI probe selected the wrong core config: ${lockdc_CONFIG}")
  endif()
  if(lockdc_postgres_FOUND OR lockdc_postgres_static_FOUND OR lockdc_postgres_shared_FOUND
     OR TARGET lockdc::postgres_static OR TARGET lockdc::postgres_shared)
    message(FATAL_ERROR "PostgreSQL package accepted a core with the wrong ABI")
  endif()
  if(NOT lockdc_postgres_NOT_FOUND_MESSAGE MATCHES "core ABI [0-9]+\\. The selected lockdc::static headers")
    message(FATAL_ERROR "The provider did not report the incompatible static core ABI")
  endif()
  if(DEFINED CpktPostgres_CONFIG)
    message(FATAL_ERROR "An incompatible core must be rejected before finding CpktPostgres")
  endif()
  return()
endif()

if(scenario STREQUAL "no-common-variant")
  find_package(lockdc "${LOCKDC_SDK_FLOOR}" CONFIG REQUIRED COMPONENTS shared)
  if(TARGET lockdc::static)
    message(FATAL_ERROR "Shared-only core fixture exposed a static target")
  endif()
  find_package(lockdc_postgres "${LOCKDC_SDK_FLOOR}" CONFIG QUIET)
  if(lockdc_postgres_FOUND OR TARGET lockdc::postgres_static OR TARGET lockdc::postgres_shared)
    message(FATAL_ERROR "PostgreSQL package reported success without a usable variant")
  endif()
  if(NOT lockdc_postgres_NOT_FOUND_MESSAGE MATCHES "no provider library with a compatible lockdc core target")
    message(FATAL_ERROR "The provider did not report the lack of a compatible variant")
  endif()
  return()
endif()

find_package(lockdc "${LOCKDC_SDK_FLOOR}" CONFIG REQUIRED COMPONENTS static shared)
if(scenario STREQUAL "build-interface")
  foreach(variant static shared)
    set_property(TARGET lockdc::${variant} PROPERTY INTERFACE_INCLUDE_DIRECTORIES
      "$<BUILD_INTERFACE:${lockdc_INCLUDE_DIR}>"
      "$<INSTALL_INTERFACE:${wrong_core_include}>")
  endforeach()
  find_package(lockdc_postgres "${LOCKDC_SDK_FLOOR}" CONFIG REQUIRED COMPONENTS static shared)
  if(NOT TARGET lockdc::postgres_static OR NOT TARGET lockdc::postgres_shared)
    message(FATAL_ERROR "Compatible build-interface core did not provide both PostgreSQL targets")
  endif()
  return()
endif()

# Simulate an existing import whose shared core came from the other SDK.
set_property(TARGET lockdc::shared PROPERTY INTERFACE_INCLUDE_DIRECTORIES "${wrong_core_include}")
if(scenario STREQUAL "lookup-retry")
  find_package(lockdc_postgres "${LOCKDC_SDK_FLOOR}" CONFIG QUIET COMPONENTS static shared)
  if(lockdc_postgres_FOUND OR lockdc_postgres_static_FOUND OR lockdc_postgres_shared_FOUND
     OR TARGET lockdc::postgres_static OR TARGET lockdc::postgres_shared)
    message(FATAL_ERROR "A rejected PostgreSQL SDK exposed a provider target")
  endif()
  if(NOT lockdc_postgres_NOT_FOUND_MESSAGE MATCHES "core ABI.*lockdc::shared")
    message(FATAL_ERROR "The rejected lookup did not report the incompatible shared core ABI")
  endif()
  set(lockdc_postgres_DIR "${static_provider}/lib/cmake/lockdc_postgres")
endif()
find_package(lockdc_postgres "${LOCKDC_SDK_FLOOR}" CONFIG REQUIRED
  COMPONENTS static OPTIONAL_COMPONENTS shared)
if(NOT lockdc_postgres_static_FOUND OR NOT TARGET lockdc::postgres_static
   OR TARGET lockdc::postgres_shared OR lockdc_postgres_shared_FOUND)
  message(FATAL_ERROR "Only the PostgreSQL static component should be available")
endif()
if(scenario STREQUAL "lookup-retry")
  get_target_property(configurations lockdc::postgres_static IMPORTED_CONFIGURATIONS)
  list(GET configurations 0 configuration)
  get_target_property(selected_archive lockdc::postgres_static IMPORTED_LOCATION_${configuration})
  if(NOT selected_archive STREQUAL "${static_provider}/lib/liblockdc_postgres.a")
    message(FATAL_ERROR "Second lookup selected the wrong static archive: ${selected_archive}")
  endif()
elseif(scenario STREQUAL "wrong-shared")
  find_package(lockdc_postgres "${LOCKDC_SDK_FLOOR}" CONFIG QUIET COMPONENTS shared)
  if(lockdc_postgres_FOUND OR TARGET lockdc::postgres_shared
     OR NOT lockdc_postgres_NOT_FOUND_MESSAGE MATCHES "core ABI.*lockdc::shared")
    message(FATAL_ERROR "Required shared component did not report its incompatible core ABI")
  endif()
endif()
]=])
set(abi_failures "")
foreach(scenario wrong-core wrong-static static-only wrong-shared build-interface no-common-variant lookup-retry)
  set(core_prefix "${core_sdk}")
  set(provider_prefix "${sdk}")
  if(scenario STREQUAL "wrong-core")
    set(core_prefix "${wrong_abi_sdk}")
  elseif(scenario STREQUAL "no-common-variant")
    set(core_prefix "${shared_core}")
    set(provider_prefix "${static_provider}")
  elseif(scenario STREQUAL "static-only")
    set(provider_prefix "${static_provider}")
  endif()
  execute_process(COMMAND "${CMAKE_COMMAND}" -S "${root}/abi-probe" -B "${root}/abi-${scenario}"
      "-DCMAKE_TOOLCHAIN_FILE=${CMAKE_TOOLCHAIN_FILE}"
      "-DCMAKE_PREFIX_PATH=${prefixes}" "-DLOCKDC_SDK_FLOOR=${LOCKDC_COMPATIBLE_SINCE}"
      "-Dlockdc_ROOT=${core_sdk}" "-Dlockdc_DIR=${core_prefix}/lib/cmake/lockdc"
      "-Dlockdc_postgres_DIR=${provider_prefix}/lib/cmake/lockdc_postgres"
      "-Dexpected_core_config=${core_prefix}/lib/cmake/lockdc/lockdcConfig.cmake"
      "-Dwrong_core_include=${wrong_abi_sdk}/include" "-Dstatic_provider=${static_provider}"
      "-Dscenario=${scenario}"
      RESULT_VARIABLE rc OUTPUT_VARIABLE output ERROR_VARIABLE error)
  if(NOT rc EQUAL 0)
    string(APPEND abi_failures "\n${scenario}:\n${output}\n${error}")
  endif()
endforeach()
if(abi_failures)
  message(FATAL_ERROR "PostgreSQL core ABI checks failed\n${abi_failures}")
endif()

execute_process(COMMAND "${CMAKE_COMMAND}" --build "${root}/build" --parallel 1
    RESULT_VARIABLE rc OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT rc EQUAL 0)
  message(FATAL_ERROR "Relocated PostgreSQL link failed\n${output}\n${error}")
endif()
foreach(variant static shared)
  foreach(language c cpp)
    execute_process(COMMAND "${root}/build/consumer_${variant}_${language}"
        RESULT_VARIABLE rc OUTPUT_VARIABLE output ERROR_VARIABLE error)
    if(NOT rc EQUAL 0)
      message(FATAL_ERROR "${variant}/${language} consumer failed\n${output}\n${error}")
    endif()
  endforeach()
endforeach()
if(NOT LOCKDC_SANITIZER_INSTRUMENTED)
  if(NOT EXISTS "${root}/build/consumer_fully_static")
    message(FATAL_ERROR "Required fully static consumer was not produced")
  endif()
  execute_process(COMMAND "${root}/build/consumer_fully_static"
    RESULT_VARIABLE rc OUTPUT_VARIABLE output ERROR_VARIABLE error)
  if(NOT rc EQUAL 0)
    message(FATAL_ERROR "Fully static PostgreSQL consumer failed\n${output}\n${error}")
  endif()
  lockdc_import_cmake_cache_value("${LOCKDC_BINARY_DIR}" CMAKE_READELF)
  execute_process(COMMAND "${CMAKE_READELF}" -l -d "${root}/build/consumer_fully_static"
    RESULT_VARIABLE rc OUTPUT_VARIABLE elf ERROR_VARIABLE error)
  if(NOT rc EQUAL 0 OR elf MATCHES "INTERP|NEEDED")
    message(FATAL_ERROR "Fully static consumer has loader dependencies\n${elf}\n${error}")
  endif()
endif()
# The optional provider imports public core APIs only, never private helpers or
# native PostgreSQL symbols into the core's ABI. Existing core export test is separate.
execute_process(COMMAND "${CMAKE_NM}" -D --undefined-only
    "${sdk}/lib/liblockdc_postgres.so"
    RESULT_VARIABLE rc OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT rc EQUAL 0 OR output MATCHES "lc_pouch_|lc_client_handle_|lc_engine_")
  message(FATAL_ERROR "Provider imports a private core API\n${output}\n${error}")
endif()
