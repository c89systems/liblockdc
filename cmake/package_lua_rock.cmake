if(DEFINED LOCKDC_DIST_DIR AND NOT "${LOCKDC_DIST_DIR}" STREQUAL "")
    set(lockdc_input_dist_dir "${LOCKDC_DIST_DIR}")
endif()
if(EXISTS "${LOCKDC_BINARY_DIR}/package-metadata.cmake")
    include("${LOCKDC_BINARY_DIR}/package-metadata.cmake")
endif()
if(DEFINED lockdc_input_dist_dir)
    set(LOCKDC_DIST_DIR "${lockdc_input_dist_dir}")
elseif(NOT DEFINED LOCKDC_DIST_DIR OR "${LOCKDC_DIST_DIR}" STREQUAL "")
    set(LOCKDC_DIST_DIR "${LOCKDC_ROOT}/dist")
endif()
if(NOT DEFINED LOCKDC_ROOT OR "${LOCKDC_ROOT}" STREQUAL "")
    message(FATAL_ERROR "LOCKDC_ROOT is required")
endif()
if(NOT DEFINED LOCKDC_BINARY_DIR OR "${LOCKDC_BINARY_DIR}" STREQUAL "")
    message(FATAL_ERROR "LOCKDC_BINARY_DIR is required")
endif()
include("${CMAKE_CURRENT_LIST_DIR}/LcGeneratedPath.cmake")

include("${CMAKE_CURRENT_LIST_DIR}/LcArchive.cmake")
find_program(LOCKDC_ZIP_BIN NAMES zip REQUIRED)

file(GLOB lockdc_generated_rockspec "${LOCKDC_BINARY_DIR}/lockdc-*-1.rockspec")
list(LENGTH lockdc_generated_rockspec lockdc_generated_rockspec_count)
if(NOT lockdc_generated_rockspec_count EQUAL 1)
    message(FATAL_ERROR "expected one generated lockdc rockspec in ${LOCKDC_BINARY_DIR}")
endif()
list(GET lockdc_generated_rockspec 0 lockdc_generated_rockspec_path)

set(lockdc_lua_stage_root "${LOCKDC_BINARY_DIR}/lua-package")
set(lockdc_lua_stage_workdir "${lockdc_lua_stage_root}/work")
set(lockdc_lua_source_root_name "liblockdc-lua-${LOCKDC_VERSION}")
set(lockdc_lua_source_root "${lockdc_lua_stage_root}/${lockdc_lua_source_root_name}")
set(lockdc_lua_source_archive_base "${lockdc_lua_stage_workdir}/${lockdc_lua_source_root_name}.tar")
set(lockdc_lua_source_archive_path "${lockdc_lua_source_archive_base}.gz")
get_filename_component(lockdc_lua_source_archive_name "${lockdc_lua_source_archive_path}" NAME)

lockdc_assert_generated_path("${LOCKDC_ROOT}" "${LOCKDC_BINARY_DIR}")
lockdc_assert_generated_path("${LOCKDC_ROOT}" "${LOCKDC_DIST_DIR}")
lockdc_assert_generated_path("${LOCKDC_ROOT}" "${lockdc_lua_stage_root}")
file(REMOVE_RECURSE "${lockdc_lua_stage_root}")
file(MAKE_DIRECTORY "${lockdc_lua_stage_workdir}")
file(MAKE_DIRECTORY "${lockdc_lua_source_root}/lua/lockdc")
file(MAKE_DIRECTORY "${lockdc_lua_source_root}/src/lua")
file(MAKE_DIRECTORY "${lockdc_lua_source_root}/scripts")
file(MAKE_DIRECTORY "${lockdc_lua_source_root}/include/lc")
file(MAKE_DIRECTORY "${LOCKDC_DIST_DIR}")

file(COPY "${LOCKDC_ROOT}/lua/lockdc/init.lua" DESTINATION "${lockdc_lua_source_root}/lua/lockdc")
file(COPY "${LOCKDC_ROOT}/src/lua/lockdc_lua.c" DESTINATION "${lockdc_lua_source_root}/src/lua")
file(COPY
    "${LOCKDC_ROOT}/src/lua/lockdc_collections_lua.c"
    "${LOCKDC_ROOT}/src/lua/lockdc_xa_lua.c"
    "${LOCKDC_ROOT}/src/lua/lockdc_xa_resource_lua.c"
    "${LOCKDC_ROOT}/src/lua/lockdc_xa_provider_lua.c"
    "${LOCKDC_ROOT}/src/lua/lockdc_lua.h"
    "${LOCKDC_ROOT}/src/lua/lockdc_lua_internal.h"
    "${LOCKDC_ROOT}/src/lua/lockdc_postgres_lua.c"
    "${LOCKDC_ROOT}/src/lua/lockdc_postgres_lua.h"
    DESTINATION "${lockdc_lua_source_root}/src/lua")
file(COPY "${LOCKDC_ROOT}/scripts/build_lua_rock.sh" DESTINATION "${lockdc_lua_source_root}/scripts")
file(COPY "${LOCKDC_ROOT}/scripts/build_postgres_lua_rock.sh" DESTINATION "${lockdc_lua_source_root}/scripts")
file(COPY "${LOCKDC_ROOT}/scripts/assert_generated_path.sh" DESTINATION "${lockdc_lua_source_root}/scripts")
file(COPY "${LOCKDC_ROOT}/include/lc/lc.h" DESTINATION "${lockdc_lua_source_root}/include/lc")
file(COPY "${LOCKDC_ROOT}/include/lc/postgres.h" DESTINATION "${lockdc_lua_source_root}/include/lc")
file(COPY "${LOCKDC_ROOT}/LICENSE" DESTINATION "${lockdc_lua_source_root}")
file(COPY "${LOCKDC_ROOT}/README.md" DESTINATION "${lockdc_lua_source_root}")
file(COPY "${LOCKDC_ROOT}/CHANGELOG.md" DESTINATION "${lockdc_lua_source_root}")
file(COPY "${LOCKDC_ROOT}/lockdc.rockspec.in" DESTINATION "${lockdc_lua_source_root}")
file(COPY "${LOCKDC_ROOT}/lockdc-postgres.rockspec.in" DESTINATION "${lockdc_lua_source_root}")
# Ship the facade's durable API guides and runnable examples, using an explicit
# guide list so investigations and temporary release notes cannot enter a rock.
include("${CMAKE_CURRENT_LIST_DIR}/LcPublicGuides.cmake")
file(GLOB lockdc_lua_example_sources RELATIVE "${LOCKDC_ROOT}"
    "${LOCKDC_ROOT}/examples/lua/*.lua")
set(lockdc_lua_documentation_sources ${lockdc_public_guides} ${lockdc_lua_example_sources})
foreach(lockdc_lua_doc IN LISTS lockdc_lua_documentation_sources)
    get_filename_component(lockdc_lua_doc_dir "${lockdc_lua_doc}" DIRECTORY)
    file(COPY "${LOCKDC_ROOT}/${lockdc_lua_doc}"
        DESTINATION "${lockdc_lua_source_root}/${lockdc_lua_doc_dir}")
endforeach()
file(WRITE "${lockdc_lua_source_root}/VERSION" "${LOCKDC_VERSION}\n")
file(WRITE "${lockdc_lua_source_root}/RELEASE_MANIFEST"
    "LICENSE\n"
    "README.md\n"
    "CHANGELOG.md\n"
    "RELEASE_MANIFEST\n"
    "VERSION\n"
    "include/lc/lc.h\n"
    "include/lc/postgres.h\n"
    "lockdc.rockspec.in\n"
    "lockdc-postgres.rockspec.in\n"
    "lua/lockdc/init.lua\n"
    "scripts/assert_generated_path.sh\n"
    "scripts/build_lua_rock.sh\n"
    "scripts/build_postgres_lua_rock.sh\n"
    "src/lua/lockdc_lua.c\n"
    "src/lua/lockdc_collections_lua.c\n"
    "src/lua/lockdc_xa_lua.c\n"
    "src/lua/lockdc_xa_resource_lua.c\n"
    "src/lua/lockdc_xa_provider_lua.c\n"
    "src/lua/lockdc_lua.h\n"
    "src/lua/lockdc_lua_internal.h\n"
    "src/lua/lockdc_postgres_lua.c\n"
    "src/lua/lockdc_postgres_lua.h\n")
foreach(lockdc_lua_doc IN LISTS lockdc_lua_documentation_sources)
    file(APPEND "${lockdc_lua_source_root}/RELEASE_MANIFEST" "${lockdc_lua_doc}\n")
endforeach()

lockdc_write_tarball("${lockdc_lua_stage_root}" "${lockdc_lua_source_root_name}"
    "${lockdc_lua_source_archive_path}")
file(COPY "${lockdc_lua_source_archive_path}" DESTINATION "${LOCKDC_DIST_DIR}")

# A source rock is a ZIP of the rockspec and its sibling source archive.
function(pack_lua_rockspec rockspec_path)
    get_filename_component(name "${rockspec_path}" NAME)
    string(REGEX REPLACE "[.]rockspec$" ".src.rock" rock "${name}")
    file(READ "${rockspec_path}" spec)
    string(REGEX REPLACE "source = \\{[^}]*\\}"
        "source = {\n  url = \"${lockdc_lua_source_archive_name}\",\n  dir = \"${lockdc_lua_source_root_name}\",\n}"
        spec "${spec}")
    file(WRITE "${lockdc_lua_stage_workdir}/${name}" "${spec}")
    file(CHMOD "${lockdc_lua_stage_workdir}/${name}" "${lockdc_lua_source_archive_path}"
        PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ WORLD_READ)
    # ZIP records local time. Exclude host UID/GID and extra timestamps.
    execute_process(
        COMMAND touch -d @946684800 "${name}" "${lockdc_lua_source_archive_name}"
        WORKING_DIRECTORY "${lockdc_lua_stage_workdir}"
        COMMAND_ERROR_IS_FATAL ANY)
    execute_process(
        COMMAND "${CMAKE_COMMAND}" -E env TZ=UTC "${LOCKDC_ZIP_BIN}" -X -q "${rock}"
                "${name}" "${lockdc_lua_source_archive_name}"
        WORKING_DIRECTORY "${lockdc_lua_stage_workdir}"
        COMMAND_ERROR_IS_FATAL ANY)
    file(COPY "${rockspec_path}" "${lockdc_lua_stage_workdir}/${rock}" DESTINATION "${LOCKDC_DIST_DIR}")
endfunction()
pack_lua_rockspec("${lockdc_generated_rockspec_path}")
if(LOCKDC_BUILD_POSTGRES)
    pack_lua_rockspec("${LOCKDC_BINARY_DIR}/lua-postgres/lockdc-postgres-${LOCKDC_VERSION}-1.rockspec")
endif()
