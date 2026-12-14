set(LOCKDC_VERSION_OVERRIDE "$ENV{LOCKDC_VERSION_OVERRIDE}" CACHE STRING
    "Override the detected liblockdc package version with an explicit semantic version.")

function(lc_detect_version out_var)
  set(source_dir "${CMAKE_CURRENT_SOURCE_DIR}")
  if(DEFINED LOCKDC_VERSION_SOURCE_DIR AND NOT LOCKDC_VERSION_SOURCE_DIR STREQUAL "")
    set(source_dir "${LOCKDC_VERSION_SOURCE_DIR}")
  endif()
  execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env
      "LOCKDC_VERSION_SOURCE_DIR=${source_dir}"
      "LOCKDC_VERSION_OVERRIDE=${LOCKDC_VERSION_OVERRIDE}"
      bash "${CMAKE_CURRENT_FUNCTION_LIST_DIR}/../scripts/release_version.sh"
    OUTPUT_VARIABLE version OUTPUT_STRIP_TRAILING_WHITESPACE
    COMMAND_ERROR_IS_FATAL ANY)
  set(${out_var} "${version}" PARENT_SCOPE)
endfunction()

function(lc_write_package_version_file output version compatible_since)
  write_basic_package_version_file("${output}.basic" VERSION "${version}"
    COMPATIBILITY AnyNewerVersion)
  file(READ "${output}.basic" version_check)
  file(CONFIGURE OUTPUT "${output}" CONTENT [=[
set(PACKAGE_VERSION "@version@")

if(NOT "${PACKAGE_FIND_VERSION}" STREQUAL "" AND
   PACKAGE_FIND_VERSION VERSION_LESS "@compatible_since@")
  set(PACKAGE_VERSION_COMPATIBLE FALSE)
  return()
endif()

@version_check@]=] @ONLY)
endfunction()
