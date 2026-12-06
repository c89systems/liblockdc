# Private tests and benchmarks for the container implementation in liblockdc.
if(NOT TARGET lc_static OR NOT lc_pouch_container_dir)
  return()
endif()

add_library(pouch_space_private INTERFACE)
target_include_directories(pouch_space_private INTERFACE ${lc_pouch_container_dir})
target_link_libraries(pouch_space_private INTERFACE lc_static)

if(LOCKDC_BUILD_TESTS OR CMAKE_SYSTEM_NAME STREQUAL "Darwin")
  add_executable(pouch_space_platform_test platform_test.c)
  target_include_directories(pouch_space_platform_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_platform_test PRIVATE pouch_space_private)
  lc_configure_c_test_target(pouch_space_platform_test)
  if(LOCKDC_BUILD_TESTS AND NOT CMAKE_SYSTEM_NAME STREQUAL "Darwin")
    add_test(NAME pouch_space_platform
      COMMAND pouch_space_platform_test ${CMAKE_CURRENT_BINARY_DIR})
    set_tests_properties(pouch_space_platform PROPERTIES TIMEOUT 90
      LABELS "unit;local;pouch-space")
  endif()
endif()

if(LOCKDC_BUILD_TESTS)
  add_executable(pouch_space_application_guard_test
    ${CMAKE_SOURCE_DIR}/tests/e2e/test_lc_pouch_guards.c)
  target_link_libraries(pouch_space_application_guard_test PRIVATE pouch_space_private)
  lc_configure_c_test_target(pouch_space_application_guard_test)
  if(NOT CMAKE_SYSTEM_NAME STREQUAL "Darwin")
    add_test(NAME pouch_space_application_guards
      COMMAND pouch_space_application_guard_test ${CMAKE_CURRENT_BINARY_DIR})
    set_tests_properties(pouch_space_application_guards PROPERTIES
      TIMEOUT 60 LABELS "unit;local;pouch-space")
  endif()
endif()

if(LOCKDC_BUILD_TESTS OR CMAKE_SYSTEM_NAME STREQUAL "Darwin")
  add_executable(pouch_space_coordination_test coordination_test.c)
  target_include_directories(pouch_space_coordination_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_coordination_test PRIVATE pouch_space_private)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_options(pouch_space_coordination_test PRIVATE
      "LINKER:--wrap=pthread_mutex_init"
      "LINKER:--wrap=lc_alloc_with_allocator"
      "LINKER:--wrap=lc_calloc_with_allocator"
      "LINKER:--wrap=lc_realloc_with_allocator"
      "LINKER:--wrap=lc_strdup_with_allocator")
  endif()
  lc_configure_c_test_target(pouch_space_coordination_test)
  if(LOCKDC_BUILD_TESTS AND NOT CMAKE_SYSTEM_NAME STREQUAL "Darwin")
    foreach(mode lifecycle root-lifetime large-offsets threads faults processes)
      add_test(NAME pouch_space_coordination_${mode}
        COMMAND pouch_space_coordination_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
      set_tests_properties(pouch_space_coordination_${mode} PROPERTIES TIMEOUT 120
        LABELS "unit;local;pouch-space")
    endforeach()
  endif()
endif()

if(LOCKDC_BUILD_TESTS OR CMAKE_SYSTEM_NAME STREQUAL "Darwin")
  add_executable(pouch_space_test space_test.c)
  target_include_directories(pouch_space_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_test PRIVATE pouch_space_private)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_options(pouch_space_test PRIVATE
      "LINKER:--wrap=lc_alloc_with_allocator"
      "LINKER:--wrap=lc_calloc_with_allocator"
      "LINKER:--wrap=lc_realloc_with_allocator"
      "LINKER:--wrap=lc_strdup_with_allocator")
  endif()
  lc_configure_c_test_target(pouch_space_test)
endif()

if(LOCKDC_BUILD_TESTS)
  add_executable(pouch_space_metadata_crypto_test metadata_crypto_test.c
    ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_metadata_crypto_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src)
  target_compile_definitions(pouch_space_metadata_crypto_test PRIVATE LOCKDC_TEST_BUILD=1)
  target_link_libraries(pouch_space_metadata_crypto_test PRIVATE pouch_space_test_support)
  lc_configure_c_test_target(pouch_space_metadata_crypto_test)
  if(NOT CMAKE_SYSTEM_NAME STREQUAL "Darwin")
    add_test(NAME pouch_space_metadata_crypto
      COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR})
    add_test(NAME pouch_space_metadata_private_format
      COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR}
        --private-format)
    add_test(NAME pouch_space_metadata_upgrade_format
      COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR}
        --upgrade-format)
    add_test(NAME pouch_space_metadata_upgrade_compacted
      COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR}
        --upgrade-compacted)
    add_test(NAME pouch_space_metadata_upgrade_compacted_checkpoint
      COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR}
        --upgrade-compacted-checkpoint)
    add_test(NAME pouch_space_metadata_upgrade_pinned
      COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR}
        --upgrade-pinned)
    foreach(state IN ITEMS active rotated missing without-cut
        checkpoint-tail checkpoint-interleaved checkpoint-missing)
      add_test(NAME pouch_space_metadata_upgrade_sparse_history_${state}
        COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR}
          --upgrade-sparse-history-${state})
      set_tests_properties(pouch_space_metadata_upgrade_sparse_history_${state}
        PROPERTIES TIMEOUT 30 LABELS "unit;local;pouch-space")
    endforeach()
    foreach(state IN ITEMS acknowledged missing)
      add_test(NAME pouch_space_metadata_upgrade_reclaimed_history_${state}
        COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR}
          --upgrade-reclaimed-history-${state})
      set_tests_properties(pouch_space_metadata_upgrade_reclaimed_history_${state}
        PROPERTIES TIMEOUT 30 LABELS "unit;local;pouch-space")
    endforeach()
    foreach(mode IN ITEMS upgrade-intact-history-tail
        upgrade-intact-history-interleaved upgrade-intact-history-acknowledged
        upgrade-intact-history-retained merge-intact-history-gap
        catalog-limits catalog-limits-shared upgrade-catalog-max
        backup-sparse-binary-history restore-growing-history
        backup-sparse-history-without-cut backup-sparse-history-from-checkpoint
        upgrade-compression-history upgrade-aborted-upload
        pinned-metadata-durable pinned-metadata-shared pinned-metadata-rollover)
      string(REPLACE "-" "_" test_suffix "${mode}")
      add_test(NAME pouch_space_metadata_${test_suffix}
        COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR} --${mode})
      set_tests_properties(pouch_space_metadata_${test_suffix} PROPERTIES
        TIMEOUT 30 LABELS "unit;local;pouch-space")
    endforeach()
    add_test(NAME pouch_space_metadata_upgrade_released_aborted_upload
      COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR}
        --upgrade-released-aborted-upload
        "${CMAKE_SOURCE_DIR}/tests/integration/fixtures/pouch-v0.32.0-aborted-upload.gz")
    set_tests_properties(pouch_space_metadata_upgrade_released_aborted_upload
      PROPERTIES TIMEOUT 30 LABELS "unit;local;pouch-space")
    add_test(NAME pouch_space_metadata_codec
      COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR} --codec)
    add_test(NAME pouch_space_metadata_checkpoint
      COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR}
        --checkpoint)
    add_test(NAME pouch_space_metadata_checkpoint_shared
      COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR}
        --checkpoint-shared)
    foreach(mode IN ITEMS checkpoint-torn checkpoint-bad-tag checkpoint-control
        checkpoint-certified compression-conversion retention-progress)
      string(REPLACE "-" "_" test_suffix "${mode}")
      add_test(NAME pouch_space_metadata_${test_suffix}
        COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR} --${mode})
      set_tests_properties(pouch_space_metadata_${test_suffix} PROPERTIES
        TIMEOUT 30 LABELS "unit;local;pouch-space")
    endforeach()
    add_test(NAME pouch_space_metadata_workspace
      COMMAND pouch_space_metadata_crypto_test ${CMAKE_CURRENT_BINARY_DIR}
        --workspace)
    set_tests_properties(pouch_space_metadata_crypto pouch_space_metadata_codec
      pouch_space_metadata_private_format
      pouch_space_metadata_upgrade_format pouch_space_metadata_upgrade_compacted
      pouch_space_metadata_upgrade_compacted_checkpoint pouch_space_metadata_upgrade_pinned
      pouch_space_metadata_workspace
      pouch_space_metadata_checkpoint pouch_space_metadata_checkpoint_shared PROPERTIES
      TIMEOUT 30 LABELS "unit;local;pouch-space")
  endif()

  foreach(backup_case archive cut state collection)
    set(backup_test pouch_space_backup_${backup_case})
    add_executable(${backup_test}_test backup_${backup_case}_test.c)
    target_include_directories(${backup_test}_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
    if(backup_case STREQUAL "state")
      target_compile_definitions(${backup_test}_test PRIVATE LOCKDC_TEST_BUILD=1)
      target_link_libraries(${backup_test}_test PRIVATE pouch_space_test_support)
    else()
      target_link_libraries(${backup_test}_test PRIVATE pouch_space_private)
    endif()
    lc_configure_c_test_target(${backup_test}_test)
    if(backup_case STREQUAL "collection")
      lc_wrap_unit_symbols(${backup_test}_test ps_pouch_state_open
        ps_collection_import_workspace fsync rename)
    endif()
    if(NOT CMAKE_SYSTEM_NAME STREQUAL "Darwin" OR NOT CMAKE_CROSSCOMPILING)
      add_test(NAME ${backup_test}
        COMMAND ${backup_test}_test ${CMAKE_CURRENT_BINARY_DIR})
      set_tests_properties(${backup_test} PROPERTIES TIMEOUT 30
        LABELS "unit;local;pouch-space")
    endif()
  endforeach()

  # Same owner sources against the existing logical-engine test library, so
  # logical expiry clocks never alter filesystem writer-heartbeat clocks.
  add_library(pouch_space_test_support INTERFACE)
  target_include_directories(pouch_space_test_support INTERFACE ${lc_pouch_container_dir})
  target_link_libraries(pouch_space_test_support INTERFACE lc_test_static lc::zlib_static)

  add_executable(pouch_space_lease_test lease_test.c ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_lease_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_compile_definitions(pouch_space_lease_test PRIVATE LOCKDC_TEST_BUILD=1)
  target_link_libraries(pouch_space_lease_test PRIVATE pouch_space_test_support)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_options(pouch_space_lease_test PRIVATE
      "LINKER:--wrap=fdatasync" "LINKER:--wrap=fsync" "LINKER:--wrap=lc_xid_new"
      "LINKER:--wrap=lc_alloc_with_allocator" "LINKER:--wrap=lc_calloc_with_allocator"
      "LINKER:--wrap=lc_realloc_with_allocator" "LINKER:--wrap=lc_strdup_with_allocator")
  endif()
  lc_configure_c_test_target(pouch_space_lease_test)

  add_executable(pouch_space_client_test client_test.c ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_client_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_client_test PRIVATE pouch_space_test_support)
  lc_wrap_unit_symbols(pouch_space_client_test fsync)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_options(pouch_space_client_test PRIVATE
      "LINKER:--wrap=pthread_mutex_init" "LINKER:--wrap=fdatasync"
      "LINKER:--wrap=lc_alloc_with_allocator" "LINKER:--wrap=lc_calloc_with_allocator"
      "LINKER:--wrap=lc_realloc_with_allocator" "LINKER:--wrap=lc_strdup_with_allocator")
  endif()
  lc_configure_c_test_target(pouch_space_client_test)

  add_executable(pouch_space_compaction_test compaction_test.c
    ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_compaction_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_compile_definitions(pouch_space_compaction_test PRIVATE LOCKDC_TEST_BUILD=1)
  target_link_libraries(pouch_space_compaction_test PRIVATE pouch_space_test_support)
  lc_configure_c_test_target(pouch_space_compaction_test)
endif()

if(LOCKDC_BUILD_TESTS)
  add_executable(pouch_space_collection_test collection_test.c
    ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_collection_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_collection_test PRIVATE pouch_space_private)
  lc_wrap_unit_symbols(pouch_space_collection_test
    lc_alloc_with_allocator lc_calloc_with_allocator lc_realloc_with_allocator
    lc_strdup_with_allocator fsync)
  lc_configure_c_test_target(pouch_space_collection_test)
endif()
set(pouch_space_collection_cases
  units unit-faults unit-concurrency records record-faults workspace
  workspace-faults walk walk-faults transform transform-concurrency)
set(pouch_space_collection_fault_cases transform-faults transform-prepare-faults)
set(pouch_space_collection_fault_timeout 180)
# Each codec/durability pair has four consecutive failure modes.
set(pouch_space_collection_fault_shard_starts 0 4 8 12)

if(CMAKE_SYSTEM_NAME STREQUAL "Darwin")
  add_custom_target(pouch_space_smoke
    DEPENDS pouch_space_platform_test pouch_space_coordination_test pouch_space_test)
  if(TARGET pouch_space_lease_test)
    add_dependencies(pouch_space_smoke pouch_space_lease_test
      pouch_space_client_test pouch_space_compaction_test
      pouch_space_backup_archive_test pouch_space_backup_cut_test
      pouch_space_backup_state_test pouch_space_backup_collection_test
      pouch_space_application_guard_test pouch_space_metadata_crypto_test)
    function(pouch_space_darwin_case name target timeout_seconds)
      if(NOT CMAKE_CROSSCOMPILING)
        add_test(NAME ${name} COMMAND ${target} ${CMAKE_CURRENT_BINARY_DIR} ${ARGN})
        set_tests_properties(${name} PROPERTIES TIMEOUT ${timeout_seconds}
          LABELS "unit;local;pouch-space" RUN_SERIAL TRUE)
      endif()
      string(JOIN " " command run_case "${name}" "${target}" ${ARGN})
      set(pouch_space_darwin_commands "${pouch_space_darwin_commands}${command}\n" PARENT_SCOPE)
      set(bundle_targets ${bundle_targets} "${target}" PARENT_SCOPE)
    endfunction()

    set(pouch_space_darwin_commands "")
    set(bundle_targets)
    pouch_space_darwin_case(pouch_space_platform pouch_space_platform_test 90)
    pouch_space_darwin_case(pouch_space_application_guards
      pouch_space_application_guard_test 60)
    pouch_space_darwin_case(pouch_space_metadata_crypto
      pouch_space_metadata_crypto_test 60)
    pouch_space_darwin_case(pouch_space_metadata_upgrade_format
      pouch_space_metadata_crypto_test 60 --upgrade-format)
    pouch_space_darwin_case(pouch_space_metadata_upgrade_compacted
      pouch_space_metadata_crypto_test 60 --upgrade-compacted)
    pouch_space_darwin_case(pouch_space_metadata_upgrade_compacted_checkpoint
      pouch_space_metadata_crypto_test 60 --upgrade-compacted-checkpoint)
    pouch_space_darwin_case(pouch_space_metadata_upgrade_pinned
      pouch_space_metadata_crypto_test 60 --upgrade-pinned)
    foreach(state IN ITEMS active rotated missing without-cut
        checkpoint-tail checkpoint-interleaved checkpoint-missing)
      pouch_space_darwin_case(pouch_space_metadata_upgrade_sparse_history_${state}
        pouch_space_metadata_crypto_test 60 --upgrade-sparse-history-${state})
    endforeach()
    foreach(state IN ITEMS acknowledged missing)
      pouch_space_darwin_case(pouch_space_metadata_upgrade_reclaimed_history_${state}
        pouch_space_metadata_crypto_test 60 --upgrade-reclaimed-history-${state})
    endforeach()
    foreach(mode IN ITEMS upgrade-intact-history-tail
        upgrade-intact-history-interleaved upgrade-intact-history-acknowledged
        upgrade-intact-history-retained merge-intact-history-gap
        catalog-limits catalog-limits-shared upgrade-catalog-max
        backup-sparse-binary-history restore-growing-history
        backup-sparse-history-without-cut backup-sparse-history-from-checkpoint
        upgrade-compression-history upgrade-aborted-upload
        pinned-metadata-durable pinned-metadata-shared pinned-metadata-rollover)
      string(REPLACE "-" "_" test_suffix "${mode}")
      pouch_space_darwin_case(pouch_space_metadata_${test_suffix}
        pouch_space_metadata_crypto_test 60 --${mode})
    endforeach()
    pouch_space_darwin_case(pouch_space_metadata_checkpoint_certified
      pouch_space_metadata_crypto_test 60 --checkpoint-certified)
    pouch_space_darwin_case(pouch_space_metadata_retention_progress
      pouch_space_metadata_crypto_test 60 --retention-progress)
    pouch_space_darwin_case(pouch_space_metadata_workspace
      pouch_space_metadata_crypto_test 60 --workspace)
    foreach(mode lifecycle root-lifetime large-offsets threads faults processes)
      pouch_space_darwin_case(pouch_space_coordination_${mode}
        pouch_space_coordination_test 120 ${mode})
    endforeach()
    foreach(mode
        commit crash-boundaries reopen reopen-ordering reopen-close-proof
        reopen-layout-rejection reopen-portable
        checkpoint-idempotence checkpoint-initialization checkpoint-covered-reopen
        root-covered-admission root-obligations
        standing-capacity standing-deletion native-metadata-shared-reserve
        budget-capacity value-budget-capacity value-budget-concurrency value-budget-process
        stream-recovery stream-pieces stream-piece-repair stream-commit metadata-growth
        namespace-repack namespace-repack-concurrency namespace-repack-shared-refresh
        namespace-repack-churn)
      pouch_space_darwin_case(pouch_space_${mode} pouch_space_test 240 ${mode})
    endforeach()
    foreach(sync RANGE 0 1)
      foreach(group RANGE 0 1)
        pouch_space_darwin_case(pouch_space_reopen-sanitize_${sync}_${group}
          pouch_space_test 120 reopen-sanitize ${sync} ${group})
      endforeach()
    endforeach()
    foreach(mode checkpoint-retire-select checkpoint-retire-shared checkpoint-retire-live checkpoint-inline-cleanup)
      foreach(sync RANGE 0 1)
        foreach(reader_shared RANGE 0 1)
          pouch_space_darwin_case(pouch_space_${mode}_${sync}_${reader_shared}
            pouch_space_test 60 ${mode} ${sync} ${reader_shared})
        endforeach()
      endforeach()
    endforeach()
    foreach(mode shared-authority shared-queue-delivery shared-queue-transaction
        shared-outbox-handoff shared-outbox-recovery shared-outbox-completion
        release-barrier recovery-retirement stage-barrier stage-delete-renew
        state-commit-time)
      pouch_space_darwin_case(pouch_space_lease_${mode} pouch_space_lease_test 240 ${mode})
    endforeach()
    foreach(mode shared-messaging-capacity shared-lease-pressure shared-queue-pressure shared-outbox-pressure)
      foreach(codec 0 3)
        foreach(sync 0 1)
          pouch_space_darwin_case(pouch_space_lease_${mode}_${codec}_${sync}
            pouch_space_lease_test 240 ${mode} ${codec} ${sync})
        endforeach()
      endforeach()
    endforeach()
    foreach(codec 0 3)
      foreach(mode index-artifacts index-shared index-durability index-recovery index-capacity index-concurrency)
        pouch_space_darwin_case(pouch_space_client_${mode}_${codec}
          pouch_space_client_test 900 ${mode} ${codec})
      endforeach()
    endforeach()
    foreach(backend multifile single-file single-file-pressure single-file-projection
        single-file-projection-recovery single-file-append-admission)
      pouch_space_darwin_case(pouch_space_compaction_${backend}
        pouch_space_compaction_test 90 ${backend})
    endforeach()
    if(TARGET pouch_space_collection_test)
      add_dependencies(pouch_space_smoke pouch_space_collection_test)
      pouch_space_darwin_case(pouch_space_collection_storage
        pouch_space_collection_test 120)
      foreach(mode IN LISTS pouch_space_collection_cases)
        pouch_space_darwin_case(pouch_space_collection_${mode}
          pouch_space_collection_test 600 ${mode})
      endforeach()
      foreach(mode IN LISTS pouch_space_collection_fault_cases)
        foreach(first IN LISTS pouch_space_collection_fault_shard_starts)
          math(EXPR last "${first} + 4")
          pouch_space_darwin_case(pouch_space_collection_${mode}_${first}
            pouch_space_collection_test ${pouch_space_collection_fault_timeout}
            ${mode} ${first} ${last})
        endforeach()
      endforeach()
    endif()
    if(NOT CMAKE_CROSSCOMPILING)
      lc_apply_test_defaults()
    endif()

    list(REMOVE_DUPLICATES bundle_targets)
    set(bundle_files)
    foreach(target IN LISTS bundle_targets)
      list(APPEND bundle_files "$<TARGET_FILE:${target}>")
    endforeach()
    set(bundle_dir "${CMAKE_CURRENT_BINARY_DIR}/apfs-smoke")
    set(bundle_runner "${bundle_dir}/run-apfs-smoke.sh")
    set(bundle_archive "${CMAKE_CURRENT_BINARY_DIR}/pouch-space-apfs-smoke.tar.gz")
    configure_file(run-apfs-smoke.sh.in "${bundle_runner}" @ONLY
      FILE_PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE GROUP_READ GROUP_EXECUTE
        WORLD_READ WORLD_EXECUTE)
    add_custom_command(OUTPUT "${bundle_archive}"
      COMMAND "${CMAKE_COMMAND}" -E copy ${bundle_files} "${bundle_dir}"
      COMMAND "${CMAKE_COMMAND}" -E tar czf "${bundle_archive}" run-apfs-smoke.sh ${bundle_targets}
      DEPENDS "${bundle_runner}" ${bundle_targets}
      WORKING_DIRECTORY "${bundle_dir}"
      VERBATIM)
    add_custom_target(pouch_space_smoke_bundle DEPENDS "${bundle_archive}")
  endif()
  return()
endif()

if(LOCKDC_BUILD_BENCHMARKS AND (TARGET lc_test_static OR LOCKDC_ENABLE_POUCH_MULTIFILE))
  set(pouch_space_bench_dir "${CMAKE_SOURCE_DIR}/bench/pouch_space")
  set(pouch_space_comparison_library pouch_space_private)
  if(TARGET lc_test_static AND NOT LOCKDC_ENABLE_POUCH_MULTIFILE)
    set(pouch_space_comparison_library pouch_space_test_support)
  endif()
  # Count comparisons as correctness checks in CTest. Keep them ordered
  # against one another and schedule them before the short-test tail.
  set(pouch_space_comparison_schedule RESOURCE_LOCK pouch_space_comparison COST 12)
  add_executable(pouch_space_sdk_bench
    ${CMAKE_SOURCE_DIR}/bench/bench_main.c
    ${CMAKE_SOURCE_DIR}/bench/bench_collections.c
    ${CMAKE_SOURCE_DIR}/bench/bench_pouch.c
    ${CMAKE_SOURCE_DIR}/bench/bench_pouch_ops.c
    ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  add_executable(pouch_space_edit_probe
    ${CMAKE_SOURCE_DIR}/bench/collection_edit_probe.c
    ${CMAKE_SOURCE_DIR}/bench/bench_pouch.c)
  foreach(target pouch_space_sdk_bench pouch_space_edit_probe)
    target_include_directories(${target} PRIVATE ${CMAKE_SOURCE_DIR}/src)
    target_compile_definitions(${target} PRIVATE LOCKDC_POUCH_SPACE_BENCH=1)
    target_link_libraries(${target} PRIVATE ${pouch_space_comparison_library})
  endforeach()
  lc_configure_c_test_target(pouch_space_sdk_bench)
  lc_configure_c_target(pouch_space_edit_probe)
  if(LOCKDC_BUILD_TESTS)
    set(benchmark_env
      "LOCKDC_TMP_AUTO_CLEANUP_STALE_SECONDS=-1"
      "LOCKDC_BENCH_DIRECTORY=${CMAKE_CURRENT_BINARY_DIR}"
      "LOCKDC_COLLECTION_BENCH_DIRECTORY=${CMAKE_CURRENT_BINARY_DIR}"
      "LOCKDC_COLLECTION_BENCH_WRITERS=2"
      "LOCKDC_COLLECTION_BENCH_SHARED=1"
      "LOCKDC_COLLECTION_BENCH_PEERS=1"
      "LOCKDC_COLLECTION_BENCH_PUSH=1"
      "LOCKDC_COLLECTION_BENCH_BUILD_INDEX=1")
    foreach(backend multifile single-file)
      foreach(workload collections pouch-lease pouch-state-api pouch-attachment
          pouch-queue-delivery pouch-queue-watch pouch-transaction collection-control)
        set(test_name pouch_space_sdk_bench_${backend}_${workload})
        set(rows 2)
        if(workload STREQUAL "collections")
          set(rows 48)
        endif()
        add_test(NAME ${test_name} COMMAND pouch_space_sdk_bench ${rows} ${workload})
        set_tests_properties(${test_name} PROPERTIES TIMEOUT 30
          LABELS "unit;local;pouch-space"
          ENVIRONMENT "${benchmark_env};LOCKDC_BENCH_BACKEND=${backend}"
          RESOURCE_LOCK pouch_space_comparison)
      endforeach()
    endforeach()
  endif()
  add_executable(pouch_space_control_compare ${pouch_space_bench_dir}/control_compare.c
    ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_control_compare PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_control_compare PRIVATE pouch_space_private)
  target_link_options(pouch_space_control_compare PRIVATE
    "LINKER:--wrap=fdatasync" "LINKER:--wrap=fsync")
  lc_configure_c_target(pouch_space_control_compare)
  if(LOCKDC_BUILD_TESTS)
    foreach(mode file space)
      add_test(NAME pouch_space_control_compare_${mode}
        COMMAND pouch_space_control_compare ${mode} ${CMAKE_CURRENT_BINARY_DIR} 16)
      set_tests_properties(pouch_space_control_compare_${mode} PROPERTIES TIMEOUT 60
        LABELS "unit;local;pouch-space" ${pouch_space_comparison_schedule})
    endforeach()
  endif()
  add_executable(pouch_space_compare ${pouch_space_bench_dir}/compare.c
    ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_compare PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_compare PRIVATE ${pouch_space_comparison_library})
  target_link_options(pouch_space_compare PRIVATE
    "LINKER:--wrap=fdatasync" "LINKER:--wrap=fsync")
  lc_configure_c_target(pouch_space_compare)
  add_executable(pouch_space_lifecycle_compare ${pouch_space_bench_dir}/lifecycle_compare.c
    ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_lifecycle_compare PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_lifecycle_compare PRIVATE ${pouch_space_comparison_library})
  target_link_options(pouch_space_lifecycle_compare PRIVATE
    "LINKER:--wrap=fdatasync" "LINKER:--wrap=fsync")
  lc_configure_c_test_target(pouch_space_lifecycle_compare)
  if(LOCKDC_BUILD_TESTS)
    add_test(NAME pouch_space_compare_runtime-shared-index_pressure
      COMMAND pouch_space_lifecycle_compare runtime-shared-index
        ${CMAKE_CURRENT_BINARY_DIR} 24 65536 0 8 --reopen --rounds 16
        --stable-index --reclaim)
    set_tests_properties(pouch_space_compare_runtime-shared-index_pressure
      PROPERTIES TIMEOUT 120 LABELS "unit;local;pouch-space" ${pouch_space_comparison_schedule})
    foreach(mode pouch-shared-index runtime-shared-index)
      add_test(NAME pouch_space_compare_${mode}_extended_rounds
        COMMAND pouch_space_lifecycle_compare ${mode}
          ${CMAKE_CURRENT_BINARY_DIR} 8 65536 0 2 --reopen --rounds 27
          --stable-index --reclaim)
      set_tests_properties(pouch_space_compare_${mode}_extended_rounds
        PROPERTIES TIMEOUT 120 LABELS "unit;local;pouch-space" ${pouch_space_comparison_schedule})
      foreach(sync 0 1)
        add_test(NAME pouch_space_compare_${mode}_parallel_joins_${sync}
          COMMAND pouch_space_lifecycle_compare ${mode}
            ${CMAKE_CURRENT_BINARY_DIR} 8 8192 ${sync} 4 --rounds 3
            --stable-index --parallel-joins)
        set_tests_properties(pouch_space_compare_${mode}_parallel_joins_${sync}
          PROPERTIES TIMEOUT 120 LABELS "unit;local;pouch-space" ${pouch_space_comparison_schedule})
        add_test(NAME pouch_space_compare_${mode}_reclaim_${sync}
          COMMAND pouch_space_lifecycle_compare ${mode}
            ${CMAKE_CURRENT_BINARY_DIR} 16 65536 ${sync} 2 --reopen --rounds 12
            --stable-index --reclaim)
        set_tests_properties(pouch_space_compare_${mode}_reclaim_${sync}
          PROPERTIES TIMEOUT 120 LABELS "unit;local;pouch-space" ${pouch_space_comparison_schedule})
      endforeach()
    endforeach()
    foreach(mode pouch-index runtime-index)
      foreach(sync 0 1)
        add_test(NAME pouch_space_compare_${mode}_churn_${sync}
          COMMAND pouch_space_lifecycle_compare ${mode}
            ${CMAKE_CURRENT_BINARY_DIR} 8 65536 ${sync} 4 --reopen --rounds 4)
        set_tests_properties(pouch_space_compare_${mode}_churn_${sync}
          PROPERTIES TIMEOUT 120 LABELS "unit;local;pouch-space" ${pouch_space_comparison_schedule})
        add_test(NAME pouch_space_compare_${mode}_stable_${sync}
          COMMAND pouch_space_lifecycle_compare ${mode}
            ${CMAKE_CURRENT_BINARY_DIR} 8 65536 ${sync} 4 --reopen --rounds 4
            --stable-index)
        set_tests_properties(pouch_space_compare_${mode}_stable_${sync}
          PROPERTIES TIMEOUT 120 LABELS "unit;local;pouch-space" ${pouch_space_comparison_schedule})
      endforeach()
    endforeach()
  endif()
  if(LOCKDC_BUILD_TESTS)
    foreach(mode pouch-queue runtime-queue pouch-shared-queue runtime-shared-queue
        pouch-outbox runtime-outbox pouch-shared-outbox runtime-shared-outbox
        pouch-xa runtime-xa pouch-index runtime-index pouch-shared-index runtime-shared-index)
      foreach(sync 0 1)
        foreach(reopen 0 1)
          set(reopen_args)
          if(reopen)
            set(reopen_args --reopen)
          endif()
          if(reopen AND mode MATCHES "-shared-queue$")
            list(APPEND reopen_args --warm-queues)
          endif()
          add_test(NAME pouch_space_compare_${mode}_${sync}_${reopen}
            COMMAND pouch_space_lifecycle_compare ${mode}
              ${CMAKE_CURRENT_BINARY_DIR} 4 4096 ${sync} 2 ${reopen_args})
          set_tests_properties(pouch_space_compare_${mode}_${sync}_${reopen}
            PROPERTIES TIMEOUT 120 LABELS "unit;local;pouch-space" ${pouch_space_comparison_schedule})
        endforeach()
      endforeach()
    endforeach()
  endif()
  if(LOCKDC_BUILD_TESTS)
    foreach(mode space-state stream-state runtime-state pouch-state runtime-metadata pouch-metadata runtime-delete pouch-delete runtime-compact pouch-compact runtime-scope pouch-scope runtime-staged pouch-staged runtime-sdk-read-points pouch-sdk-read-points runtime-sdk-scan-metadata pouch-sdk-scan-metadata runtime-read-many pouch-read-many runtime-read-points pouch-read-points runtime-scan-bodies pouch-scan-bodies runtime-scan-metadata pouch-scan-metadata space-collection stream-collection pouch-collection runtime-collection pouch-collection-compact runtime-collection-compact pouch-collection-maintain runtime-collection-maintain)
      add_test(NAME pouch_space_compare_${mode}
        COMMAND pouch_space_compare ${mode} ${CMAKE_CURRENT_BINARY_DIR} 12 4096 0 2 4096)
      set_tests_properties(pouch_space_compare_${mode} PROPERTIES TIMEOUT 60
        LABELS "unit;local;pouch-space" ${pouch_space_comparison_schedule})
      add_test(NAME pouch_space_compare_${mode}_durable
        COMMAND pouch_space_compare ${mode} ${CMAKE_CURRENT_BINARY_DIR} 8 65536 1 2 4096)
      set_tests_properties(pouch_space_compare_${mode}_durable PROPERTIES TIMEOUT 60
        LABELS "unit;local;pouch-space" ${pouch_space_comparison_schedule})
      add_test(NAME pouch_space_compare_${mode}_reopened
        COMMAND pouch_space_compare ${mode} ${CMAKE_CURRENT_BINARY_DIR} 12 4096 0 2 4096 --reopen)
      set_tests_properties(pouch_space_compare_${mode}_reopened PROPERTIES TIMEOUT 60
        LABELS "unit;local;pouch-space" ${pouch_space_comparison_schedule})
      add_test(NAME pouch_space_compare_${mode}_reopened_durable
        COMMAND pouch_space_compare ${mode} ${CMAKE_CURRENT_BINARY_DIR} 8 65536 1 2 4096 --reopen)
      set_tests_properties(pouch_space_compare_${mode}_reopened_durable PROPERTIES TIMEOUT 60
        LABELS "unit;local;pouch-space" ${pouch_space_comparison_schedule})
    endforeach()
  endif()
endif()

if(LOCKDC_BUILD_TESTS)
  foreach(backend multifile single-file single-file-pressure single-file-projection
      single-file-projection-recovery single-file-append-admission
      single-file-state-reclaim)
    add_test(NAME pouch_space_compaction_${backend}
      COMMAND pouch_space_compaction_test ${CMAKE_CURRENT_BINARY_DIR} ${backend})
    set_tests_properties(pouch_space_compaction_${backend} PROPERTIES
      TIMEOUT 90 LABELS "unit;local;pouch-space" RUN_SERIAL TRUE)
  endforeach()
  add_executable(pouch_space_live_allocator_test live_allocator_test.c)
  target_include_directories(pouch_space_live_allocator_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_live_allocator_test PRIVATE pouch_space_private)
  target_link_options(pouch_space_live_allocator_test PRIVATE
    "LINKER:--wrap=ps_coordination_open"
    "LINKER:--wrap=sysconf"
    "LINKER:--wrap=lc_alloc_with_allocator" "LINKER:--wrap=lc_calloc_with_allocator"
    "LINKER:--wrap=lc_realloc_with_allocator" "LINKER:--wrap=lc_strdup_with_allocator")
  if(LOCKDC_TARGET_LIBC STREQUAL "gnu")
    target_compile_definitions(pouch_space_live_allocator_test PRIVATE MAPPING_LIBC64=1)
    target_link_options(pouch_space_live_allocator_test PRIVATE "LINKER:--wrap=mmap64")
  else()
    target_link_options(pouch_space_live_allocator_test PRIVATE "LINKER:--wrap=mmap")
  endif()
  lc_configure_c_test_target(pouch_space_live_allocator_test)
  foreach(mode threads faults fence processes serialized packed history
      captures capture-faults capture-owned capture-race resident-capture packed-replay-locality key-index-growth
      projection projection-faults projection-recovery projection-threads
      projection-boundaries projection-pressure projection-tail capacity-checkpoint pressure-reclaim
      shared-durable shared-preparation readiness-cohort readiness-page-alignment readiness-sync-timeout
      reopen-cohort certified-prefix quarantine checkpoint-decode
      readiness-faults journal-wrap journal-replay journal-replay-retired journal-replay-faults
      journal-replay-structural journal-replay-process
      owned-stream-readiness owned-stream-cold owned-stream-faults prepared-grants
      stream-handoff stream-handoff-faults stream-takeover stream-header-capture piece-barrier-handoff)
    add_test(NAME pouch_space_live-allocator_${mode}
      COMMAND pouch_space_live_allocator_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_live-allocator_${mode} PROPERTIES TIMEOUT 120
      LABELS "unit;local;pouch-space")
  endforeach()
  set_tests_properties(pouch_space_live-allocator_readiness-sync-timeout
    PROPERTIES RUN_SERIAL TRUE)
  add_executable(pouch_space_physical_claim_test physical_claim_test.c)
  target_include_directories(pouch_space_physical_claim_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_physical_claim_test PRIVATE pouch_space_private)
  target_link_options(pouch_space_physical_claim_test PRIVATE
    "LINKER:--wrap=ps_coordination_open"
    "LINKER:--wrap=lc_alloc_with_allocator" "LINKER:--wrap=lc_calloc_with_allocator"
    "LINKER:--wrap=lc_realloc_with_allocator" "LINKER:--wrap=lc_strdup_with_allocator")
  lc_configure_c_test_target(pouch_space_physical_claim_test)
  foreach(mode lifecycle faults producers processes metadata-lifecycle metadata-faults metadata-processes metadata-producers metadata-credit-slots completion-admission)
    add_test(NAME pouch_space_physical-claims_${mode}
      COMMAND pouch_space_physical_claim_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_physical-claims_${mode} PROPERTIES TIMEOUT 120
      LABELS "unit;local;pouch-space")
  endforeach()
  add_executable(pouch_space_reader_pin_test reader_pin_test.c)
  target_include_directories(pouch_space_reader_pin_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_reader_pin_test PRIVATE pouch_space_private)
  target_link_options(pouch_space_reader_pin_test PRIVATE
    "LINKER:--wrap=lc_alloc_with_allocator" "LINKER:--wrap=lc_calloc_with_allocator"
    "LINKER:--wrap=lc_realloc_with_allocator" "LINKER:--wrap=lc_strdup_with_allocator")
  if(LOCKDC_TARGET_LIBC STREQUAL "gnu")
    target_compile_definitions(pouch_space_reader_pin_test PRIVATE PIN_LIBC64=1)
    target_link_options(pouch_space_reader_pin_test PRIVATE
      "LINKER:--wrap=fcntl64" "LINKER:--wrap=pread64")
  else()
    target_link_options(pouch_space_reader_pin_test PRIVATE
      "LINKER:--wrap=fcntl" "LINKER:--wrap=pread")
  endif()
  lc_configure_c_test_target(pouch_space_reader_pin_test)
  foreach(mode lifecycle pressure malformed faults admission threads writer-death fragmented)
    add_test(NAME pouch_space_reader-pins_${mode}
      COMMAND pouch_space_reader_pin_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_reader-pins_${mode} PROPERTIES TIMEOUT 240
      LABELS "unit;local;pouch-space")
  endforeach()
  add_test(NAME pouch_space_collection_storage COMMAND pouch_space_collection_test ${CMAKE_CURRENT_BINARY_DIR})
  set_tests_properties(pouch_space_collection_storage PROPERTIES TIMEOUT 120 LABELS "unit;local;pouch-space")
  add_test(NAME pouch_space_collection_sealed_canonical
    COMMAND pouch_space_collection_test ${CMAKE_CURRENT_BINARY_DIR}
      sealed-canonical)
  set_tests_properties(pouch_space_collection_sealed_canonical PROPERTIES
    TIMEOUT 120 LABELS "unit;local;pouch-space")
  foreach(mode IN LISTS pouch_space_collection_cases)
    add_test(NAME pouch_space_collection_${mode}
      COMMAND pouch_space_collection_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_collection_${mode} PROPERTIES TIMEOUT 600
      LABELS "unit;local;pouch-space")
  endforeach()
  foreach(mode IN LISTS pouch_space_collection_fault_cases)
    foreach(first IN LISTS pouch_space_collection_fault_shard_starts)
      math(EXPR last "${first} + 4")
      set(name pouch_space_collection_${mode}_${first})
      add_test(NAME ${name} COMMAND pouch_space_collection_test
        ${CMAKE_CURRENT_BINARY_DIR} ${mode} ${first} ${last})
      set_tests_properties(${name} PROPERTIES
        TIMEOUT ${pouch_space_collection_fault_timeout} COST 30
        LABELS "unit;local;pouch-space")
    endforeach()
  endforeach()
  # SDK fixtures use separate temporary roots and process-local failure hooks.
  foreach(surface queue outbox xa query collection-query)
    if(surface STREQUAL "queue")
      set(behavior_source ${CMAKE_SOURCE_DIR}/tests/unit/test_lc_pouch.c)
      set(behavior_cases
        test_client_queue_enqueue_dequeue_ack_and_nack
        test_txn_queue_decision_rejects_newer_delivery_lease
        test_client_queue_dequeue_honors_wait_seconds
        test_client_queue_redelivers_abandoned_inflight_after_visibility_timeout
        test_client_queue_large_payload_stats_dequeue_and_ack
        test_txn_decisions_apply_queue_side_effects
        test_txn_recovery_applies_queue_side_effects
        test_client_queue_dequeue_batch_returns_page
        test_client_queue_dequeue_batch_rolls_back_unreturned_messages
        test_client_queue_dequeue_batch_preserves_fifo_payload_order
        test_client_queue_dequeue_cursor_resumes_after_consumed_message
        test_client_queue_dequeue_with_state_uses_pouch_lease
        test_client_queue_dequeue_with_state_rolls_back_partial_delivery
        test_client_queue_state_lease_transaction_update_uses_distinct_lease_key
        test_client_queue_dequeue_with_state_nack_releases_state_lease
        test_client_queue_ttl_and_retry_terminal_states
        test_client_queue_max_durations_obey_timestamp_range
        test_client_queue_subscribe_polling_paths
        test_client_queue_watch_polling_detects_change
        test_client_queue_watch_detects_transaction_ack_commit)
    elseif(surface STREQUAL "outbox")
      set(behavior_source ${CMAKE_SOURCE_DIR}/tests/unit/test_lc_outbox.c)
      set(behavior_cases
        test_pouch_outbox_duplicate_rejects_immutable_envelope_conflicts
        test_pouch_outbox_stateful_delivery_lifecycle
        test_pouch_dispatcher_wait_includes_worker_release
        test_pouch_outbox_stateful_renewal_terminal_versions
        test_pouch_outbox_transaction_and_duplicate
        test_pouch_outbox_stateful_handoff_failure_rolls_back
        test_pouch_duplicate_inbox_handles_json_runtime_failure
        test_pouch_participant_cleanup_after_transaction_close
        test_pouch_participant_allocation_failure_rolls_back_enrollment
        test_pouch_command_receipt_allocation_failure_rolls_back_enrollment
        test_pouch_command_terminal_load_failure_cleans_record
        test_pouch_outbox_allocation_failures_roll_back_enrollment
        test_pouch_command_receipt_commits_with_outbox_and_result
        test_pouch_generated_command_key_waits_by_id
        test_pouch_command_attachment_failure_aborts_transaction
        test_pouch_dead_letter_operations
        test_pouch_terminal_retention_public_transitions
        test_pouch_terminal_retention_count_optout_and_time
        test_pouch_terminal_retention_provisional_inbox
        test_pouch_terminal_retention_generation_busy_and_failure
        test_pouch_dead_letter_retention_is_bounded_and_generation_safe
        test_pouch_dispatcher_scan_recovery_when_indexing_is_disabled)
    elseif(surface STREQUAL "xa")
      set(behavior_source ${CMAKE_SOURCE_DIR}/tests/unit/test_lc_pouch_xa.c)
      # Shared-root client cases remain native controls until shared physical
      # ownership is integrated. Every exclusive journal/coordinator case runs.
      set(behavior_cases
        test_history_default_age_and_idempotent_completion
        test_history_live_owner_and_unfinished_work_are_protected
        test_history_count_cap_retires_oldest_on_release
        test_history_invalid_policy_and_corrupt_completion_fail_closed
        test_history_unfinished_commit_preserves_branch_until_application
        test_history_interrupted_retirement_resumes_after_reopen
        test_xa_outbox_detached_owner_closes_application_views
        test_xa_outbox_sql_first_binding_and_receipts
        test_xa_outbox_first_adoption_and_rollback
        test_xa_outbox_close_during_pending_commit_keeps_owner
        test_coordinator_owner_checks_and_deferred_transaction_close
        test_coordinator_state_only_commit_and_retained_receivers
        test_coordinator_cancelled_begin_and_active_owner_recovery
        test_coordinator_raw_terminal_replay_preserves_owner_epoch
        test_coordinator_rejected_same_owner_recovery_preserves_live_claim
        test_coordinator_begin_journal_failure_preserves_id
        test_managed_pouch_vote_and_independent_transactions
        test_managed_owner_exclusion_and_commit_takeover
        test_managed_owner_begin_failure_retains_recoverable_identity
        test_managed_owner_publication_failure_keeps_terminal_decision
        test_tc_expired_owner_cannot_reuse_an_old_epoch
        test_tc_release_preserves_epoch_across_reopen
        test_driver_contract_pins_closed_owners_and_preallocates_branch
        test_driver_contract_pins_transferred_branch_until_operation_close
        test_driver_contract_reclaims_unclaimed_and_cancelled_branches
        test_native_prepare_observation_is_durable_without_yes
        test_public_store_rejects_completion_contrary_to_decision
        test_public_store_pins_client_and_preserves_resource_identity
        test_pending_commit_survives_reopen
        test_all_external_branches_complete_before_application
        test_rollback_waits_for_uncertain_prepare_cleanup
        test_enrollment_seals_and_opposite_resolution_is_rejected
        test_branch_identity_is_immutable_and_namespace_private
        test_missing_descriptor_blocks_entire_application
        test_invalid_native_identity_and_phase_are_rejected
        test_prepare_intent_is_not_a_yes_vote_after_reopen
        test_expired_prepare_preserves_abort_until_external_cleanup
        test_corrupt_descriptor_never_opens_application_gate
        test_native_lease_vote_waits_for_external_completion)
    elseif(surface STREQUAL "collection-query")
      set(behavior_source ${CMAKE_SOURCE_DIR}/tests/unit/test_lc_collections.c)
      # Physical path corruption/cleanup controls stay in the native suite.
      # These existing cases specify public selection and page semantics.
      set(behavior_cases
        test_query_build_consumes_large_states_incrementally
        test_indexed_filters_agree_with_scan_and_cover_unindexed_tail
        test_query_index_does_not_retry_valid_out_of_range_numbers
        test_query_pruning_preserves_an_active_visibility_view
        test_indexed_resume_retains_horizon_and_accepted_nonmatches
        test_late_partial_query_page_cannot_replace_a_complete_page
        test_selection_first_n_complete_windows_and_checkpoints
        test_selection_first_n_resume_budget_binding_and_accepted_cursor
        test_selection_first_n_cancellation_preserves_unconsumed_budget
        test_selection_index_scan_parity_across_pages
        test_selection_survives_transforms_compaction_and_restart
        test_selection_first_n_lf_failure_preserves_entry_budget
        test_selection_captures_scalar_options_before_callbacks
        test_selection_filters_after_input_count
        test_selection_filtered_progress_rejection_preserves_input_budget
        test_selection_coalesced_nonmatches_preserve_input_budget)
    else()
      set(behavior_source ${CMAKE_SOURCE_DIR}/tests/unit/test_lc_pouch.c)
      # Keep shared-client/shared-compaction and native transformed-body-cache
      # allocation controls in the native suite. These are exclusive API cases.
      set(behavior_cases
        test_query_doc_table_cache_borrow_survives_publication
        test_query_generation_cache_survives_parallel_eviction
        test_query_doc_table_cache_rows_survive_concurrent_eviction
        test_query_doc_table_cache_serializes_decoded_key_population
        test_parallel_state_writes_keep_query_projection_consistent
        test_parallel_query_flush_preserves_later_write
        test_query_index_staleness_is_namespace_scoped
        test_pouch_indexer_deadline_clamps_u64_interval
        test_exclusive_indexer_publishes_at_document_threshold
        test_exclusive_indexer_publishes_delete_batch_at_document_threshold
        test_exclusive_indexer_waits_for_all_active_operations
        test_exclusive_indexer_operation_guards_are_lease_scoped
        test_exclusive_indexer_retires_expired_operation_guard
        test_exclusive_indexer_cancels_guard_after_metadata_copy_failure
        test_exclusive_indexer_idle_flush_waits_for_active_operation
        test_exclusive_indexer_idle_flushes_direct_state_mutations
        test_exclusive_indexer_idle_flush_waits_for_incomplete_active_operation
        test_exclusive_indexer_publishes_transaction_decision_at_threshold
        test_exclusive_indexer_clears_guards_after_failed_transaction_decision
        test_exclusive_indexer_defers_lease_metadata_until_release
        test_query_index_sequence_ignores_lease_metadata
        test_incremental_query_index_ignores_lease_only_key
        test_query_index_ignores_internal_objects
        test_staged_object_delete_does_not_queue_query_index
        test_query_index_threshold_handles_repeated_lease_updates
        test_query_index_threshold_handles_deferred_first_lease_update
        test_pouch_endpoint_query_engine_routes_implicit_queries
        test_query_indexing_opt_out_invalidates_before_compaction
        test_query_watermark_waits_for_exclusive_namespace_mutation
        test_transaction_bound_lease_commit_makes_first_body_queryable
        test_lease_metadata_persists_query_hidden
        test_query_keys_scan_uses_liblql_and_query_hidden
        test_query_keys_callback_can_reenter_pouch_public_api
        test_query_keys_enforces_lockd_limit_contract
        test_query_index_sync_flush_uses_durable_state
        test_query_keys_index_summary_preserves_callback_failure
        test_query_keys_index_all_text_preserves_complete_matches
        test_query_keys_index_all_text_compacts_candidate_matches
        test_query_keys_index_all_text_token_postings_preserve_substrings
        test_query_keys_index_preserves_strict_json_pointer_paths
        test_query_keys_index_root_or_uses_scalar_union
        test_query_keys_index_long_strings_use_validated_candidates
        test_query_keys_index_large_strings_use_fallback_candidates
        test_query_keys_index_date_lql_filters_temporal_candidates
        test_query_keys_index_recursive_exists_uses_container_presence
        test_query_keys_index_rejects_wildcard_exists_selectors
        test_query_documents_scan_matches_escaped_pointer_paths
        test_query_documents_scan_streams_rows
        test_query_documents_index_uses_scalar_postings
        test_exclusive_indexer_retires_expired_acquire_for_update_guard
        test_acquire_for_update_first_body_is_queryable)
    endif()
    add_executable(pouch_space_${surface}_sdk_test ${behavior_source}
      sdk_test_adapter.c ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
    target_include_directories(pouch_space_${surface}_sdk_test PRIVATE
      ${CMAKE_SOURCE_DIR}/src)
    target_compile_definitions(pouch_space_${surface}_sdk_test PRIVATE LOCKDC_TEST_BUILD=1)
    if(surface STREQUAL "collection-query")
      target_compile_definitions(pouch_space_${surface}_sdk_test PRIVATE
        LC_COLLECTION_TMP_PARENT="${CMAKE_CURRENT_BINARY_DIR}")
    endif()
    target_link_libraries(pouch_space_${surface}_sdk_test PRIVATE
      pouch_space_test_support lc::cmocka)
    target_link_options(pouch_space_${surface}_sdk_test PRIVATE
      "LINKER:--wrap=lc_client_open" "LINKER:--wrap=lc_pouch_open"
      "LINKER:--wrap=lc_pouch_legacy_client_open")
    if(surface STREQUAL "queue" OR surface STREQUAL "query")
      target_link_options(pouch_space_${surface}_sdk_test PRIVATE "LINKER:--wrap=time")
    endif()
    lc_configure_c_test_target(pouch_space_${surface}_sdk_test)
    if(surface STREQUAL "outbox")
      foreach(codec 0 3)
        foreach(case clean_reopen_reconciles_durable_index
            claim_recovery_overflow_resumes
            reconciliation_pages_large_outbox
            reconciliation_retains_overflow_request
            reconciliation_skips_disappeared_outbox
            reconciliation_preserves_earliest_claim_recovery)
          set(name pouch_space_outbox_indexed_nosync_${codec}_${case})
          add_test(NAME ${name}
            COMMAND pouch_space_outbox_sdk_test test_pouch_${case})
          set_tests_properties(${name} PROPERTIES TIMEOUT 60
            LABELS "unit;local;pouch-space"
            ENVIRONMENT "POUCH_SPACE_TEST_CODEC=${codec};POUCH_SPACE_TEST_SYNC=0;POUCH_SPACE_TEST_INDEX=1")
        endforeach()
      endforeach()
    endif()
    if(surface STREQUAL "queue")
      add_test(NAME pouch_space_native_queue_sdk
        COMMAND lc_unit_pouch ${behavior_cases})
      set_tests_properties(pouch_space_native_queue_sdk PROPERTIES TIMEOUT 180
        LABELS "unit;local;pouch-space")
    endif()
    foreach(codec RANGE 0 3)
      foreach(sync RANGE 0 1)
        set(index_environment)
        if(surface STREQUAL "query" OR surface STREQUAL "collection-query")
          set(index_environment POUCH_SPACE_TEST_INDEX=1)
        endif()
        add_test(NAME pouch_space_${surface}_sdk_${codec}_${sync}
          COMMAND pouch_space_${surface}_sdk_test
            ${behavior_cases})
        set_tests_properties(pouch_space_${surface}_sdk_${codec}_${sync}
          PROPERTIES TIMEOUT 180 LABELS "unit;local;pouch-space"
            ENVIRONMENT "POUCH_SPACE_TEST_CODEC=${codec};POUCH_SPACE_TEST_SYNC=${sync};${index_environment}")
        set(conversion_cases)
        if(surface STREQUAL "queue")
          set(conversion_cases test_txn_recovery_applies_queue_side_effects
            test_txn_queue_decision_rejects_newer_delivery_lease)
        elseif(surface STREQUAL "outbox")
          set(conversion_cases test_pouch_dispatcher_scan_recovery_when_indexing_is_disabled)
        elseif(surface STREQUAL "xa")
          set(conversion_cases test_pending_commit_survives_reopen
            test_history_unfinished_commit_preserves_branch_until_application)
        endif()
        if(conversion_cases)
          add_test(NAME pouch_space_root_conversion_${surface}_${codec}_${sync}
            COMMAND pouch_space_${surface}_sdk_test ${conversion_cases})
          set_tests_properties(pouch_space_root_conversion_${surface}_${codec}_${sync}
            PROPERTIES TIMEOUT 180 LABELS "unit;local;pouch-space"
              ENVIRONMENT "POUCH_SPACE_TEST_CODEC=${codec};POUCH_SPACE_TEST_SYNC=${sync};POUCH_SPACE_TEST_CONVERT=1")
        endif()
        if(surface STREQUAL "queue")
          add_test(NAME pouch_space_queue_notifications_${codec}_${sync}
            COMMAND pouch_space_queue_sdk_test
              test_client_queue_watch_polling_detects_change
              test_client_queue_watch_detects_transaction_ack_commit)
          set_tests_properties(pouch_space_queue_notifications_${codec}_${sync}
            PROPERTIES TIMEOUT 60 LABELS "unit;local;pouch-space"
              ENVIRONMENT "POUCH_SPACE_TEST_CODEC=${codec};POUCH_SPACE_TEST_SYNC=${sync};POUCH_SPACE_TEST_WATCH=1")
        endif()
      endforeach()
    endforeach()
  endforeach()
  add_executable(pouch_space_collection_sdk_test collection_sdk_test.c ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_collection_sdk_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_compile_definitions(pouch_space_collection_sdk_test PRIVATE LOCKDC_TEST_BUILD=1)
  target_link_libraries(pouch_space_collection_sdk_test PRIVATE pouch_space_test_support)
  target_link_options(pouch_space_collection_sdk_test PRIVATE
    "LINKER:--wrap=lc_alloc_with_allocator" "LINKER:--wrap=lc_calloc_with_allocator"
    "LINKER:--wrap=lc_realloc_with_allocator" "LINKER:--wrap=lc_strdup_with_allocator"
    "LINKER:--wrap=fsync")
  lc_configure_c_test_target(pouch_space_collection_sdk_test)
  foreach(mode reclamation checkpoint-corruption)
    add_test(NAME pouch_space_collection_sdk_${mode}
      COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_collection_sdk_${mode} PROPERTIES
      TIMEOUT 180 LABELS "unit;local;pouch-space")
  endforeach()
  foreach(sync RANGE 0 1)
    add_test(NAME pouch_space_collection_sdk_concurrency_${sync}
      COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} concurrency ${sync})
    set_tests_properties(pouch_space_collection_sdk_concurrency_${sync} PROPERTIES
      TIMEOUT 180 LABELS "unit;local;pouch-space")
  endforeach()
  add_test(NAME pouch_space_root_conversion-growth COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} root-conversion-growth)
  set_tests_properties(pouch_space_root_conversion-growth PROPERTIES TIMEOUT 240 LABELS "unit;local;pouch-space")
  foreach(codec RANGE 0 3)
    add_test(NAME pouch_space_collection_query-replacement-recovery_${codec}
      COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR}
        query-replacement-recovery ${codec} 0)
    set_tests_properties(pouch_space_collection_query-replacement-recovery_${codec}
      PROPERTIES TIMEOUT 60 LABELS "unit;local;pouch-space")
    foreach(mode maintenance-retention-cold maintenance-retention-writeback)
      set(name pouch_space_collection_${mode}_${codec})
      add_test(NAME ${name} COMMAND pouch_space_collection_sdk_test
        ${CMAKE_CURRENT_BINARY_DIR} ${mode} ${codec} 0)
      set_tests_properties(${name} PROPERTIES TIMEOUT 60 LABELS "unit;local;pouch-space")
    endforeach()
    foreach(sync RANGE 0 1)
      add_test(NAME pouch_space_collection_sdk_${codec}_${sync}
        COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} sdk ${codec} ${sync})
      set_tests_properties(pouch_space_collection_sdk_${codec}_${sync} PROPERTIES
        TIMEOUT 180 COST 20 LABELS "unit;local;pouch-space")
      add_test(NAME pouch_space_root_conversion_${codec}_${sync}
        COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} root-conversion ${codec} ${sync})
      set_tests_properties(pouch_space_root_conversion_${codec}_${sync} PROPERTIES
        TIMEOUT 180 COST 20 LABELS "unit;local;pouch-space")
      add_test(NAME pouch_space_root_conversion-faults_${codec}_${sync}
        COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} root-conversion-faults ${codec} ${sync})
      set_tests_properties(pouch_space_root_conversion-faults_${codec}_${sync} PROPERTIES TIMEOUT 1200 LABELS "unit;local;pouch-space")
      if(codec EQUAL 0 OR codec EQUAL 3)
        add_test(NAME pouch_space_collection_shared-catalog_${codec}_${sync}
          COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} shared-catalog ${codec} ${sync})
        set_tests_properties(pouch_space_collection_shared-catalog_${codec}_${sync} PROPERTIES
          TIMEOUT 60 LABELS "unit;local;pouch-space")
        add_test(NAME pouch_space_collection_shared-orphans_${codec}_${sync}
          COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} shared-orphans ${codec} ${sync})
        set_tests_properties(pouch_space_collection_shared-orphans_${codec}_${sync} PROPERTIES
          TIMEOUT 60 LABELS "unit;local;pouch-space")
        add_test(NAME pouch_space_collection_shared-append_${codec}_${sync}
          COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} shared-append ${codec} ${sync})
        set_tests_properties(pouch_space_collection_shared-append_${codec}_${sync} PROPERTIES
          TIMEOUT 90 LABELS "unit;local;pouch-space")
        add_test(NAME pouch_space_collection_shared-capacity_${codec}_${sync}
          COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} shared-capacity ${codec} ${sync})
        set_tests_properties(pouch_space_collection_shared-capacity_${codec}_${sync} PROPERTIES
          TIMEOUT 180 LABELS "unit;local;pouch-space")
        add_test(NAME pouch_space_root_conversion-crash_${codec}_${sync}
          COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} root-conversion-crash ${codec} ${sync})
        set_tests_properties(pouch_space_root_conversion-crash_${codec}_${sync} PROPERTIES TIMEOUT 240 LABELS "unit;local;pouch-space")
        add_test(NAME pouch_space_root_conversion-controls_${codec}_${sync}
          COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} root-conversion-controls ${codec} ${sync})
        set_tests_properties(pouch_space_root_conversion-controls_${codec}_${sync} PROPERTIES TIMEOUT 1200 LABELS "unit;local;pouch-space")
      endif()
      foreach(mode maintenance maintenance-io maintenance-allocation background background-io background-allocation)
        add_test(NAME pouch_space_collection_${mode}_${codec}_${sync}
          COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} ${mode} ${codec} ${sync})
        set_tests_properties(pouch_space_collection_${mode}_${codec}_${sync} PROPERTIES
          TIMEOUT 1200 LABELS "unit;local;pouch-space")
      endforeach()
      foreach(mode query query-io query-allocation)
        if((codec EQUAL 1 OR codec EQUAL 2) AND NOT mode STREQUAL "query")
          continue()
        endif()
        add_test(NAME pouch_space_collection_${mode}_${codec}_${sync}
          COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR}
            ${mode} ${codec} ${sync})
        set_tests_properties(pouch_space_collection_${mode}_${codec}_${sync}
          PROPERTIES TIMEOUT 1200 LABELS "unit;local;pouch-space")
      endforeach()
      add_test(NAME pouch_space_collection_io_${codec}_${sync}
        COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} io ${codec} ${sync})
      set_tests_properties(pouch_space_collection_io_${codec}_${sync} PROPERTIES
        TIMEOUT 1200 LABELS "unit;local;pouch-space")
      add_test(NAME pouch_space_collection_allocation_${codec}_${sync}
        COMMAND pouch_space_collection_sdk_test ${CMAKE_CURRENT_BINARY_DIR} allocation ${codec} ${sync})
      set_tests_properties(pouch_space_collection_allocation_${codec}_${sync} PROPERTIES
        TIMEOUT 1200 LABELS "unit;local;pouch-space")
    endforeach()
  endforeach()
  foreach(mode lifecycle phases policy protection fairness concurrency coordinated capacity-completion capacity-required release-barrier recovery-retirement stage-barrier stage-delete-renew state-commit-time shared-authority shared-queue-delivery shared-queue-transaction shared-outbox-handoff shared-outbox-recovery shared-outbox-completion)
    add_test(NAME pouch_space_lease_${mode} COMMAND pouch_space_lease_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_lease_${mode} PROPERTIES TIMEOUT 240 LABELS "unit;local;pouch-space")
  endforeach()
  if(LOCKDC_BUILD_BENCHMARKS)
    # Exercise every profile in both backend orders. The direct compare mode
    # takes five samples for benchmarking. Isolate the sync-heavy comparison
    # from the parallel fault sweeps using the same filesystem.
    add_test(NAME pouch_space_lease_compare
      COMMAND pouch_space_lease_test ${CMAKE_CURRENT_BINARY_DIR} compare-correctness)
    set_tests_properties(pouch_space_lease_compare PROPERTIES
      TIMEOUT 240 COST 60 RUN_SERIAL TRUE LABELS "unit;local;pouch-space")
  endif()
  foreach(crypto 0 1 2 3)
    add_test(NAME pouch_space_lease_process-${crypto} COMMAND pouch_space_lease_test ${CMAKE_CURRENT_BINARY_DIR} process-${crypto})
    set_tests_properties(pouch_space_lease_process-${crypto} PROPERTIES TIMEOUT 240 LABELS "unit;local;pouch-space")
    foreach(native 0 1)
      foreach(sync 0 1)
        foreach(cold 0 1)
          foreach(no_error 0 1)
            add_test(NAME pouch_space_lease_allocation-${crypto}-${native}-${sync}-${cold}-${no_error}
              COMMAND pouch_space_lease_test ${CMAKE_CURRENT_BINARY_DIR} allocation-${crypto} ${native} ${sync} ${cold} ${no_error})
            set_tests_properties(pouch_space_lease_allocation-${crypto}-${native}-${sync}-${cold}-${no_error}
              PROPERTIES TIMEOUT 600 LABELS "unit;local;pouch-space")
          endforeach()
        endforeach()
      endforeach()
    endforeach()
    foreach(sync 0 1)
      add_test(NAME pouch_space_lease_attachment-windows_${crypto}_${sync}
        COMMAND pouch_space_lease_test ${CMAKE_CURRENT_BINARY_DIR} attachment-windows ${crypto} ${sync})
      set_tests_properties(pouch_space_lease_attachment-windows_${crypto}_${sync} PROPERTIES
        TIMEOUT 180 COST 20 LABELS "unit;local;pouch-space")
      add_test(NAME pouch_space_lease_io-${crypto}-${sync}
        COMMAND pouch_space_lease_test ${CMAKE_CURRENT_BINARY_DIR} io-${crypto}-${sync})
      set_tests_properties(pouch_space_lease_io-${crypto}-${sync}
        PROPERTIES TIMEOUT 600 LABELS "unit;local;pouch-space")
      set(shared_modes shared-queue-pressure shared-outbox-pressure)
      if(crypto EQUAL 0 OR crypto EQUAL 3)
        list(APPEND shared_modes shared-messaging-capacity shared-autonomous-capacity shared-unpaced-capacity shared-concurrent-capacity shared-lease-pressure)
      endif()
      foreach(mode IN LISTS shared_modes)
        add_test(NAME pouch_space_lease_${mode}_${crypto}_${sync}
          COMMAND pouch_space_lease_test ${CMAKE_CURRENT_BINARY_DIR} ${mode} ${crypto} ${sync})
        set_tests_properties(pouch_space_lease_${mode}_${crypto}_${sync}
          PROPERTIES TIMEOUT 240 LABELS "unit;local;pouch-space")
        if(mode STREQUAL "shared-concurrent-capacity")
          # The two lanes and the real compactor exercise bounded namespace
          # handoff on the same inode. Keep unrelated disk load out of it.
          set_tests_properties(pouch_space_lease_${mode}_${crypto}_${sync}
            PROPERTIES RUN_SERIAL TRUE)
        endif()
      endforeach()
    endforeach()
  endforeach()
  foreach(mode lifecycle validation faults io-faults namespace-compare retention-codec retention retention-io-faults retention-capacity retention-capacity-faults retention-progress retention-concurrency retention-compare retention-discovery-compare guards guard-concurrency guard-faults guard-public guard-compare outbox-markers outbox-notifications outbox-marker-io-faults outbox-marker-allocation-faults outbox-marker-crash outbox-marker-concurrency)
    add_test(NAME pouch_space_client_${mode} COMMAND pouch_space_client_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_client_${mode} PROPERTIES TIMEOUT 120 LABELS "unit;local;pouch-space")
    if(mode MATCHES "compare$")
      set_tests_properties(pouch_space_client_${mode} PROPERTIES
        RESOURCE_LOCK pouch_space_comparison COST 12)
    endif()
  endforeach()
  foreach(mode namespaces namespace-concurrency)
    foreach(profile RANGE 0 3)
      set(name pouch_space_client_${mode}_${profile})
      add_test(NAME ${name} COMMAND pouch_space_client_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
      set_tests_properties(${name} PROPERTIES TIMEOUT 180 LABELS "unit;local;pouch-space"
        ENVIRONMENT "POUCH_NAMESPACE_TEST_PROFILE=${profile}")
    endforeach()
  endforeach()
  set_tests_properties(pouch_space_client_outbox-marker-crash PROPERTIES TIMEOUT 300)
  foreach(profile RANGE 0 3)
    foreach(cold RANGE 0 1)
      set(name pouch_space_client_retention-faults_${profile}_${cold})
      add_test(NAME ${name}
        COMMAND pouch_space_client_test ${CMAKE_CURRENT_BINARY_DIR} retention-faults)
      set_tests_properties(${name} PROPERTIES TIMEOUT 180 COST 40
        LABELS "unit;local;pouch-space"
        ENVIRONMENT "POUCH_RETENTION_FAULT_PROFILE=${profile};POUCH_RETENTION_FAULT_COLD=${cold}")
    endforeach()
  endforeach()
  foreach(codec RANGE 0 3)
    foreach(mode index-artifacts index-shared index-open-faults index-durability index-recovery index-io-faults index-allocation-faults index-capacity index-concurrency index-crash)
      if((codec EQUAL 1 OR codec EQUAL 2) AND mode MATCHES "(faults|crash)$")
        continue()
      endif()
      if(mode STREQUAL "index-crash")
        foreach(sync RANGE 0 1)
          foreach(action 0 1 3)
            set(name pouch_space_client_index-crash_${codec}_${sync}_${action})
            add_test(NAME ${name}
              COMMAND pouch_space_client_test ${CMAKE_CURRENT_BINARY_DIR} index-crash)
            set_tests_properties(${name} PROPERTIES TIMEOUT 180 COST 30
              LABELS "unit;local;pouch-space"
              ENVIRONMENT "POUCH_INDEX_CODEC=${codec};POUCH_INDEX_CRASH_DURABLE=${sync};POUCH_INDEX_CRASH_OPERATION=${action}")
          endforeach()
        endforeach()
        continue()
      endif()
      add_test(NAME pouch_space_client_${mode}_${codec}
        COMMAND pouch_space_client_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
      set_tests_properties(pouch_space_client_${mode}_${codec} PROPERTIES
        TIMEOUT 900 LABELS "unit;local;pouch-space"
        ENVIRONMENT "POUCH_INDEX_CODEC=${codec}")
    endforeach()
    foreach(mode xa-durability xa-io-faults xa-allocation-faults
        xa-managed-durability xa-managed-io-faults xa-managed-allocation-faults
        xa-concurrency xa-scope xa-capacity xa-crash xa-retirement-batch)
      # The canonical codec owners already have their own four-codec fault
      # matrices. Exercise this handoff protocol's full failure sweeps on plain
      # and combined encryption/compression, and its behavior on every codec.
      if((codec EQUAL 1 OR codec EQUAL 2) AND
         mode MATCHES "(io-faults|allocation-faults|crash)$")
        continue()
      endif()
      if(mode STREQUAL "xa-crash")
        # Count the sites from the same seed for each side of the crash cut.
        foreach(profile RANGE 0 3)
          math(EXPR managed "${profile} % 2")
          math(EXPR last_action "4 - ${managed}")
          foreach(action RANGE 0 ${last_action})
            foreach(side before after)
              set(name pouch_space_client_xa-crash_${codec}_${profile}_${action}_${side})
              add_test(NAME ${name}
                COMMAND pouch_space_client_test ${CMAKE_CURRENT_BINARY_DIR} xa-crash)
              set_tests_properties(${name} PROPERTIES TIMEOUT 180 COST 45
                LABELS "unit;local;pouch-space"
                ENVIRONMENT "POUCH_XA_CODEC=${codec};POUCH_XA_CRASH_PROFILE=${profile};POUCH_XA_CRASH_ORDINAL=${action};POUCH_XA_CRASH_SIDE=${side}")
            endforeach()
          endforeach()
        endforeach()
        continue()
      endif()
      if(mode MATCHES "allocation-faults$")
        foreach(sync 0 1)
          set(name pouch_space_client_${mode}_${codec}_${sync})
          add_test(NAME ${name}
            COMMAND pouch_space_client_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
          set_tests_properties(${name} PROPERTIES TIMEOUT 180 COST 90
            LABELS "unit;local;pouch-space"
            ENVIRONMENT "POUCH_XA_CODEC=${codec};POUCH_XA_SYNC=${sync}")
        endforeach()
        continue()
      endif()
      add_test(NAME pouch_space_client_${mode}_${codec}
        COMMAND pouch_space_client_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
      set_tests_properties(pouch_space_client_${mode}_${codec} PROPERTIES
        TIMEOUT 900 LABELS "unit;local;pouch-space"
        ENVIRONMENT "POUCH_XA_CODEC=${codec}")
    endforeach()
  endforeach()
  set_tests_properties(pouch_space_client_faults pouch_space_client_io-faults PROPERTIES TIMEOUT 600)
  set_tests_properties(pouch_space_client_retention-io-faults PROPERTIES TIMEOUT 600)
  add_executable(pouch_space_frame_test frame_test.c ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_frame_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_frame_test PRIVATE pouch_space_private)
  target_link_options(pouch_space_frame_test PRIVATE "LINKER:--wrap=lc_alloc_with_allocator")
  lc_configure_c_test_target(pouch_space_frame_test)
  foreach(mode codec writer recovery checkpoint-handoff)
    add_test(NAME pouch_space_frames_${mode} COMMAND pouch_space_frame_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_frames_${mode} PROPERTIES TIMEOUT 120 LABELS "unit;local;pouch-space")
  endforeach()
  add_executable(pouch_space_pouch_test pouch_test.c ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_pouch_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_pouch_test PRIVATE pouch_space_test_support)
  lc_wrap_unit_symbols(pouch_space_pouch_test fsync fdatasync)
  target_link_options(pouch_space_pouch_test PRIVATE
    "LINKER:--wrap=OPENSSL_init_crypto"
    "LINKER:--wrap=clock_gettime"
    "LINKER:--wrap=lc_alloc_with_allocator" "LINKER:--wrap=lc_calloc_with_allocator"
    "LINKER:--wrap=lc_realloc_with_allocator" "LINKER:--wrap=lc_strdup_with_allocator")
  lc_configure_c_test_target(pouch_space_pouch_test)
  add_executable(pouch_space_migration_restart_test migration_restart_test.c
    ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_migration_restart_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_compile_definitions(pouch_space_migration_restart_test PRIVATE LOCKDC_TEST_BUILD=1)
  target_link_libraries(pouch_space_migration_restart_test PRIVATE pouch_space_test_support)
  lc_configure_c_test_target(pouch_space_migration_restart_test)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    lc_wrap_unit_symbols(pouch_space_migration_restart_test fgetxattr fsetxattr)
    add_test(NAME pouch_space_migration_metadata-selinux
      COMMAND pouch_space_migration_restart_test ${CMAKE_CURRENT_BINARY_DIR} metadata-selinux)
    set_tests_properties(pouch_space_migration_metadata-selinux PROPERTIES
      TIMEOUT 120 LABELS "unit;local;pouch-space")
  endif()
  add_test(NAME pouch_space_migration_restart
    COMMAND pouch_space_migration_restart_test ${CMAKE_CURRENT_BINARY_DIR})
  foreach(mode IN ITEMS encrypted-exchange metadata-access metadata-optout)
    add_test(NAME pouch_space_migration_${mode}
      COMMAND pouch_space_migration_restart_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_migration_${mode} PROPERTIES
      TIMEOUT 120 LABELS "unit;local;pouch-space")
  endforeach()
  set_tests_properties(pouch_space_migration_restart PROPERTIES TIMEOUT 120
    LABELS "unit;local;pouch-space")
  foreach(mode lifecycle legacy-state-import legacy-collection-import legacy-history-import same-path-migration body-select faults concurrency io-faults crypto-init durable-scope durable-scope-faults durable-scope-crash queue-enqueue-crash validation mutations mutation-faults mutation-io-faults retention-hint mutation-concurrency mutation-capacity key-bounds reads ordered-reads read-faults read-io-faults read-concurrency snapshots projection projection-faults projection-concurrency lifetime-faults staging staging-faults staging-recovery staging-recovery-faults staging-concurrency staging-crash maintenance maintenance-abandoned maintenance-faults maintenance-io-faults maintenance-concurrency maintenance-piece-concurrency maintenance-close maintenance-capacity-schedule maintenance-checksums maintenance-append-pressure maintenance-checkpoint-batch shared-state)
    add_test(NAME pouch_space_pouch_${mode} COMMAND pouch_space_pouch_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_pouch_${mode} PROPERTIES TIMEOUT 240
      LABELS "unit;local;pouch-space")
  endforeach()
  foreach(codec RANGE 0 3)
    foreach(multifile RANGE 0 1)
      add_test(NAME pouch_space_pouch_lifetimes_${codec}_${multifile}
        COMMAND pouch_space_pouch_test ${CMAKE_CURRENT_BINARY_DIR} lifetimes ${codec} ${multifile})
      set_tests_properties(pouch_space_pouch_lifetimes_${codec}_${multifile} PROPERTIES
        TIMEOUT 180 COST 20 LABELS "unit;local;pouch-space")
      foreach(sync RANGE 0 1)
        set(name pouch_space_pouch_sequence-recovery_${codec}_${multifile}_${sync})
        add_test(NAME ${name}
          COMMAND pouch_space_pouch_test ${CMAKE_CURRENT_BINARY_DIR} sequence-recovery ${codec} ${multifile} ${sync})
        set_tests_properties(${name} PROPERTIES
          TIMEOUT 180 COST 10 LABELS "unit;local;pouch-space")
      endforeach()
    endforeach()
  endforeach()
  foreach(codec 0 3)
    foreach(sync RANGE 0 1)
      add_test(NAME pouch_space_pouch_maintenance-tail_${codec}_${sync}
        COMMAND pouch_space_pouch_test ${CMAKE_CURRENT_BINARY_DIR} maintenance-tail ${codec} ${sync})
      set_tests_properties(pouch_space_pouch_maintenance-tail_${codec}_${sync} PROPERTIES
        TIMEOUT 180 COST 45 LABELS "unit;local;pouch-space")
    endforeach()
  endforeach()
  # Thousands of independent cold/warm allocation failures also run under TSAN.
  set_tests_properties(pouch_space_pouch_read-faults PROPERTIES TIMEOUT 600)
  set_tests_properties(pouch_space_pouch_lifetime-faults PROPERTIES TIMEOUT 600)
  set_tests_properties(pouch_space_pouch_staging-faults PROPERTIES TIMEOUT 600)
  foreach(mode cold-append-crash nosync-mutation-checkpoint)
    add_test(NAME pouch_space_pouch_${mode}
      COMMAND pouch_space_pouch_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_pouch_${mode} PROPERTIES
      TIMEOUT 60 LABELS "unit;local;pouch-space")
  endforeach()
  add_test(NAME pouch_space_pouch_mutation-stream-faults
    COMMAND pouch_space_pouch_test ${CMAKE_CURRENT_BINARY_DIR} mutation-stream-faults)
  set_tests_properties(pouch_space_pouch_mutation-stream-faults PROPERTIES
    TIMEOUT 180 LABELS "unit;local;pouch-space")
  foreach(mode staging-active-faults staging-active-recovery-faults shared-admission shared-state-crash shared-state-delta append-hint metadata-hint)
    add_test(NAME pouch_space_pouch_${mode} COMMAND pouch_space_pouch_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_pouch_${mode} PROPERTIES TIMEOUT 600 LABELS "unit;local;pouch-space")
  endforeach()
  foreach(crypto 0 1 2 3)
    foreach(sync 0 1)
      foreach(rotation 0 1)
        add_test(NAME pouch_space_pouch_staging-crash-${crypto}-${sync}-${rotation}
          COMMAND pouch_space_pouch_test ${CMAKE_CURRENT_BINARY_DIR} staging-crash-matrix ${crypto} ${sync} ${rotation})
        set_tests_properties(pouch_space_pouch_staging-crash-${crypto}-${sync}-${rotation}
          PROPERTIES TIMEOUT 240 LABELS "unit;local;pouch-space")
      endforeach()
    endforeach()
  endforeach()
  set_tests_properties(pouch_space_pouch_maintenance-faults pouch_space_pouch_maintenance-io-faults PROPERTIES TIMEOUT 600)
  add_executable(pouch_space_namespace_test namespace_test.c ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_namespace_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_namespace_test PRIVATE pouch_space_private)
  lc_wrap_unit_symbols(pouch_space_namespace_test fsync fdatasync)
  target_link_options(pouch_space_namespace_test PRIVATE
    "LINKER:--wrap=ps_coordination_open" "LINKER:--wrap=pthread_cond_wait"
    "LINKER:--wrap=lc_alloc_with_allocator" "LINKER:--wrap=lc_calloc_with_allocator"
    "LINKER:--wrap=lc_realloc_with_allocator" "LINKER:--wrap=lc_strdup_with_allocator")
  lc_configure_c_test_target(pouch_space_namespace_test)
  foreach(mode lifecycle faults concurrency validation reservation publication bodies recode recode-faults recode-capacity body-select body-select-faults body-select-concurrency compound-recode compound-recode-faults compound-recode-concurrency conversion conversion-faults conversion-guards body-budget body-budget-faults append-budget append-budget-faults batch-admission batch-faults budget-transfer shared-handoff shared-scope-handoff shared-abandoned shared-source-pins shared-source-faults shared-source-exit)
    add_test(NAME pouch_space_namespace_${mode}
      COMMAND pouch_space_namespace_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_namespace_${mode} PROPERTIES TIMEOUT 120
      LABELS "unit;local;pouch-space")
  endforeach()
  set_tests_properties(pouch_space_namespace_conversion-faults pouch_space_namespace_compound-recode-faults pouch_space_namespace_body-budget-faults pouch_space_namespace_append-budget-faults pouch_space_namespace_batch-faults PROPERTIES TIMEOUT 600)
  add_test(NAME pouch_space_namespace_shared-successor
    COMMAND pouch_space_namespace_test ${CMAKE_CURRENT_BINARY_DIR} shared-successor)
  set_tests_properties(pouch_space_namespace_shared-successor PROPERTIES
    TIMEOUT 120 LABELS "unit;local;pouch-space")
  add_test(NAME pouch_space_namespace_rolled-sources
    COMMAND pouch_space_namespace_test ${CMAKE_CURRENT_BINARY_DIR} rolled-sources)
  set_tests_properties(pouch_space_namespace_rolled-sources PROPERTIES
    TIMEOUT 120 LABELS "unit;local;pouch-space")
  add_executable(pouch_space_state_record_test state_record_test.c ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_state_record_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_state_record_test PRIVATE pouch_space_private)
  target_link_options(pouch_space_state_record_test PRIVATE
    "LINKER:--wrap=lc_alloc_with_allocator" "LINKER:--wrap=lc_calloc_with_allocator"
    "LINKER:--wrap=lc_realloc_with_allocator" "LINKER:--wrap=lc_strdup_with_allocator")
  lc_configure_c_test_target(pouch_space_state_record_test)
  foreach(mode lifecycle faults concurrency snapshots snapshot-faults shared-refresh)
    add_test(NAME pouch_space_state_records_${mode}
      COMMAND pouch_space_state_record_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_state_records_${mode} PROPERTIES TIMEOUT 120
      LABELS "unit;local;pouch-space")
  endforeach()
  add_executable(pouch_space_root_test root_test.c ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_root_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_root_test PRIVATE pouch_space_private)
  target_link_options(pouch_space_root_test PRIVATE
    "LINKER:--wrap=fdatasync" "LINKER:--wrap=fsync"
    "LINKER:--wrap=lc_alloc_with_allocator"
    "LINKER:--wrap=lc_calloc_with_allocator"
    "LINKER:--wrap=lc_realloc_with_allocator"
    "LINKER:--wrap=lc_strdup_with_allocator"
    "LINKER:--wrap=ps_internal_entry_new")
  lc_configure_c_test_target(pouch_space_root_test)
  foreach(mode catalog faults concurrency)
    add_test(NAME pouch_space_root_${mode}
      COMMAND pouch_space_root_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_root_${mode} PROPERTIES TIMEOUT 120
      LABELS "unit;local;pouch-space")
  endforeach()
  foreach(codec RANGE 0 3)
    set(name pouch_space_root_lifecycle_${codec})
    add_test(NAME ${name}
      COMMAND pouch_space_root_test ${CMAKE_CURRENT_BINARY_DIR} lifecycle ${codec})
    set_tests_properties(${name} PROPERTIES TIMEOUT 180
      LABELS "unit;local;pouch-space")
  endforeach()
  add_executable(pouch_space_control_test control_test.c ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_control_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_control_test PRIVATE pouch_space_private)
  lc_configure_c_test_target(pouch_space_control_test)
  add_test(NAME pouch_space_controls COMMAND pouch_space_control_test ${CMAKE_CURRENT_BINARY_DIR})
  set_tests_properties(pouch_space_controls PROPERTIES TIMEOUT 120
    LABELS "unit;local;pouch-space")
  add_executable(pouch_space_record_test record_test.c ${CMAKE_SOURCE_DIR}/tests/support/lc_test_tmp.c)
  target_include_directories(pouch_space_record_test PRIVATE ${CMAKE_SOURCE_DIR}/src)
  target_link_libraries(pouch_space_record_test PRIVATE pouch_space_private)
  target_link_options(pouch_space_record_test PRIVATE "LINKER:--wrap=writev" "LINKER:--wrap=write")
  if(LOCKDC_TARGET_LIBC STREQUAL "gnu")
    target_compile_definitions(pouch_space_record_test PRIVATE RECORD_PREADV64=1)
    target_link_options(pouch_space_record_test PRIVATE "LINKER:--wrap=preadv64" "LINKER:--wrap=pread64")
  else()
    target_link_options(pouch_space_record_test PRIVATE "LINKER:--wrap=preadv" "LINKER:--wrap=pread")
  endif()
  lc_configure_c_test_target(pouch_space_record_test)
  add_test(NAME pouch_space_records COMMAND pouch_space_record_test ${CMAKE_CURRENT_BINARY_DIR})
  set_tests_properties(pouch_space_records PROPERTIES TIMEOUT 120
    LABELS "unit;local;pouch-space")
  add_executable(pouch_space_crc_test crc_test.c)
  target_link_libraries(pouch_space_crc_test PRIVATE pouch_space_private)
  lc_configure_c_test_target(pouch_space_crc_test)
  add_test(NAME pouch_space_crc COMMAND pouch_space_crc_test)
  set_tests_properties(pouch_space_crc PROPERTIES TIMEOUT 30 LABELS "unit;local;pouch-space")

  add_executable(pouch_space_directory_test directory_test.c)
  target_link_libraries(pouch_space_directory_test PRIVATE pouch_space_private)
  target_link_options(pouch_space_directory_test PRIVATE
    "LINKER:--wrap=lc_alloc_with_allocator"
    "LINKER:--wrap=lc_calloc_with_allocator")
  lc_configure_c_test_target(pouch_space_directory_test)
  add_test(NAME pouch_space_directory COMMAND pouch_space_directory_test)
  set_tests_properties(pouch_space_directory PROPERTIES TIMEOUT 120
    LABELS "unit;local;pouch-space")
  add_test(NAME pouch_space_foundation COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR})
  add_test(NAME pouch_space_commit COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} commit)
  foreach(mode checkpoint-idempotence checkpoint-initialization checkpoint-covered-reopen)
    add_test(NAME pouch_space_${mode}
      COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_${mode} PROPERTIES TIMEOUT 60
      LABELS "unit;local;pouch-space")
  endforeach()
  foreach(mode checkpoint-retire-select checkpoint-retire-shared checkpoint-retire-live checkpoint-inline-cleanup)
    foreach(sync RANGE 0 1)
      foreach(reader_shared RANGE 0 1)
        add_test(NAME pouch_space_${mode}_${sync}_${reader_shared}
          COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} ${mode} ${sync} ${reader_shared})
        set_tests_properties(pouch_space_${mode}_${sync}_${reader_shared}
          PROPERTIES TIMEOUT 60 LABELS "unit;local;pouch-space")
      endforeach()
    endforeach()
  endforeach()
  foreach(mode native-metadata native-metadata-faults native-metadata-concurrency native-metadata-shared-reserve native-metadata-wide)
    add_test(NAME pouch_space_${mode} COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_${mode} PROPERTIES TIMEOUT 240 LABELS "unit;local;pouch-space")
  endforeach()
  foreach(mode revision revision-faults revision-concurrency revision-process revision-values checkpoint-records checkpoint-owner checkpoint-ranges checkpoint-namespace checkpoint-large-group checkpoint-history stream-pieces stream-piece-repair owned-repack stream-repack owned-bitmap owned-page-packing namespace-repack namespace-repack-concurrency namespace-repack-shared-refresh namespace-repack-churn namespace-tail namespace-tail-faults namespace-tail-concurrency namespace-abandoned namespace-abandoned-empty namespace-abandoned-faults namespace-abandoned-concurrency standing-prefix standing-owners standing-capacity standing-concurrency standing-deletion root-covered-admission root-obligations root-obligation-faults owned-repack-faults)
    add_test(NAME pouch_space_${mode} COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_${mode} PROPERTIES TIMEOUT 240
      LABELS "unit;local;pouch-space")
  endforeach()
  foreach(mode checkpoint-faults grant-budget-faults)
    foreach(sync RANGE 0 1)
      foreach(profile RANGE 0 1)
        add_test(NAME pouch_space_${mode}_${sync}_${profile}
          COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} ${mode} ${sync} ${profile})
        set_tests_properties(pouch_space_${mode}_${sync}_${profile} PROPERTIES
          TIMEOUT 180 COST 30 LABELS "unit;local;pouch-space")
      endforeach()
    endforeach()
  endforeach()
  foreach(mode namespace-active-retirement namespace-active-retirement-faults)
    add_test(NAME pouch_space_${mode} COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_${mode} PROPERTIES TIMEOUT 240
      LABELS "unit;local;pouch-space")
  endforeach()
  add_test(NAME pouch_space_budget COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} budget)
  add_test(NAME pouch_space_budget-capacity COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} budget-capacity)
  foreach(mode value-budget value-budget-capacity value-budget-faults value-budget-concurrency value-budget-process)
    add_test(NAME pouch_space_${mode} COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_${mode} PROPERTIES TIMEOUT 240
      LABELS "unit;local;pouch-space")
  endforeach()
  add_test(NAME pouch_space_grant-budget COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} grant-budget)
  add_test(NAME pouch_space_append-budget COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} append-budget)
  set_tests_properties(pouch_space_append-budget PROPERTIES TIMEOUT 120
    LABELS "unit;local;pouch-space")
  set_tests_properties(pouch_space_grant-budget PROPERTIES TIMEOUT 600
    LABELS "unit;local;pouch-space")
  set_tests_properties(pouch_space_budget pouch_space_budget-capacity PROPERTIES TIMEOUT 120
    LABELS "unit;local;pouch-space")
  add_test(NAME pouch_space_reopen COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} reopen)
  add_test(NAME pouch_space_reopen-portable COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} reopen-portable)
  set_tests_properties(pouch_space_reopen-portable PROPERTIES TIMEOUT 30
    LABELS "unit;local;pouch-space")
  foreach(mode reopen-ordering reopen-close-proof reopen-layout-rejection)
    add_test(NAME pouch_space_${mode}
      COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_${mode} PROPERTIES TIMEOUT 120
      LABELS "unit;local;pouch-space")
  endforeach()
  foreach(sync RANGE 0 1)
    foreach(group RANGE 0 1)
      add_test(NAME pouch_space_reopen-sanitize_${sync}_${group}
        COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} reopen-sanitize ${sync} ${group})
      set_tests_properties(pouch_space_reopen-sanitize_${sync}_${group} PROPERTIES TIMEOUT 120
        LABELS "unit;local;pouch-space")
    endforeach()
  endforeach()
  add_test(NAME pouch_space_metadata COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} metadata)
  add_test(NAME pouch_space_metadata-capacity COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} metadata-capacity)
  add_test(NAME pouch_space_metadata-capacity-faults COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} metadata-capacity-faults)
  add_test(NAME pouch_space_metadata-repack COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} metadata-repack)
  add_test(NAME pouch_space_metadata-repack-faults COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} metadata-repack-faults)
  add_test(NAME pouch_space_metadata-growth COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} metadata-growth)
  add_test(NAME pouch_space_metadata-growth-faults COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} metadata-growth-faults)
  add_test(NAME pouch_space_packing COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} packing)
  foreach(mode streams stream-commit stream-open-abort-faults stream-preparation stream-preparation-faults)
    add_test(NAME pouch_space_${mode} COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_${mode} PROPERTIES TIMEOUT 180
      LABELS "unit;local;pouch-space")
  endforeach()
  add_test(NAME pouch_space_stream-recovery COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} stream-recovery)
  add_test(NAME pouch_space_lifecycle COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} lifecycle)
  foreach(mode catalog catalog-scale
      catalog-create-faults catalog-replace-faults catalog-remove-faults
      catalog-checkpoint-faults catalog-reopen-write-sync-faults
      catalog-reopen-allocation-faults catalog-reopen-read-faults)
    add_test(NAME pouch_space_${mode}
      COMMAND pouch_space_test ${CMAKE_CURRENT_BINARY_DIR} ${mode})
    set_tests_properties(pouch_space_${mode} PROPERTIES TIMEOUT 120
      LABELS "unit;local;pouch-space")
  endforeach()
  set_tests_properties(pouch_space_lifecycle PROPERTIES TIMEOUT 120
    LABELS "unit;local;pouch-space")
  set_tests_properties(pouch_space_stream-recovery PROPERTIES TIMEOUT 120
    LABELS "unit;local;pouch-space")
  set_tests_properties(pouch_space_packing PROPERTIES TIMEOUT 60
    LABELS "unit;local;pouch-space")
  set_tests_properties(pouch_space_metadata PROPERTIES TIMEOUT 120
    LABELS "unit;local;pouch-space")
  set_tests_properties(pouch_space_metadata-capacity PROPERTIES TIMEOUT 240
    LABELS "unit;local;pouch-space")
  set_tests_properties(pouch_space_metadata-capacity-faults PROPERTIES TIMEOUT 600
    LABELS "unit;local;pouch-space")
  set_tests_properties(pouch_space_metadata-repack pouch_space_metadata-repack-faults pouch_space_metadata-growth PROPERTIES TIMEOUT 240
    LABELS "unit;local;pouch-space")
  set_tests_properties(pouch_space_metadata-growth-faults PROPERTIES TIMEOUT 600
    LABELS "unit;local;pouch-space")
  set_tests_properties(pouch_space_reopen PROPERTIES TIMEOUT 30
    LABELS "unit;local;pouch-space")
  set_tests_properties(pouch_space_commit PROPERTIES TIMEOUT 30
    LABELS "unit;local;pouch-space")
  set_tests_properties(pouch_space_foundation PROPERTIES TIMEOUT 120
    LABELS "unit;local;pouch-space")

  # Every executable in this directory participates in the smoke test set.
  # The multifile queue control uses the SDK test from the main test tree.
  get_property(pouch_space_targets DIRECTORY PROPERTY BUILDSYSTEM_TARGETS)
  add_custom_target(pouch_space_smoke DEPENDS lc_unit_pouch)
  foreach(target IN LISTS pouch_space_targets)
    get_target_property(kind ${target} TYPE)
    if(kind STREQUAL "EXECUTABLE")
      add_dependencies(pouch_space_smoke ${target})
    endif()
  endforeach()
  if(CMAKE_CROSSCOMPILING_EMULATOR)
    # Self-exec fixtures also need the target loader when binfmt launches them.
    get_property(pouch_space_tests DIRECTORY PROPERTY TESTS)
    set_property(TEST ${pouch_space_tests} APPEND PROPERTY ENVIRONMENT
      "QEMU_LD_PREFIX=${CMAKE_SYSROOT}")
  endif()
  lc_apply_test_defaults()
endif()
