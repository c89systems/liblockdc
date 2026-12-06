#!/usr/bin/env bash
set -euo pipefail

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(CDPATH= cd -- "$script_dir/.." && pwd)
timed_bin="$script_dir/run_timed.sh"

preset=${LOCKDC_VALGRIND_PRESET:-valgrind}
build_dir="$repo_root/build/$preset"
valgrind_bin=${VALGRIND:-valgrind}

if [ -n "${LOCKDC_VALGRIND_TESTS:-}" ]; then
  read -r -a valgrind_tests <<< "$LOCKDC_VALGRIND_TESTS"
else
  valgrind_tests=(
    lc_unit_streams
    lc_unit_engine_allocator
    lc_unit_contracts
    lc_unit_public_mock_usage
    lc_unit_runtime
    lc_unit_mutate_stream
    # The unified Pouch target replaced the retired pouch-client test target.
    lc_unit_pouch
    lc_unit_outbox
  )
fi

unset LD_LIBRARY_PATH

cd "$repo_root"

if ! command -v "$valgrind_bin" >/dev/null 2>&1; then
  printf '%s\n' \
    'PKT_DIAGNOSTIC_BEGIN' \
    'surface=make valgrind' \
    'phase=tool-discovery' \
    'status=failed' \
    'class=external-tool-unavailable' \
    'reason=valgrind-not-found' \
    'artifact=valgrind' \
    'next=install host Valgrind or set VALGRIND=/path/to/valgrind, then rerun make valgrind' \
    'PKT_DIAGNOSTIC_END' >&2
  exit 2
fi

"$timed_bin" "valgrind configure" cmake --preset "$preset"
"$timed_bin" "valgrind build" cmake --build --preset "$preset" --target "${valgrind_tests[@]}"

for test_name in "${valgrind_tests[@]}"; do
  test_path="$build_dir/tests/unit/$test_name"
  if [ ! -x "$test_path" ]; then
    printf '%s\n' \
      'PKT_DIAGNOSTIC_BEGIN' \
      'surface=make valgrind' \
      'phase=test-discovery' \
      'status=failed' \
      'class=build-artifact-missing' \
      "reason=valgrind-test-not-built" \
      "artifact=$test_path" \
      'next=inspect the valgrind preset build output and ensure the unit test target is enabled' \
      'PKT_DIAGNOSTIC_END' >&2
    exit 2
  fi

  test_cases=("${CMOCKA_TEST_FILTER:-*}")
  if [ "$test_name" = lc_unit_outbox ] && [ -z "${CMOCKA_TEST_FILTER:-}" ]; then
    # Native sanitizers own the full outbox inventory and timing contracts.
    # Instrument the shutdown/ownership regressions without timing load cases.
    test_cases=(
      test_pouch_dispatcher_wait_includes_worker_release
      test_pouch_reconciliation_preserves_allocator_domains
      test_pouch_dispatcher_stop_retains_inflight_receiver
      test_pouch_client_close_from_source_callback
      test_pouch_dispatcher_stop_timeout_preserves_handed_out_job
    )
  fi
  for test_case in "${test_cases[@]}"; do
    "$timed_bin" "valgrind $test_name $test_case" env LOCKDC_UNDER_VALGRIND=1 \
      CMOCKA_TEST_FILTER="$test_case" "$valgrind_bin" \
      --leak-check=full \
      --show-leak-kinds=definite,indirect \
      --track-origins=yes \
      --error-exitcode=97 \
      "$test_path"
  done
done
