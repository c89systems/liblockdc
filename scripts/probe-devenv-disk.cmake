cmake_minimum_required(VERSION 3.21)

get_filename_component(root "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
set(workspace "${root}/build/devenv")
foreach(node IN ITEMS A B)
  set(client "${workspace}/state/bootstrap/lockd" client
    --config "${root}/devenv/client.yaml"
    --bundle "${workspace}/credentials/disk/client.pem"
    --server "https://localhost:${DISK_${node}_PORT}" --timeout 2s)
  string(RANDOM LENGTH 32 ALPHABET 0123456789abcdef suffix)
  set(key "devenv-readiness-${suffix}")
  execute_process(
    COMMAND ${client} acquire --namespace default --key "${key}"
      --owner devenv-readiness --ttl 10s --block=-1 --retries=-1 --output json
    RESULT_VARIABLE result OUTPUT_VARIABLE lease ERROR_VARIABLE diagnostic TIMEOUT 5)
  if(NOT result STREQUAL "0")
    message("disk-${node} readiness acquire failed (${result}): ${diagnostic}")
    continue()
  endif()

  foreach(field IN ITEMS lease_id txn_id fencing_token)
    string(JSON ${field} ERROR_VARIABLE invalid GET "${lease}" ${field})
    if(invalid)
      message("disk-${node} readiness response has no ${field}: ${invalid}")
      break()
    endif()
  endforeach()
  if(invalid)
    continue()
  endif()

  execute_process(
    COMMAND ${client} release --namespace default --key "${key}"
      --lease "${lease_id}" --txn-id "${txn_id}" --fencing-token "${fencing_token}" --rollback
    RESULT_VARIABLE result OUTPUT_QUIET ERROR_VARIABLE diagnostic TIMEOUT 5)
  if(result STREQUAL "0")
    string(TOLOWER "${node}" primary)
    execute_process(COMMAND "${CMAKE_COMMAND}" -E echo "${primary}")
    return()
  endif()
  message("disk-${node} readiness release failed (${result}): ${diagnostic}")
endforeach()
message(FATAL_ERROR "Neither disk node passed the readiness probe")
