#define _XOPEN_SOURCE 700
#include "../support/lc_test_tmp.h"
#include "budget.h"
#include "lc_api_internal.h"
#include "lc_collection_internal.h"
#include "lc_pouch_record.h"
#include "namespace.h"
#include "namespace_work.h"
#include "pouch_internal.h"
#include "space_internal.h"
#include <errno.h>
#ifdef __linux__
#include <ftw.h>
#include <sys/resource.h>
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define REQUIRE(condition)                                                     \
  do {                                                                         \
    if (!(condition)) {                                                        \
      fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #condition);          \
      exit(1);                                                                 \
    }                                                                          \
  } while (0)

static void ok(int rc, const lc_error *error) {
  if (rc != LC_OK)
    fprintf(stderr, "Pouch error %d: %s\n", rc,
            error->message ? error->message : "");
  REQUIRE(rc == LC_OK);
}

typedef struct observations {
  unsigned int attempts, pending, reclaimed, settled, errors;
} observations;

static pthread_mutex_t observation_lock = PTHREAD_MUTEX_INITIALIZER;
static observations observed;
static int observe_all_namespaces;
static const char work_namespace[] = "churn";

static void observe(const char *ns, const lc_pouch_maintenance_result *result,
                    int rc) {
  REQUIRE(!pthread_mutex_lock(&observation_lock));
  ++observed.attempts;
  if (rc == LC_OK && (observe_all_namespaces || !strcmp(ns, work_namespace))) {
    if (result->cleanup_pending_count)
      ++observed.pending;
    else
      ++observed.settled;
    if (result->cleanup_deleted_count)
      ++observed.reclaimed;
  } else if (rc != LC_OK && rc != LC_ERR_PENDING) {
    fprintf(stderr, "Background maintenance for %s returned %d\n", ns, rc);
    ++observed.errors;
  }
  REQUIRE(!pthread_mutex_unlock(&observation_lock));
}

static observations sample(void) {
  REQUIRE(!pthread_mutex_lock(&observation_lock));
  observations result = observed;
  REQUIRE(!pthread_mutex_unlock(&observation_lock));
  return result;
}

static uint64_t ns_now(clockid_t clock) {
  struct timespec now;
  REQUIRE(!clock_gettime(clock, &now));
  return (uint64_t)now.tv_sec * UINT64_C(1000000000) + (uint64_t)now.tv_nsec;
}

static void pause_ms(unsigned int milliseconds) {
  struct timespec delay = {milliseconds / 1000U,
                           (long)(milliseconds % 1000U) * 1000000L};
  while (nanosleep(&delay, &delay) != 0)
    REQUIRE(errno == EINTR);
}

typedef struct admission {
  int single_file, create;
  unsigned int interval;
  uint64_t minimum_reclaimable_bytes;
  const ps_io *io;
} admission;

static int admit(void *context, const char *path, const lc_allocator *allocator,
                 const lc_pouch_open_options *logical, lc_pouch **out,
                 lc_error *error) {
  const admission *mode = context;
  ps_pouch_state_options options = {.logical = *logical};
  options.logical.compaction_interval_seconds = mode->interval;
  options.logical.compaction_delete_grace_seconds = 1;
  options.logical.compaction_min_segment_count = 1;
  options.logical.compaction_min_reclaimable_bytes =
      mode->minimum_reclaimable_bytes;
  options.logical.compaction_throttling_disabled = 1;
  options.maximum_capacity = PS_DEFAULT_CAPACITY;
  options.io = mode->io;
  return mode->single_file
             ? ps_pouch_state_open(path, mode->create, allocator, &options, out,
                                   error)
             : lc_pouch_open(path, allocator, &options.logical, out, error);
}

static lc_client *open_client(const char *path, int single_file, int create,
                              int worker, unsigned int interval, int durable,
                              const ps_io *io, lc_error *error) {
  char endpoint[1400];
  lc_client_config config;
  lc_pouch_settings settings;
  lc_client *client = NULL;
  admission mode = {single_file, create, interval, 1, io};
  const char *endpoints[] = {endpoint};
  REQUIRE(snprintf(endpoint, sizeof(endpoint),
                   "pouch://%s?single_writer=false&background_compaction=%s&"
                   "query_indexing=false&queue_watch=false",
                   path, worker ? "true" : "false") < (int)sizeof(endpoint));
  lc_client_config_init(&config);
  lc_pouch_settings_init(&settings);
  settings.set_mask = LC_POUCH_SETTING_DURABLE_SYNC;
  settings.durable_sync = durable;
  config.endpoints = endpoints;
  config.endpoint_count = 1;
  config.pouch_settings = &settings;
  ok(lc_client_open_with_pouch_factory(&config, admit, &mode, &client, error),
     error);
  return client;
}

static lc_pouch *runtime(lc_client *client) {
  return ((lc_client_handle *)client)->pouch;
}

static lc_client *open_state_reclaim(const char *path, int create, int worker,
                                     unsigned int interval,
                                     unsigned long minimum,
                                     uint64_t ordinary_minimum,
                                     lc_error *error) {
  char endpoint[1400];
  const char *endpoints[] = {endpoint};
  lc_client_config config;
  lc_client *client = NULL;
  admission mode = {1, create, interval, ordinary_minimum, NULL};
  REQUIRE(snprintf(endpoint, sizeof(endpoint),
                   "pouch://%s?single_writer=false&background_compaction=%s&"
                   "terminal_reclaim_min_bytes=%lu&"
                   "query_indexing=false&queue_watch=false",
                   path, worker ? "true" : "false",
                   minimum) < (int)sizeof(endpoint));
  lc_client_config_init(&config);
  config.endpoints = endpoints;
  config.endpoint_count = 1;
  ok(lc_client_open_with_pouch_factory(&config, admit, &mode, &client, error),
     error);
  return client;
}

static void change_state(lc_client *client, const char *ns, const char *key,
                         const char *body, lc_error *error) {
  lc_acquire_req request;
  lc_lease *lease = NULL;
  lc_source *source = NULL;
  lc_acquire_req_init(&request);
  request.ns = ns;
  request.key = key;
  request.owner = "compaction-test";
  request.ttl_seconds = 60;
  ok(lc_acquire(client, &request, &lease, error), error);
  if (body) {
    ok(lc_source_from_memory(body, strlen(body), &source, error), error);
    ok(lc_lease_update(lease, source, NULL, error), error);
    lc_source_close(source);
  } else {
    ok(lc_lease_remove(lease, NULL, error), error);
  }
  ok(lc_lease_release(lease, NULL, error), error);
}

static void state_reclaim(const char *path, int pinned, lc_error *error) {
  enum { body_size = 128 * 1024 };
  char *body = malloc(body_size + 1U);
  lc_pouch_state_read_result captured = {0};
  lc_client *owner, *worker;
  lc_client_handle *generation = NULL;
  ps_root *root;
  ps_namespace *ns = NULL;
  ps_namespace_status state;
  ps_space *space;
  ps_stats before, current;
  uint64_t deadline;
  int terminal;

  REQUIRE(body);
  body[0] = body[body_size - 1U] = '"';
  memset(body + 1U, 'x', body_size - 2U);
  body[body_size] = '\0';
  owner = open_state_reclaim(path, 1, 0, 1, 1, 4 * PS_MIB, error);
  ok(lc_client_pin_current((lc_client_handle *)owner, &generation, error),
     error);
  root = ps_pouch_state_root(generation->pouch);
  space = ps_root_space(root);
  change_state(owner, work_namespace, "live", "{}", error);
  change_state(owner, work_namespace, "deleted", body, error);
  if (pinned)
    ok(lc_pouch_state_read(generation->pouch, work_namespace, "deleted",
                           &captured, error),
       error);
  change_state(owner, work_namespace, "deleted", NULL, error);
  ok(ps_root_namespace_acquire(root, work_namespace, 0, &ns, error), error);
  ok(ps_namespace_status_get(ns, &state, error), error);
  REQUIRE(state.active_segment == 1 && state.bound_segments == 1);
  ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                           error),
     error);
  REQUIRE(terminal);
  ps_namespace_release(ns);
  ok(ps_status(space, &before, error), error);
  lc_client_handle_release(generation);
  if (!pinned)
    lc_client_close(owner);

  REQUIRE(!pthread_mutex_lock(&observation_lock));
  memset(&observed, 0, sizeof(observed));
  REQUIRE(!pthread_mutex_unlock(&observation_lock));
  lc_pouch_test_compaction_observe = observe;
  worker = open_state_reclaim(path, 0, 1, 1, 1, 4 * PS_MIB, error);
  ok(lc_client_pin_current((lc_client_handle *)worker, &generation, error),
     error);
  space = ps_root_space(ps_pouch_state_root(generation->pouch));
  deadline = ns_now(CLOCK_MONOTONIC) + UINT64_C(10000000000);
  if (pinned) {
    unsigned char prefix[2];
    observations maintenance;
    do {
      maintenance = sample();
      if (maintenance.pending || maintenance.settled)
        break;
      pause_ms(10);
    } while (ns_now(CLOCK_MONOTONIC) < deadline);
    REQUIRE(maintenance.pending || maintenance.settled);
    ok(ps_status(space, &current, error), error);
    REQUIRE(current.allocated_bytes + body_size / 2U >= before.allocated_bytes);
    REQUIRE(captured.body &&
            lc_source_read(captured.body, prefix, sizeof(prefix), error) == 2 &&
            prefix[0] == '"' && prefix[1] == 'x');
    lc_pouch_state_read_result_cleanup(NULL, &captured);
    lc_client_close(owner);
    deadline = ns_now(CLOCK_MONOTONIC) + UINT64_C(10000000000);
  }
  do {
    ok(ps_status(space, &current, error), error);
    if (current.allocated_bytes + body_size / 2U < before.allocated_bytes)
      break;
    pause_ms(10);
  } while (ns_now(CLOCK_MONOTONIC) < deadline);
  REQUIRE(current.allocated_bytes + body_size / 2U < before.allocated_bytes);
  lc_pouch_state_read_result remaining = {0};
  ok(lc_pouch_state_read_metadata(generation->pouch, work_namespace, "deleted",
                                  &remaining, error),
     error);
  REQUIRE(!remaining.has_body);
  lc_pouch_state_read_result_cleanup(NULL, &remaining);
  ok(lc_pouch_state_read_metadata(generation->pouch, work_namespace, "live",
                                  &remaining, error),
     error);
  REQUIRE(remaining.has_body && remaining.bytes == 2);
  lc_pouch_state_read_result_cleanup(NULL, &remaining);
  lc_client_handle_release(generation);
  lc_client_close(worker);
  lc_pouch_test_compaction_observe = NULL;
  free(body);
}

static int state_source_storage(void *context,
                                const ps_namespace_source *source,
                                lc_error *error) {
  uint64_t *sizes = context;
  (void)error;
  if (source->kind == PS_CATALOG_SEGMENT && source->id <= 2)
    sizes[source->id - 1] = source->stored_bytes;
  return LC_OK;
}

static unsigned long terminal_turn(lc_pouch *pouch, const char *ns,
                                   lc_error *error) {
  lc_pouch_maintenance_options options = {0};
  lc_pouch_maintenance_result result = {0};
  unsigned long candidates;
  options.ns = ns;
  options.background = options.terminal_reclaim = 1;
  ok(ps_pouch_state_maintain(pouch, &options, &result, error), error);
  candidates = result.candidate_segment_count;
  lc_pouch_maintenance_result_cleanup(&pouch->allocator, &result);
  return candidates;
}

static void terminal_shared_body(const char *path, lc_error *error) {
  enum { live_size = 128 * 1024, deleted_size = 64 * 1024 };
  lc_client *owner = open_state_reclaim(path, 1, 1, 3600, 1, 4 * PS_MIB, error);
  char *payload = malloc(live_size + 1U);
  lc_client_handle *generation = NULL;
  lc_lease *lease = NULL;
  lc_acquire_req acquire;
  lc_metadata_req metadata = {0};
  lc_release_req rollback;
  ps_namespace *ns = NULL;
  uint64_t occupied[2] = {0}, before;

  REQUIRE(payload);
  memset(payload, 'x', live_size);
  payload[0] = '"';
  payload[live_size - 1U] = '"';
  payload[live_size] = '\0';
  change_state(owner, work_namespace, "live", payload, error);
  payload[deleted_size - 1U] = '"';
  payload[deleted_size] = '\0';
  change_state(owner, work_namespace, "deleted", payload, error);
  free(payload);
  change_state(owner, work_namespace, "deleted", NULL, error);
  lc_acquire_req_init(&acquire);
  acquire.ns = work_namespace;
  acquire.key = "live";
  acquire.owner = "metadata-stage";
  acquire.ttl_seconds = 60;
  ok(lc_acquire(owner, &acquire, &lease, error), error);
  metadata.has_retention_seconds = 1;
  metadata.retention_seconds = 3600;
  ok(lc_lease_metadata(lease, &metadata, error), error);
  ok(lc_client_pin_current((lc_client_handle *)owner, &generation, error),
     error);
  ok(ps_root_namespace_acquire(ps_pouch_state_root(generation->pouch),
                               work_namespace, 0, &ns, error),
     error);
  ok(ps_namespace_sources_visit(ns, state_source_storage, occupied, error),
     error);
  before = occupied[0];
  REQUIRE(before >= live_size + deleted_size && before < 2 * live_size);
  REQUIRE(terminal_turn(generation->pouch, work_namespace, error));
  ok(ps_namespace_sources_visit(ns, state_source_storage, occupied, error),
     error);
  REQUIRE(occupied[0] >= live_size && occupied[0] + deleted_size / 2U < before);
  lc_release_req_init(&rollback);
  rollback.rollback = 1;
  ok(lc_lease_release(lease, &rollback, error), error);
  ps_namespace_release(ns);
  lc_client_handle_release(generation);
  lc_client_close(owner);
}

static void terminal_resume(const char *path, lc_error *error) {
  enum { live_size = 720 * 1024 };
  lc_client *owner =
      open_state_reclaim(path, 1, 1, 3600, PS_MIB, 4 * PS_MIB, error);
  char *payload = malloc(live_size + 1U);
  lc_client_handle *generation = NULL;
  lc_pouch_state_read_result live = {0};
  ps_namespace *ns = NULL;
  uint64_t storage[2] = {0}, partial;
  char prefix[2];
  int terminal;

  REQUIRE(payload);
  memset(payload, 'x', live_size);
  payload[0] = '"';
  payload[220 * 1024 - 1] = '"';
  payload[220 * 1024] = '\0';
  change_state(owner, work_namespace, "first", payload, error);
  payload[120 * 1024 - 1] = '"';
  payload[120 * 1024] = '\0';
  change_state(owner, work_namespace, "second", payload, error);
  memset(payload + 1U, 'x', live_size - 2U);
  payload[live_size - 1] = '"';
  payload[live_size] = '\0';
  change_state(owner, work_namespace, "live", payload, error);
  free(payload);
  change_state(owner, work_namespace, "first", NULL, error);
  change_state(owner, work_namespace, "second", NULL, error);
  ok(lc_client_pin_current((lc_client_handle *)owner, &generation, error),
     error);
  ok(ps_root_namespace_acquire(ps_pouch_state_root(generation->pouch),
                               work_namespace, 0, &ns, error),
     error);
  ok(ps_namespace_sources_visit(ns, state_source_storage, storage, error),
     error);
  REQUIRE(storage[0] > PS_MIB && !storage[1]);
  REQUIRE(terminal_turn(generation->pouch, work_namespace, error));
  ok(ps_namespace_sources_visit(ns, state_source_storage, storage, error),
     error);
  partial = storage[0];
  REQUIRE(partial < PS_MIB && partial > live_size + PS_STREAM_PIECE_BYTES);
  ps_namespace_release(ns);
  lc_client_handle_release(generation);
  lc_client_close(owner);

  owner = open_state_reclaim(path, 0, 1, 3600, PS_MIB, 4 * PS_MIB, error);
  ok(lc_client_pin_current((lc_client_handle *)owner, &generation, error),
     error);
  ok(ps_root_namespace_acquire(ps_pouch_state_root(generation->pouch),
                               work_namespace, 0, &ns, error),
     error);
  ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                           error),
     error);
  REQUIRE(terminal);
  for (int pass = 0; pass < 12; ++pass) {
    terminal_turn(generation->pouch, work_namespace, error);
    ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                             error),
       error);
    if (!terminal)
      break;
  }
  REQUIRE(!terminal);
  ok(ps_namespace_sources_visit(ns, state_source_storage, storage, error),
     error);
  REQUIRE(storage[0] >= live_size &&
          storage[0] + PS_STREAM_PIECE_BYTES < partial);
  ok(lc_pouch_state_read(generation->pouch, work_namespace, "live", &live,
                         error),
     error);
  REQUIRE(live.has_body && live.bytes == live_size &&
          lc_source_read(live.body, prefix, sizeof(prefix), error) == 2 &&
          prefix[0] == '"' && prefix[1] == 'x');
  lc_pouch_state_read_result_cleanup(NULL, &live);
  ps_namespace_release(ns);
  lc_client_handle_release(generation);
  lc_client_close(owner);
}

static void terminal_revisit(const char *path, lc_error *error) {
  enum { prefix_size = 128 * 1024, live_size = 320 * 1024 };
  lc_client *owner =
      open_state_reclaim(path, 1, 1, 3600, prefix_size / 2, 4 * PS_MIB, error);
  lc_client *peer =
      open_state_reclaim(path, 0, 0, 3600, prefix_size / 2, 4 * PS_MIB, error);
  lc_client_handle *generation = NULL;
  ps_namespace *ns = NULL;
  uint64_t storage[2] = {0}, before, partial;
  char *payload = malloc(live_size + 1U);
  int terminal;

  REQUIRE(payload);
  payload[0] = '"';
  memset(payload + 1U, 'x', prefix_size - 2U);
  payload[prefix_size - 1U] = '"';
  payload[prefix_size] = '\0';
  change_state(owner, work_namespace, "prefix", payload, error);
  change_state(owner, work_namespace, "initial-dead", payload, error);
  memset(payload + 1U, 'x', live_size - 2U);
  payload[live_size - 1U] = '"';
  payload[live_size] = '\0';
  change_state(owner, work_namespace, "live-suffix", payload, error);
  free(payload);
  ok(lc_client_pin_current((lc_client_handle *)owner, &generation, error),
     error);
  ok(ps_root_namespace_acquire(ps_pouch_state_root(generation->pouch),
                               work_namespace, 0, &ns, error),
     error);
  ok(ps_namespace_rotate(ns, 1, error), error);
  change_state(owner, work_namespace, "initial-dead", NULL, error);
  ok(ps_namespace_sources_visit(ns, state_source_storage, storage, error),
     error);
  before = storage[0];
  REQUIRE(terminal_turn(generation->pouch, work_namespace, error));
  ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                           error),
     error);
  REQUIRE(terminal);
  ok(ps_namespace_sources_visit(ns, state_source_storage, storage, error),
     error);
  partial = storage[0];
  REQUIRE(partial + prefix_size / 2 < before);

  /* The peer deletes a body in the already visited prefix of the sealed
   * source. Its newly dead storage is below the ordinary cutoff. */
  change_state(peer, work_namespace, "prefix", NULL, error);
  for (int pass = 0; terminal && pass < 12; ++pass) {
    terminal_turn(generation->pouch, work_namespace, error);
    ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                             error),
       error);
  }
  REQUIRE(!terminal);
  ok(ps_namespace_sources_visit(ns, state_source_storage, storage, error),
     error);
  REQUIRE(storage[0] >= live_size && storage[0] + prefix_size / 2 < partial);
  ps_namespace_release(ns);
  lc_client_handle_release(generation);
  lc_client_close(peer);
  lc_client_close(owner);
}

typedef struct terminal_source_size {
  uint64_t id, bytes;
} terminal_source_size;

static int terminal_source_storage(void *context,
                                   const ps_namespace_source *source,
                                   lc_error *error) {
  terminal_source_size *size = context;
  (void)error;
  if (source->kind == PS_CATALOG_SEGMENT && source->id == size->id)
    size->bytes = source->stored_bytes;
  return LC_OK;
}

static void terminal_rotate_planning(const char *path, lc_error *error) {
  enum { body_size = 16 * 1024, minimum = 2 * body_size };
  lc_client *owner =
      open_state_reclaim(path, 1, 1, 3600, minimum, 4 * PS_MIB, error);
  ps_namespace *ns = NULL;
  ps_namespace_repack_result repack;
  uint64_t before[2] = {0}, after[2] = {0};
  char *payload = malloc(body_size + 1U);
  char key[24];
  int terminal;

  REQUIRE(payload);
  memset(payload, 'x', body_size);
  payload[0] = payload[body_size - 1U] = '"';
  payload[body_size] = '\0';
  for (int i = 0; i < 300; ++i) {
    REQUIRE(snprintf(key, sizeof(key), "planning-%d", i) > 0);
    change_state(owner, work_namespace, key, "{}", error);
  }
  change_state(owner, work_namespace, "discard", payload, error);
  ok(ps_root_namespace_acquire(ps_pouch_state_root(runtime(owner)),
                               work_namespace, 0, &ns, error),
     error);
  ok(ps_namespace_rotate(ns, 1, error), error);
  change_state(owner, work_namespace, "discard", NULL, error);
  change_state(owner, work_namespace, "live-a", "{}", error);
  change_state(owner, work_namespace, "live-b", "{}", error);
  change_state(owner, work_namespace, "erase", payload, error);
  change_state(owner, work_namespace, "discard", payload, error);
  free(payload);
  ok(ps_namespace_rotate(ns, 2, error), error);
  change_state(owner, work_namespace, "discard", NULL, error);
  ok(ps_namespace_checkpoint_flush(ns, error), error);
  for (uint64_t id = 1; id <= 2; ++id) {
    uint64_t replaced = 0;
    for (int pass = 0; pass < 12; ++pass) {
      ok(ps_namespace_repack(ns, PS_CATALOG_SEGMENT, id, 8, NULL, NULL, &repack,
                             error),
         error);
      replaced += repack.replaced;
      if (!repack.pending)
        break;
    }
    REQUIRE(replaced && !repack.pending);
  }
  change_state(owner, work_namespace, "erase", NULL, error);
  ok(ps_namespace_checkpoint_flush(ns, error), error);
  ps_namespace_release(ns);
  lc_client_close(owner);

  owner = open_state_reclaim(path, 0, 1, 3600, minimum, 4 * PS_MIB, error);
  ok(ps_root_namespace_acquire(ps_pouch_state_root(runtime(owner)),
                               work_namespace, 0, &ns, error),
     error);
  ok(ps_namespace_sources_visit(ns, state_source_storage, before, error),
     error);
  REQUIRE(before[1] >= body_size);
  /* Fully live or below-threshold sparse sources require exact planning. */
  REQUIRE(!terminal_turn(runtime(owner), work_namespace, error));
  for (int pass = 0; pass < 3; ++pass) {
    REQUIRE(snprintf(key, sizeof(key), "planning-%d", pass) > 0);
    change_state(owner, work_namespace, key, NULL, error);
    terminal_turn(runtime(owner), work_namespace, error);
  }
  ok(ps_namespace_sources_visit(ns, state_source_storage, after, error), error);
  REQUIRE(after[1] && after[1] + body_size / 2 < before[1]);
  ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                           error),
     error);
  REQUIRE(terminal);
  ps_namespace_release(ns);
  lc_client_close(owner);
}

static void terminal_rotate(const char *path, lc_error *error) {
  enum {
    deferred_sources = PS_NAMESPACE_REPACK_BYTES / PS_STREAM_PIECE_BYTES,
    live_keys = 640
  };
  lc_client *owner = open_state_reclaim(path, 1, 1, 3600, 1, 4 * PS_MIB, error);
  lc_client_handle *generation = NULL;
  ps_namespace *ns = NULL;
  terminal_source_size first = {1, 0}, last = {deferred_sources + 1U, 0};
  uint64_t before;
  char key[32];
  int terminal;

  for (int id = 1; id <= deferred_sources + 1; ++id) {
    int keys = id == 1 ? live_keys : id == deferred_sources + 1 ? 0 : 2;
    for (int i = 0; i < keys; ++i) {
      REQUIRE(snprintf(key, sizeof(key), "rotation-%d-%d", id, i) > 0);
      change_state(owner, work_namespace, key, "{}", error);
    }
    change_state(owner, work_namespace, "discard", "{}", error);
    if (!ns)
      ok(ps_root_namespace_acquire(ps_pouch_state_root(runtime(owner)),
                                   work_namespace, 0, &ns, error),
         error);
    ok(ps_namespace_rotate(ns, (uint64_t)id, error), error);
    change_state(owner, work_namespace, "discard", NULL, error);
  }
  ok(ps_namespace_checkpoint_flush(ns, error), error);
  ps_namespace_release(ns);
  lc_client_close(owner);

  owner = open_state_reclaim(path, 0, 1, 3600, 1, 4 * PS_MIB, error);
  ok(lc_client_pin_current((lc_client_handle *)owner, &generation, error),
     error);
  ok(ps_root_namespace_acquire(ps_pouch_state_root(generation->pouch),
                               work_namespace, 0, &ns, error),
     error);
  ok(ps_namespace_sources_visit(ns, terminal_source_storage, &first, error),
     error);
  before = first.bytes;
  REQUIRE(before);

  /* The first cold index consumes the range allowance. The other cold
   * candidates exhaust the remaining piece allowance without copying. */
  terminal_turn(generation->pouch, work_namespace, error);
  ok(ps_namespace_sources_visit(ns, terminal_source_storage, &last, error),
     error);
  REQUIRE(last.bytes);
  terminal_turn(generation->pouch, work_namespace, error);
  last.bytes = 0;
  ok(ps_namespace_sources_visit(ns, terminal_source_storage, &last, error),
     error);
  REQUIRE(!last.bytes);
  ok(ps_namespace_sources_visit(ns, terminal_source_storage, &first, error),
     error);
  REQUIRE(first.bytes == before);

  for (int pass = 0; pass < 24; ++pass) {
    ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                             error),
       error);
    if (!terminal)
      break;
    terminal_turn(generation->pouch, work_namespace, error);
  }
  REQUIRE(!terminal);
  ok(ps_namespace_sources_visit(ns, terminal_source_storage, &first, error),
     error);
  REQUIRE(first.bytes && first.bytes < before);
  ps_namespace_release(ns);
  lc_client_handle_release(generation);
  lc_client_close(owner);
}

static void terminal_budget(const char *path, int pending_prefix,
                            lc_error *error) {
  enum { sparse_sources = 5, live_size = 60 * 1024, dead_size = 16 * 1024 };
  lc_client *owner = open_state_reclaim(path, 1, 1, 3600, 1, 4 * PS_MIB, error);
  lc_client_handle *generation = NULL;
  ps_namespace *ns = NULL;
  ps_namespace_repack_result repack;
  int first = pending_prefix ? 2 : 1;
  terminal_source_size trailing = {(uint64_t)(first + sparse_sources), 0};
  uint64_t before, visited = 0;
  char *payload = malloc(live_size + 1U);
  char live[32], tiny[32];
  int terminal;

  REQUIRE(payload);
  payload[0] = '"';
  memset(payload + 1U, 'x', live_size - 2U);
  payload[live_size - 1U] = '"';
  payload[live_size] = '\0';
  ok(lc_client_pin_current((lc_client_handle *)owner, &generation, error),
     error);
  if (pending_prefix) {
    uint64_t replaced = 0;
    /* A large, fully live sparse source needs several turns to rebuild its
     * exact live-range index after reopen. */
    for (int i = 0; i < 768; ++i) {
      REQUIRE(snprintf(live, sizeof(live), "prefix-%d", i) > 0);
      change_state(owner, work_namespace, live, "{}", error);
    }
    change_state(owner, work_namespace, "discard", payload, error);
    ok(ps_root_namespace_acquire(ps_pouch_state_root(generation->pouch),
                                 work_namespace, 0, &ns, error),
       error);
    ok(ps_namespace_rotate(ns, 1, error), error);
    change_state(owner, work_namespace, "discard", NULL, error);
    ok(ps_namespace_checkpoint_flush(ns, error), error);
    for (int pass = 0; pass < 12; ++pass) {
      ok(ps_namespace_repack(ns, PS_CATALOG_SEGMENT, 1, 8, NULL, NULL, &repack,
                             error),
         error);
      replaced += repack.replaced;
      if (!repack.pending)
        break;
    }
    REQUIRE(replaced && !repack.pending);
  }
  for (int i = first; i <= first + sparse_sources; ++i) {
    REQUIRE(snprintf(live, sizeof(live), "live-%d", i) > 0);
    REQUIRE(snprintf(tiny, sizeof(tiny), "tiny-%d", i) > 0);
    change_state(owner, work_namespace, live, payload, error);
    change_state(owner, work_namespace, tiny, "{}", error);
    payload[dead_size - 1U] = '"';
    payload[dead_size] = '\0';
    change_state(owner, work_namespace, "discard", payload, error);
    payload[dead_size - 1U] = payload[dead_size] = 'x';
    if (!ns)
      ok(ps_root_namespace_acquire(ps_pouch_state_root(generation->pouch),
                                   work_namespace, 0, &ns, error),
         error);
    ok(ps_namespace_rotate(ns, (uint64_t)i, error), error);
    change_state(owner, work_namespace, "discard", NULL, error);
  }
  free(payload);
  ok(ps_namespace_checkpoint_flush(ns, error), error);
  for (int i = first; i < first + sparse_sources; ++i) {
    ok(ps_namespace_repack(ns, PS_CATALOG_SEGMENT, (uint64_t)i, 8, NULL, NULL,
                           &repack, error),
       error);
    REQUIRE(repack.replaced && !repack.pending);
  }
  for (int i = first; i < first + sparse_sources; ++i) {
    REQUIRE(snprintf(tiny, sizeof(tiny), "tiny-%d", i) > 0);
    change_state(owner, work_namespace, tiny, NULL, error);
  }
  ok(ps_namespace_checkpoint_flush(ns, error), error);
  /* The newly dead ranges in these sparse sources cannot save a cell. */
  for (int i = first; i < first + sparse_sources; ++i) {
    ok(ps_namespace_repack(ns, PS_CATALOG_SEGMENT, (uint64_t)i, 8, NULL, NULL,
                           &repack, error),
       error);
    REQUIRE(!repack.replaced && !repack.pending);
    visited += repack.visited;
  }
  REQUIRE(visited > PS_NAMESPACE_REPACK_BYTES / PS_STREAM_PIECE_BYTES);
  if (pending_prefix) {
    ps_namespace_release(ns);
    lc_client_handle_release(generation);
    lc_client_close(owner);
    owner = open_state_reclaim(path, 0, 1, 3600, 1, 4 * PS_MIB, error);
    ok(lc_client_pin_current((lc_client_handle *)owner, &generation, error),
       error);
    ok(ps_root_namespace_acquire(ps_pouch_state_root(generation->pouch),
                                 work_namespace, 0, &ns, error),
       error);
  }
  ok(ps_namespace_sources_visit(ns, terminal_source_storage, &trailing, error),
     error);
  before = trailing.bytes;
  REQUIRE(terminal_turn(generation->pouch, work_namespace, error) >=
          sparse_sources + 1);
  ok(ps_namespace_sources_visit(ns, terminal_source_storage, &trailing, error),
     error);
  REQUIRE(trailing.bytes == before);
  ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                           error),
     error);
  REQUIRE(terminal);
  if (pending_prefix) {
    /* The later source must shrink even while the leading scan is pending. */
    for (int pass = 0; pass < 3; ++pass)
      terminal_turn(generation->pouch, work_namespace, error);
    ok(ps_namespace_sources_visit(ns, terminal_source_storage, &trailing,
                                  error),
       error);
    REQUIRE(trailing.bytes >= live_size &&
            trailing.bytes + dead_size / 2 < before);
    ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                             error),
       error);
    REQUIRE(terminal);
  }
  for (int pass = 0; terminal && pass < (pending_prefix ? 16 : 8); ++pass) {
    terminal_turn(generation->pouch, work_namespace, error);
    ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                             error),
       error);
  }
  REQUIRE(!terminal);
  ok(ps_namespace_sources_visit(ns, terminal_source_storage, &trailing, error),
     error);
  REQUIRE(trailing.bytes >= live_size &&
          trailing.bytes + dead_size / 2 < before);
  ps_namespace_release(ns);
  lc_client_handle_release(generation);
  lc_client_close(owner);
}

enum terminal_cold_case {
  TERMINAL_COLD_LIVE,
  TERMINAL_COLD_ELIGIBLE,
  TERMINAL_COLD_INDEPENDENT
};

static void terminal_cold_ranges(const char *path, int sources, int live_keys,
                                 enum terminal_cold_case shape,
                                 lc_error *error) {
  lc_client *owner = open_state_reclaim(path, 1, 1, 3600, 1, 4 * PS_MIB, error);
  lc_client_handle *generation = NULL;
  ps_namespace *ns = NULL;
  ps_namespace_repack_result repack;
  uint64_t before[2] = {0}, after[2] = {0};
  char key[24];
  int terminal, repacked = shape != TERMINAL_COLD_ELIGIBLE;

  ok(lc_client_pin_current((lc_client_handle *)owner, &generation, error),
     error);
  for (int id = 1; id <= sources; ++id) {
    for (int i = 0; i < live_keys; ++i) {
      REQUIRE(snprintf(key, sizeof(key), "live-%d-%d", id, i) > 0);
      change_state(owner, work_namespace, key, "{}", error);
    }
    change_state(owner, work_namespace, "discard", "{}", error);
    if (!ns)
      ok(ps_root_namespace_acquire(ps_pouch_state_root(generation->pouch),
                                   work_namespace, 0, &ns, error),
         error);
    ok(ps_namespace_rotate(ns, (uint64_t)id, error), error);
    change_state(owner, work_namespace, "discard", NULL, error);
  }
  if (shape == TERMINAL_COLD_INDEPENDENT) {
    change_state(owner, work_namespace, "independent-live", "{}", error);
    change_state(owner, work_namespace, "independent-dead", "{}", error);
    ok(ps_namespace_rotate(ns, (uint64_t)sources + 1U, error), error);
    change_state(owner, work_namespace, "independent-dead", NULL, error);
  }
  ok(ps_namespace_checkpoint_flush(ns, error), error);
  for (int id = 1; repacked && id <= sources; ++id) {
    for (int pass = 0; pass < 12; ++pass) {
      ok(ps_namespace_repack(ns, PS_CATALOG_SEGMENT, (uint64_t)id, 8, NULL,
                             NULL, &repack, error),
         error);
      if (!repack.pending)
        break;
    }
    REQUIRE(!repack.pending);
  }
  ok(ps_namespace_sources_visit(ns, state_source_storage, before, error),
     error);
  REQUIRE(before[0]);
  if (repacked)
    REQUIRE(before[0] < PS_STREAM_PIECE_BYTES);
  if (shape == TERMINAL_COLD_INDEPENDENT)
    REQUIRE(sources == 1 && before[1] && before[1] < PS_NAMESPACE_REPACK_BYTES);
  ps_namespace_release(ns);
  lc_client_handle_release(generation);
  lc_client_close(owner);

  owner = open_state_reclaim(path, 0, 1, 3600, 1, 4 * PS_MIB, error);
  ok(lc_client_pin_current((lc_client_handle *)owner, &generation, error),
     error);
  ok(ps_root_namespace_acquire(ps_pouch_state_root(generation->pouch),
                               work_namespace, 0, &ns, error),
     error);
  /* Building cold range indexes must yield, including for a source that the
   * fast estimate already proves eligible. A later source can still reclaim. */
  terminal_turn(generation->pouch, work_namespace, error);
  ok(ps_namespace_sources_visit(ns, state_source_storage, after, error), error);
  REQUIRE(after[0] == before[0]);
  if (shape == TERMINAL_COLD_INDEPENDENT)
    REQUIRE(after[1] && after[1] < before[1]);
  ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                           error),
     error);
  REQUIRE(terminal);
  for (int pass = 0; terminal && pass < 12; ++pass) {
    terminal_turn(generation->pouch, work_namespace, error);
    ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                             error),
       error);
  }
  REQUIRE(!terminal);
  ok(ps_namespace_sources_visit(ns, state_source_storage, after, error), error);
  if (repacked)
    REQUIRE(after[0] == before[0]);
  else
    REQUIRE(after[0] && after[0] < before[0]);
  ps_namespace_release(ns);
  lc_client_handle_release(generation);
  lc_client_close(owner);
}

static void terminal_below_threshold(const char *path, lc_error *error) {
  enum { body_size = 128 * 1024, ordinary_minimum = 64 * 1024 };
  lc_client *owner =
      open_state_reclaim(path, 1, 1, 3600, PS_MIB, ordinary_minimum, error);
  const char *closed = "closed";
  char *payload = malloc(body_size + 1U);
  lc_client_handle *generation = NULL;
  lc_pouch_state_write_result written = {0};
  lc_pouch *pouch;
  lc_source *body = NULL;
  ps_namespace *ns = NULL;
  ps_namespace_status state;
  uint64_t occupied[2] = {0}, before;
  int terminal;

  REQUIRE(payload);
  payload[0] = payload[body_size - 1U] = '"';
  memset(payload + 1U, 'x', body_size - 2U);
  payload[body_size] = '\0';
  ok(lc_client_pin_current((lc_client_handle *)owner, &generation, error),
     error);
  pouch = generation->pouch;
  change_state(owner, work_namespace, "live", "{}", error);
  change_state(owner, work_namespace, "deleted", "{}", error);
  change_state(owner, work_namespace, "deleted", NULL, error);
  ok(lc_source_from_memory("{}", 2U, &body, error), error);
  ok(lc_pouch_state_write(pouch, work_namespace, "later", body, NULL, &written,
                          error),
     error);
  lc_source_close(body);
  lc_pouch_state_write_result_cleanup(&pouch->allocator, &written);
  ok(ps_root_namespace_acquire(ps_pouch_state_root(pouch), work_namespace, 0,
                               &ns, error),
     error);
  ok(ps_namespace_status_get(ns, &state, error), error);
  REQUIRE(state.pending_keys);
  ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                           error),
     error);
  REQUIRE(terminal);
  REQUIRE(!terminal_turn(pouch, work_namespace, error));
  ok(ps_namespace_status_get(ns, &state, error), error);
  REQUIRE(!state.pending_keys);
  ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                           error),
     error);
  REQUIRE(!terminal);
  /* The active source now exceeds the per-pass copy budget but is smaller
   * than the configured size at which terminal maintenance can seal it. */
  for (int i = 0; i < 3; ++i) {
    change_state(owner, work_namespace, "deleted", payload, error);
    change_state(owner, work_namespace, "deleted", NULL, error);
  }
  ok(ps_namespace_status_get(ns, &state, error), error);
  REQUIRE(state.active_segment == 1 && state.tail > PS_NAMESPACE_REPACK_BYTES &&
          state.tail < PS_MIB);
  REQUIRE(!terminal_turn(pouch, work_namespace, error));
  ok(ps_namespace_status_get(ns, &state, error), error);
  REQUIRE(state.active_segment == 1 && state.bound_segments == 1);
  ps_namespace_release(ns);

  change_state(owner, closed, "live", "{}", error);
  change_state(owner, closed, "deleted", payload, error);
  ok(ps_root_namespace_acquire(ps_pouch_state_root(pouch), closed, 0, &ns,
                               error),
     error);
  ok(ps_namespace_rotate(ns, 1, error), error);
  change_state(owner, closed, "deleted", NULL, error);
  ok(ps_namespace_sources_visit(ns, state_source_storage, occupied, error),
     error);
  before = occupied[0];
  REQUIRE(before >= body_size && before < PS_NAMESPACE_REPACK_BYTES);
  REQUIRE(terminal_turn(pouch, closed, error));
  ok(ps_namespace_sources_visit(ns, state_source_storage, occupied, error),
     error);
  REQUIRE(occupied[0] && occupied[0] + ordinary_minimum < before);
  ps_namespace_release(ns);
  lc_client_handle_release(generation);
  lc_client_close(owner);
  free(payload);
}

static void terminal_sources(const char *path, lc_error *error) {
  enum { body_size = 128 * 1024 };
  const char *other = "other";
  char *body = malloc(body_size + 1U);
  lc_client *owner, *worker;
  lc_client_handle *generation = NULL, *reader = NULL;
  lc_pouch_state_read_result captured = {0};
  ps_namespace *ns = NULL;
  ps_root *root;
  ps_stats stats;
  uint64_t before[2] = {0}, after[2] = {0};
  unsigned int pass;
  int terminal;

  REQUIRE(body);
  body[0] = body[body_size - 1U] = '"';
  memset(body + 1U, 'x', body_size - 2U);
  body[body_size] = '\0';
  owner = open_state_reclaim(path, 1, 0, 1, 1, 4 * PS_MIB, error);
  ok(lc_client_pin_current((lc_client_handle *)owner, &generation, error),
     error);
  root = ps_pouch_state_root(generation->pouch);
  change_state(owner, work_namespace, "first-live", "{}", error);
  change_state(owner, work_namespace, "first-delete", body, error);
  ok(ps_root_namespace_acquire(root, work_namespace, 0, &ns, error), error);
  ok(ps_namespace_rotate(ns, 1, error), error);
  change_state(owner, work_namespace, "second-live", "{}", error);
  change_state(owner, work_namespace, "second-delete", body, error);
  ok(ps_namespace_rotate(ns, 2, error), error);
  change_state(owner, work_namespace, "first-delete", NULL, error);
  change_state(owner, work_namespace, "second-delete", NULL, error);
  ok(ps_namespace_rotate(ns, 3, error), error);
  ok(ps_namespace_sources_visit(ns, state_source_storage, before, error),
     error);
  REQUIRE(before[0] >= body_size && before[1] >= body_size);
  ps_namespace_release(ns);
  lc_client_handle_release(generation);
  lc_client_close(owner);

  worker = open_state_reclaim(path, 0, 1, 3600, 1, 4 * PS_MIB, error);
  ok(lc_client_pin_current((lc_client_handle *)worker, &generation, error),
     error);
  root = ps_pouch_state_root(generation->pouch);
  ok(ps_root_namespace_acquire(root, work_namespace, 0, &ns, error), error);
  owner = open_state_reclaim(path, 0, 0, 1, 1, 4 * PS_MIB, error);
  change_state(owner, other, "live", "{}", error);
  change_state(owner, other, "deleted", body, error);
  ok(lc_client_pin_current((lc_client_handle *)owner, &reader, error), error);
  ok(lc_pouch_state_read(reader->pouch, other, "deleted", &captured, error),
     error);
  change_state(owner, other, "deleted", NULL, error);
  terminal_turn(generation->pouch, other, error);

  for (pass = 0; pass < 12; ++pass) {
    terminal_turn(generation->pouch, work_namespace, error);
    ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_TERMINAL, &terminal,
                             error),
       error);
    if (!terminal)
      break;
  }
  REQUIRE(pass < 12);
  ok(ps_namespace_sources_visit(ns, state_source_storage, after, error), error);
  REQUIRE(after[0] && after[0] + body_size / 2U < before[0]);
  REQUIRE(after[1] && after[1] + body_size / 2U < before[1]);
  ok(ps_status(ps_root_space(root), &stats, error), error);
  REQUIRE(stats.retired_bytes >= body_size / 2U);
  REQUIRE(lc_source_read(captured.body, body, 1, error) == 1 && body[0] == '"');
  ps_namespace_release(ns);
  lc_pouch_state_read_result_cleanup(NULL, &captured);
  lc_client_handle_release(reader);
  lc_client_close(owner);
  lc_client_handle_release(generation);
  lc_client_close(worker);
  free(body);
}

static lc_collection *named_collection(lc_client *client, const char *ns,
                                       const char *name, int create,
                                       lc_error *error) {
  lc_collection_config config = {ns, name};
  lc_collection *out = NULL;
  ok(create ? lc_client_create_collection(client, &config, &out, error)
            : lc_client_open_collection(client, &config, &out, error),
     error);
  return out;
}

static lc_collection *collection(lc_client *client, const char *ns, int create,
                                 lc_error *error) {
  return named_collection(client, ns, "events", create, error);
}

static lc_collection_append_res
append_with_receipt(lc_collection *out, uint64_t entry, const char *body,
                    size_t bytes, lc_error *error) {
  char id[32];
  lc_collection_append_req request;
  lc_collection_append_res result = {0};
  lc_source *source = NULL;
  REQUIRE(snprintf(id, sizeof(id), "%llu", (unsigned long long)entry) > 0);
  lc_collection_append_req_init(&request);
  request.append_id = id;
  ok(lc_source_from_memory(body, bytes, &source, error), error);
  ok(lc_collection_append(out, &request, source, &result, error), error);
  lc_source_close(source);
  return result;
}

static uint64_t append(lc_collection *out, uint64_t entry, const char *body,
                       size_t bytes, lc_error *error) {
  lc_collection_append_res result =
      append_with_receipt(out, entry, body, bytes, error);
  REQUIRE(!result.duplicate && result.bytes == bytes);
  return result.position;
}

static void expect_collection(lc_collection *out, uint64_t live,
                              uint64_t position, lc_error *error) {
  lc_collection_head_res head = {0};
  ok(lc_collection_head(out, &head, error), error);
  REQUIRE(head.live_count == live && head.upper_position == position);
}

static void regression(const char *path, int single_file, int pressure,
                       lc_error *error) {
  static const char body[] = "{\"n\":1}";
  lc_client *owner = open_client(path, single_file, 1, 0, 1, 0, NULL, error);
  lc_collection *pinned = collection(owner, work_namespace, 1, error);
  lc_collection_handle *handle = pinned->impl;
  REQUIRE(append(pinned, 1, body, sizeof(body) - 1, error) == 1);
  REQUIRE(append(pinned, 2, body, sizeof(body) - 1, error) == 2);
  lc_collection_delete_res deleted;
  ok(lc_collection_delete_entry(pinned, 1, &deleted, error), error);
  lc_collection_lock pin = {0};
  ok(lc_collection_metadata_enter(handle, 0, error), error);
  ok(lc_collection_read_pin(handle, handle->head.snapshot, &pin, error), error);
  lc_collection_metadata_leave(handle);

  lc_pouch_maintenance_options options = {.ns = work_namespace, .force = 1};
  lc_pouch_maintenance_result result = {0};
  ok(lc_pouch_maintenance_run(runtime(owner), &options, &result, error), error);
  REQUIRE(result.compacted_collection_count == 1 &&
          result.cleanup_pending_count);
  lc_pouch_maintenance_result_cleanup(NULL, &result);

  ps_budget *claim = NULL;
  ps_space *space = NULL;
  if (pressure) {
    ps_budget_plan plan = {.payload_bytes = 5 * PS_MIB};
    space = ps_root_space(ps_pouch_state_root(runtime(owner)));
    ok(ps_budget_open(space, &plan, &claim, error), error);
    int level;
    uint64_t available;
    ok(ps_maintenance_pressure(space, 0, &level, &available, error), error);
    REQUIRE(level == PS_PRESSURE_ADVISORY);
  }
  lc_pouch_test_compaction_observe = observe;
  lc_client *worker = open_client(path, single_file, 0, 1, 1, 0, NULL, error);
  uint64_t deadline = ns_now(CLOCK_MONOTONIC) + UINT64_C(10000000000);
  while (sample().pending == 0 && ns_now(CLOCK_MONOTONIC) < deadline)
    pause_ms(10);
  REQUIRE(sample().pending > 0);
  lc_collection *other = collection(worker, "independent", 1, error);
  REQUIRE(append(other, 1, body, sizeof(body) - 1, error) == 1);
  expect_collection(other, 1, 1, error);
  uint64_t started = ns_now(CLOCK_MONOTONIC);
  observations before = sample();
  pause_ms(2200);
  observations after = sample();
  unsigned int attempts = after.attempts - before.attempts;
  uint64_t seconds = (ns_now(CLOCK_MONOTONIC) - started) / UINT64_C(1000000000);
  /* Advisory pressure shares the regular cadence from its initial pass.
   * Allow a pass already in flight when sampling began. */
  uint64_t limit = 1 + (seconds + 1);
  printf("Pinned window: %u passes, %u pending, %u errors, limit %llu\n",
         attempts, after.pending - before.pending, after.errors,
         (unsigned long long)limit);
  REQUIRE(!after.errors && after.pending > before.pending);
  REQUIRE(attempts <= limit);
  if (claim) {
    REQUIRE(ps_maintenance_pressure_requested(space));
    ok(ps_budget_close(claim, error), error);
    ps_stats status;
    ok(ps_status(space, &status, error), error);
    REQUIRE(status.capacity == PS_DEFAULT_CAPACITY);
  }

  lc_collection_lock_leave(&pin);
  deadline = ns_now(CLOCK_MONOTONIC) + UINT64_C(10000000000);
  observations done;
  do {
    done = sample();
    if (done.reclaimed > after.reclaimed && done.settled > after.settled)
      break;
    pause_ms(10);
  } while (ns_now(CLOCK_MONOTONIC) < deadline);
  REQUIRE(!done.errors && done.reclaimed > after.reclaimed &&
          done.settled > after.settled);
  expect_collection(pinned, 1, 2, error);
  expect_collection(other, 1, 1, error);
  lc_collection_close(other);
  lc_client_close(worker);
  lc_pouch_test_compaction_observe = NULL;
  lc_collection_close(pinned);
  lc_client_close(owner);
}

static ssize_t count_record_reads(void *context, int fd, void *bytes, size_t n,
                                  off_t offset) {
  size_t *count = context;
  ssize_t rc = ps_native_io.read(NULL, fd, bytes, n, offset);
  if (n == LC_POUCH_RECORD_HEADER_BYTES && rc == (ssize_t)n &&
      !memcmp(bytes, "LHCP", 4))
    ++*count;
  return rc;
}

static void projection_reuse(const char *path, lc_error *error) {
  static const char body[] = "{\"n\":1}";
  size_t reads = 0;
  ps_io io = ps_native_io;
  io.context = &reads;
  io.read = count_record_reads;
  lc_client *worker = open_client(path, 1, 1, 0, 1, 1, &io, error);
  lc_client *peer = open_client(path, 1, 0, 0, 1, 1, NULL, error);
  lc_collection *events = collection(peer, work_namespace, 1, error);
  lc_pouch_maintenance_options background = {.ns = work_namespace,
                                             .background = 1};
  lc_pouch_maintenance_options forced = {.ns = work_namespace, .force = 1};
  lc_pouch_maintenance_result result = {0};
  for (uint64_t i = 1; i <= 48; ++i)
    REQUIRE(append(events, i, body, sizeof(body) - 1, error) == i);
  /* A snapshot with an empty active segment isolates projection replay from
   * the canonical recovery that a checkpoint generation change can require. */
  ok(lc_pouch_maintenance_run(runtime(peer), &forced, &result, error), error);
  REQUIRE(result.compacted_collection_count == 1);
  lc_pouch_maintenance_result_cleanup(NULL, &result);
  reads = 0;
  ok(lc_pouch_maintenance_run(runtime(worker), &background, NULL, error),
     error);
  size_t cold = reads;
  reads = 0;
  ok(lc_pouch_maintenance_run(runtime(worker), &background, NULL, error),
     error);
  printf("Maintenance canonical header reads: cold=%zu warm=%zu\n", cold,
         reads);
  REQUIRE(cold >= 40 && reads < cold / 4);
  ps_space *space = ps_root_space(ps_pouch_state_root(runtime(worker)));
  ps_stats status;
  ok(ps_status(space, &status, error), error);
  REQUIRE(!status.retained_payload_bytes);

  REQUIRE(append(events, 49, body, sizeof(body) - 1, error) == 49);
  lc_collection_metadata_req policy = {.has_max_entries = 1, .max_entries = 48};
  lc_collection_info info;
  ok(lc_collection_metadata(events, &policy, &info, error), error);
  ok(lc_pouch_maintenance_run(runtime(worker), &background, &result, error),
     error);
  REQUIRE(result.retention_deleted_state_count == 1);
  lc_pouch_maintenance_result_cleanup(NULL, &result);
  expect_collection(events, 48, 49, error);

  REQUIRE(append(events, 50, body, sizeof(body) - 1, error) == 50);
  ok(lc_pouch_maintenance_run(runtime(peer), &forced, &result, error), error);
  REQUIRE(result.compacted_collection_count == 1);
  lc_pouch_maintenance_result_cleanup(NULL, &result);
  reads = 0;
  ok(lc_pouch_maintenance_run(runtime(worker), &background, NULL, error),
     error);
  REQUIRE(reads >= 40);
  expect_collection(events, 48, 50, error);

  ok(lc_collection_drop(events, error), error);
  lc_collection_close(events);
  events = collection(peer, work_namespace, 1, error);
  REQUIRE(append(events, 1, body, sizeof(body) - 1, error) == 1);
  ok(lc_pouch_maintenance_run(runtime(worker), &background, NULL, error),
     error);
  expect_collection(events, 1, 1, error);
  lc_collection_close(events);
  lc_client_close(peer);
  lc_client_close(worker);
}

static int stop_compactor(void *context, lc_collection *events, int phase,
                          lc_error *error) {
  (void)events;
  (void)error;
  if (phase == *(const int *)context)
    _exit(73);
  return LC_OK;
}

static void projection_recovery(const char *path, int durable, int phase,
                                lc_error *error) {
  static const char body[] = "{\"n\":1}";
  const size_t body_bytes = sizeof(body) - 1;
  lc_pouch_maintenance_options background = {.ns = work_namespace,
                                             .background = 1};
  int start[2];
  char ready;
  REQUIRE(!pipe(start));
  /* Fork before opening either client. The child opens an independent root
   * after the parent has populated its resident maintenance projection. */
  pid_t child = fork();
  REQUIRE(child >= 0);
  if (!child) {
    REQUIRE(!close(start[1]));
    REQUIRE(read(start[0], &ready, 1) == 1);
    REQUIRE(!close(start[0]));
    lc_client *peer = open_client(path, 1, 0, 0, 1, durable, NULL, error);
    lc_collection *events = collection(peer, work_namespace, 0, error);
    REQUIRE(append(events, 2, body, body_bytes, error) == 2);
    /* Promise the same append prefix at both compaction interruption points. */
    ok(ps_flush(ps_root_space(ps_pouch_state_root(runtime(peer))), error),
       error);
    lc_collection_compact_test_hook = stop_compactor;
    lc_collection_compact_test_context = &phase;
    ok(lc_collection_compact(events, 1, 0, NULL, error), error);
    _exit(74);
  }
  REQUIRE(!close(start[0]));
  lc_client *worker = open_client(path, 1, 1, 0, 1, durable, NULL, error);
  lc_collection *events = collection(worker, work_namespace, 1, error);
  lc_collection_metadata_req policy = {.has_max_entries = 1, .max_entries = 1};
  lc_collection_info info;
  REQUIRE(append(events, 1, body, body_bytes, error) == 1);
  ok(lc_collection_metadata(events, &policy, &info, error), error);
  ok(lc_collection_compact(events, 1, 0, NULL, error), error);
  for (int pass = 0; pass < 2; ++pass)
    ok(lc_pouch_maintenance_run(runtime(worker), &background, NULL, error),
       error);
  REQUIRE(write(start[1], "r", 1) == 1);
  REQUIRE(!close(start[1]));
  int exit_status;
  REQUIRE(waitpid(child, &exit_status, 0) == child && WIFEXITED(exit_status) &&
          WEXITSTATUS(exit_status) == 73);

  lc_pouch_maintenance_result result = {0};
  ok(lc_pouch_maintenance_run(runtime(worker), &background, &result, error),
     error);
  REQUIRE(result.retention_deleted_state_count == 1);
  unsigned long reclaimed = result.cleanup_deleted_count;
  lc_pouch_maintenance_result_cleanup(NULL, &result);
  expect_collection(events, 1, 2, error);
  lc_collection_append_res old =
      append_with_receipt(events, 1, body, body_bytes, error);
  lc_collection_append_res latest =
      append_with_receipt(events, 2, body, body_bytes, error);
  REQUIRE(old.duplicate && old.deleted && old.position == 1);
  REQUIRE(latest.duplicate && !latest.deleted && latest.position == 2);
  ps_space *space = ps_root_space(ps_pouch_state_root(runtime(worker)));
  uint64_t deadline = ns_now(CLOCK_MONOTONIC) + UINT64_C(8000000000);
  ps_stats status;
  do {
    ok(lc_pouch_maintenance_run(runtime(worker), &background, &result, error),
       error);
    reclaimed += result.cleanup_deleted_count;
    ok(ps_status(space, &status, error), error);
    int settled = !result.cleanup_pending_count;
    lc_pouch_maintenance_result_cleanup(NULL, &result);
    if (settled && reclaimed && !status.retained_payload_bytes)
      break;
    REQUIRE(ns_now(CLOCK_MONOTONIC) < deadline);
    pause_ms(100);
  } while (1);
  printf("Projection recovery durable=%d phase=%d reclaimed=%lu\n", durable,
         phase, reclaimed);
  lc_collection_close(events);
  lc_client_close(worker);
}

static int stop_provisional_edit(void *context, lc_collection *events,
                                 int phase, lc_error *error) {
  (void)context;
  (void)events;
  (void)error;
  if (phase == LC_COLLECTION_EDIT_BODY)
    _exit(73);
  return LC_OK;
}

static void append_admission(const char *path, int durable, lc_error *error) {
  static const char body[] = "{\"n\":1}";
  int start[2], exit_status;
  char ready;
  REQUIRE(!pipe(start));
  pid_t child = fork();
  REQUIRE(child >= 0);
  if (!child) {
    REQUIRE(!close(start[1]));
    REQUIRE(read(start[0], &ready, 1) == 1);
    REQUIRE(!close(start[0]));
    lc_client *editor = open_client(path, 1, 0, 0, 1, durable, NULL, error);
    lc_collection *events = collection(editor, work_namespace, 0, error);
    lc_collection_head_res head = {0};
    ok(lc_collection_head(events, &head, error), error);
    lc_collection_edit_range cut = {0, 1};
    lc_collection_append_req replacement;
    lc_collection_append_req_init(&replacement);
    replacement.append_id = "interrupted-body";
    lc_collection_edit_req edit = {.operation_id = "interrupted-edit",
                                   .expected_head = head.etag,
                                   .ranges = &cut,
                                   .range_count = 1,
                                   .replacement = &replacement};
    lc_source *source = NULL;
    lc_collection_edit_res result;
    ok(lc_source_from_memory(body, sizeof(body) - 1, &source, error), error);
    lc_collection_edit_test_hook = stop_provisional_edit;
    ok(lc_collection_edit(events, &edit, source, &result, error), error);
    _exit(74);
  }
  REQUIRE(!close(start[0]));
  lc_client *owner = open_client(path, 1, 1, 0, 1, durable, NULL, error);
  lc_collection *events = collection(owner, work_namespace, 1, error);
  REQUIRE(append(events, 1, body, sizeof(body) - 1, error) == 1);
  lc_collection_close(events);
  lc_client *peer = open_client(path, 1, 0, 0, 1, durable, NULL, error);
  ps_space *space = ps_root_space(ps_pouch_state_root(runtime(owner)));
  ps_space *peer_space = ps_root_space(ps_pouch_state_root(runtime(peer)));
  ps_stats before, after;
  ok(ps_refresh(peer_space, error), error);
  ok(ps_metadata_repack(peer_space, error), error);
  ok(ps_status(space, &before, error), error);
  events = collection(owner, work_namespace, 0, error);
  expect_collection(events, 1, 1, error);
  ok(ps_status(space, &after, error), error);
  REQUIRE(after.syncs == before.syncs);
  lc_collection_close(events);

  REQUIRE(write(start[1], "r", 1) == 1);
  REQUIRE(!close(start[1]));
  REQUIRE(waitpid(child, &exit_status, 0) == child && WIFEXITED(exit_status) &&
          WEXITSTATUS(exit_status) == 73);
  /* Even a later peer checkpoint must preserve revocation by the edit. */
  ok(ps_refresh(peer_space, error), error);
  ok(ps_metadata_repack(peer_space, error), error);
  ok(ps_status(space, &before, error), error);
  events = collection(owner, work_namespace, 0, error);
  ok(ps_status(space, &after, error), error);
  REQUIRE(after.syncs > before.syncs);
  expect_collection(events, 1, 1, error);
  lc_collection_edit_status_res receipt = {0};
  ok(lc_collection_edit_status(events, "interrupted-edit", &receipt, error),
     error);
  REQUIRE(!receipt.found);
  REQUIRE(append(events, 2, body, sizeof(body) - 1, error) == 2);
  ok(ps_flush(space, error), error);
  lc_collection_close(events);
  lc_client_close(peer);
  lc_client_close(owner);

  owner = open_client(path, 1, 0, 0, 1, durable, NULL, error);
  space = ps_root_space(ps_pouch_state_root(runtime(owner)));
  ok(ps_status(space, &before, error), error);
  events = collection(owner, work_namespace, 0, error);
  ok(ps_status(space, &after, error), error);
  REQUIRE(after.syncs > before.syncs);
  expect_collection(events, 2, 2, error);
  lc_collection_close(events);
  lc_client_close(owner);
}

#ifdef __linux__
static uint64_t file_blocks;

static int count_file_blocks(const char *path, const struct stat *status,
                             int kind, struct FTW *walk) {
  (void)path;
  (void)walk;
  if (kind == FTW_F)
    file_blocks += (uint64_t)status->st_blocks;
  return 0;
}

static uint64_t allocated_bytes(lc_client *client, const char *path,
                                int single_file, lc_error *error) {
  if (single_file) {
    ps_space *space = ps_root_space(ps_pouch_state_root(runtime(client)));
    ps_stats status;
    ok(ps_status(space, &status, error), error);
    return status.allocated_bytes;
  }
  file_blocks = 0;
  REQUIRE(nftw(path, count_file_blocks, 16, FTW_PHYS) == 0);
  return file_blocks * 512;
}

static int compare_latency(const void *a, const void *b) {
  uint64_t left = *(const uint64_t *)a, right = *(const uint64_t *)b;
  return (left > right) - (left < right);
}

static void soak(const char *path, int single_file, int durable, int mixed,
                 lc_error *error) {
  enum { windows = 30, per_window = 16, kept = 32, payload_size = 8192 };
  static const char *const namespaces[] = {work_namespace, "independent"};
  static const char *const names[] = {"events", "more-events"};
  lc_collection *events[4];
  const size_t collections = mixed ? 4 : 1;
  const size_t samples = windows * per_window;
  char *body = malloc(payload_size);
  uint64_t *latencies = malloc(samples * sizeof(*latencies));
  REQUIRE(body && latencies);
  memcpy(body, "{\"v\":\"", 6);
  memset(body + 6, 'x', payload_size - 8);
  memcpy(body + payload_size - 2, "\"}", 2);

  observe_all_namespaces = 1;
  lc_pouch_test_compaction_observe = observe;
  lc_client *client =
      open_client(path, single_file, 1, 1, 1, durable, NULL, error);
  for (size_t i = 0; i < collections; ++i)
    events[i] =
        named_collection(client, namespaces[i / 2], names[i % 2], 1, error);
  clockid_t compactor;
  REQUIRE(
      !pthread_getcpuclockid(runtime(client)->compaction_thread, &compactor));
  printf("backend=%s durable=%d interval_s=1 collections=%zu "
         "live_per_collection=%d "
         "payload_bytes=%d\n",
         single_file ? "single-file" : "multifile", durable, collections, kept,
         payload_size);
  uint64_t cpu_start = ns_now(compactor);
  uint64_t write_start = ns_now(CLOCK_MONOTONIC);
  for (size_t window = 0; window < windows; ++window) {
    uint64_t cpu_before = ns_now(compactor);
    uint64_t wall_before = ns_now(CLOCK_MONOTONIC);
    observations before = sample();
    for (size_t i = 0; i < per_window; ++i) {
      size_t seq = window * per_window + i;
      lc_collection *target = events[seq % collections];
      size_t next_position = seq / collections + 1;
      uint64_t begin = ns_now(CLOCK_MONOTONIC);
      uint64_t position =
          append(target, next_position, body, payload_size, error);
      REQUIRE(position == next_position);
      if (position > kept) {
        lc_collection_delete_res deleted;
        ok(lc_collection_delete_entry(target, position - kept, &deleted, error),
           error);
      }
      latencies[seq] = ns_now(CLOCK_MONOTONIC) - begin;
      pause_ms(50);
    }
    observations after = sample();
    REQUIRE(!after.errors);
    printf("window=%zu phase=writer wall_ms=%.3f compactor_cpu_ms=%.3f "
           "passes=%u reclaim_passes=%u\n",
           window + 1, (ns_now(CLOCK_MONOTONIC) - wall_before) / 1e6,
           (ns_now(compactor) - cpu_before) / 1e6,
           after.attempts - before.attempts,
           after.reclaimed - before.reclaimed);
  }
  uint64_t write_wall = ns_now(CLOCK_MONOTONIC) - write_start;
  uint64_t write_cpu = ns_now(compactor) - cpu_start;
  uint64_t bytes_before = allocated_bytes(client, path, single_file, error);
  uint64_t drain_start = ns_now(compactor);
  for (unsigned int window = 0; window < 6; ++window) {
    uint64_t cpu_before = ns_now(compactor);
    observations before = sample();
    pause_ms(1000);
    observations after = sample();
    REQUIRE(!after.errors);
    printf("window=%u phase=drain compactor_cpu_ms=%.3f passes=%u "
           "reclaim_passes=%u\n",
           window + 1, (ns_now(compactor) - cpu_before) / 1e6,
           after.attempts - before.attempts,
           after.reclaimed - before.reclaimed);
  }
  uint64_t drain_cpu = ns_now(compactor) - drain_start;
  uint64_t bytes_after = allocated_bytes(client, path, single_file, error);
  struct rusage usage;
  REQUIRE(!getrusage(RUSAGE_SELF, &usage));
  REQUIRE(sample().reclaimed > 0);
  qsort(latencies, samples, sizeof(*latencies), compare_latency);
  printf("writer_wall_ms=%.3f writer_phase_compactor_cpu_ms=%.3f "
         "append_delete_p95_ms=%.3f append_delete_p99_ms=%.3f "
         "drain_compactor_cpu_ms=%.3f occupied_before=%llu occupied_after=%llu "
         "peak_rss_kib=%ld\n",
         write_wall / 1e6, write_cpu / 1e6,
         latencies[(95 * samples + 99) / 100 - 1] / 1e6,
         latencies[(99 * samples + 99) / 100 - 1] / 1e6, drain_cpu / 1e6,
         (unsigned long long)bytes_before, (unsigned long long)bytes_after,
         usage.ru_maxrss);
  if (bytes_after < bytes_before)
    printf("drain_cpu_ms_per_net_MiB_released=%.3f\n",
           (drain_cpu / 1e6) / ((bytes_before - bytes_after) / (double)PS_MIB));

  for (size_t i = 0; i < collections; ++i) {
    expect_collection(events[i], kept, samples / collections, error);
    lc_collection_close(events[i]);
  }
  lc_client_close(client);
  lc_pouch_test_compaction_observe = NULL;
  client = open_client(path, single_file, 0, 0, 1, durable, NULL, error);
  for (size_t i = 0; i < collections; ++i) {
    events[i] =
        named_collection(client, namespaces[i / 2], names[i % 2], 0, error);
    expect_collection(events[i], kept, samples / collections, error);
    lc_collection_close(events[i]);
  }
  lc_client_close(client);
  free(latencies);
  free(body);
}
#endif

int main(int argc, char **argv) {
  char prefix[1024], pattern[1050], scratch[1050], path[1100];
  lc_error error = {0};
  REQUIRE(argc == 3 || argc == 4);
  int pressure = !strcmp(argv[2], "single-file-pressure");
  int projection = !strcmp(argv[2], "single-file-projection");
  int recovery = !strcmp(argv[2], "single-file-projection-recovery");
  int admission = !strcmp(argv[2], "single-file-append-admission");
  int reclaim = !strcmp(argv[2], "single-file-state-reclaim");
  int single_file = pressure || projection || recovery || admission ||
                    reclaim || !strcmp(argv[2], "single-file");
  REQUIRE(single_file || !strcmp(argv[2], "multifile"));
  REQUIRE(snprintf(prefix, sizeof(prefix), "%s/compaction-", argv[1]) <
          (int)sizeof(prefix));
  REQUIRE(snprintf(pattern, sizeof(pattern), "%sXXXXXX", prefix) <
          (int)sizeof(pattern));
  REQUIRE(lc_test_tmp_mkdtemp(pattern, scratch, sizeof(scratch), prefix));
  REQUIRE(snprintf(path, sizeof(path), "%s/store", scratch) <
          (int)sizeof(path));
  if (argc == 3) {
    if (recovery) {
      static const int phases[] = {LC_COLLECTION_COMPACT_COPIED,
                                   LC_COLLECTION_COMPACT_HEAD_PUBLISHED};
      char case_path[1150];
      for (int durable = 0; durable <= 1; ++durable) {
        for (size_t i = 0; i < sizeof(phases) / sizeof(phases[0]); ++i) {
          REQUIRE(snprintf(case_path, sizeof(case_path), "%s-%d-%zu", path,
                           durable, i) < (int)sizeof(case_path));
          projection_recovery(case_path, durable, phases[i], &error);
        }
      }
    } else if (admission) {
      char case_path[1150];
      for (int durable = 0; durable <= 1; ++durable) {
        REQUIRE(snprintf(case_path, sizeof(case_path), "%s-%d", path, durable) <
                (int)sizeof(case_path));
        append_admission(case_path, durable, &error);
      }
    } else if (reclaim) {
      char pinned_path[1150], sources_path[1150], below_path[1150];
      char resume_path[1150], alias_path[1150], revisit_path[1150];
      char budget_path[1150], pending_path[1150], cold_path[1150];
      char cold_many_path[1150], rotate_path[1150], planning_path[1150];
      char eligible_path[1150], independent_path[1150];
      REQUIRE(snprintf(pinned_path, sizeof(pinned_path), "%s-pinned", path) <
              (int)sizeof(pinned_path));
      REQUIRE(snprintf(sources_path, sizeof(sources_path), "%s-sources", path) <
              (int)sizeof(sources_path));
      REQUIRE(snprintf(below_path, sizeof(below_path), "%s-below", path) <
              (int)sizeof(below_path));
      REQUIRE(snprintf(resume_path, sizeof(resume_path), "%s-resume", path) <
              (int)sizeof(resume_path));
      REQUIRE(snprintf(alias_path, sizeof(alias_path), "%s-alias", path) <
              (int)sizeof(alias_path));
      REQUIRE(snprintf(revisit_path, sizeof(revisit_path), "%s-revisit", path) <
              (int)sizeof(revisit_path));
      REQUIRE(snprintf(budget_path, sizeof(budget_path), "%s-budget", path) <
              (int)sizeof(budget_path));
      REQUIRE(snprintf(pending_path, sizeof(pending_path), "%s-pending", path) <
              (int)sizeof(pending_path));
      REQUIRE(snprintf(rotate_path, sizeof(rotate_path), "%s-rotate", path) <
              (int)sizeof(rotate_path));
      REQUIRE(snprintf(planning_path, sizeof(planning_path), "%s-planning",
                       path) < (int)sizeof(planning_path));
      REQUIRE(snprintf(cold_path, sizeof(cold_path), "%s-cold", path) <
              (int)sizeof(cold_path));
      REQUIRE(snprintf(cold_many_path, sizeof(cold_many_path), "%s-cold-many",
                       path) < (int)sizeof(cold_many_path));
      REQUIRE(snprintf(eligible_path, sizeof(eligible_path), "%s-cold-eligible",
                       path) < (int)sizeof(eligible_path));
      REQUIRE(snprintf(independent_path, sizeof(independent_path),
                       "%s-cold-independent",
                       path) < (int)sizeof(independent_path));
      state_reclaim(path, 0, &error);
      state_reclaim(pinned_path, 1, &error);
      terminal_sources(sources_path, &error);
      terminal_below_threshold(below_path, &error);
      terminal_resume(resume_path, &error);
      terminal_shared_body(alias_path, &error);
      terminal_revisit(revisit_path, &error);
      terminal_budget(budget_path, 0, &error);
      terminal_budget(pending_path, 1, &error);
      terminal_rotate(rotate_path, &error);
      terminal_rotate_planning(planning_path, &error);
      terminal_cold_ranges(independent_path, 1, 300, TERMINAL_COLD_INDEPENDENT,
                           &error);
      terminal_cold_ranges(eligible_path, 1, 300, TERMINAL_COLD_ELIGIBLE,
                           &error);
      terminal_cold_ranges(cold_path, 1, 300, TERMINAL_COLD_LIVE, &error);
      terminal_cold_ranges(cold_many_path, 5, 60, TERMINAL_COLD_LIVE, &error);
    } else if (projection)
      projection_reuse(path, &error);
    else
      regression(path, single_file, pressure, &error);
    printf("%s background compaction checks passed\n", argv[2]);
  } else {
#ifdef __linux__
    int mixed = !strcmp(argv[3], "soak-mixed") ||
                !strcmp(argv[3], "soak-mixed-durable");
    int durable = !strcmp(argv[3], "soak-durable") ||
                  !strcmp(argv[3], "soak-mixed-durable");
    REQUIRE(!pressure && !projection && !recovery && !admission && !reclaim &&
            (mixed || durable || !strcmp(argv[3], "soak")));
    soak(path, single_file, durable, mixed, &error);
#else
    REQUIRE(0 && "the soak requires a Linux worker CPU clock");
#endif
  }
  lc_error_cleanup(&error);
  lc_test_tmp_cleanup_path(scratch, prefix);
  return 0;
}
