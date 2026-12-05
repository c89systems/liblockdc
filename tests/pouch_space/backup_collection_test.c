#define _GNU_SOURCE
#include "../support/lc_test_pouch_locks.h"
#include "collections.h"
#include "lc_api_internal.h"
#include "lc_pouch_crypto.h"
#include "namespace.h"
#include "pouch_internal.h"
#include "space_internal.h"
#include <dirent.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#define REQUIRE(condition)                                                     \
  do {                                                                         \
    if (!(condition)) {                                                        \
      fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #condition);          \
      exit(1);                                                                 \
    }                                                                          \
  } while (0)

static void check(int rc, lc_error *e) {
  if (rc != LC_OK)
    fprintf(stderr, "collection archive error %d: %s (%s)\n", rc, e->message,
            e->server_code ? e->server_code : "");
  REQUIRE(rc == LC_OK);
}

typedef enum restore_fault_kind {
  CANDIDATE_DISK_FULL,
  CANDIDATE_SYNC_FAILURE,
  LATE_APPLICATION_GUARD,
  CUTOVER_RENAME_FAILURE,
  PUBLICATION_SYNC_FAILURE
} restore_fault_kind;

typedef struct restore_fault {
  restore_fault_kind kind;
  const char *path;
  struct stat original;
  struct stat parent;
  lc_client *guard_peer;
  lc_pouch_guard *guard;
  int candidate_initialized;
  int hits;
} restore_fault;

static __thread restore_fault *armed_fault;

static const lc_pouch_guard_options session_use = {"app", "events",
                                                   LC_POUCH_GUARD_USE, 0};

static int same_file(const struct stat *a, const struct stat *b) {
  return a->st_dev == b->st_dev && a->st_ino == b->st_ino;
}

static int candidate_reserve(void *arg, int fd, off_t offset, off_t bytes) {
  restore_fault *fault = arg;
  (void)fd;
  (void)offset;
  (void)bytes;
  ++fault->hits;
  errno = ENOSPC;
  return -1;
}

static int candidate_sync(void *arg, int fd) {
  restore_fault *fault = arg;
  if (fault->candidate_initialized && !fault->hits) {
    ++fault->hits;
    errno = EIO;
    return -1;
  }
  return ps_native_io.sync(ps_native_io.context, fd);
}

int __real_ps_pouch_state_open(const char *, int, const lc_allocator *,
                               const ps_pouch_state_options *, lc_pouch **,
                               lc_error *);

int __wrap_ps_pouch_state_open(const char *path, int create,
                               const lc_allocator *a,
                               const ps_pouch_state_options *options,
                               lc_pouch **out, lc_error *e) {
  restore_fault *fault = armed_fault;
  ps_pouch_state_options configured;
  ps_io io;
  int rc;
  if (!fault || !create || !options || !options->defer_workers)
    return __real_ps_pouch_state_open(path, create, a, options, out, e);
  if (fault->kind == LATE_APPLICATION_GUARD && !fault->hits) {
    check(fault->guard_peer->pouch_guard_open(fault->guard_peer, &session_use,
                                              &fault->guard, e),
          e);
    ++fault->hits;
  }
  if (fault->kind != CANDIDATE_DISK_FULL &&
      fault->kind != CANDIDATE_SYNC_FAILURE)
    return __real_ps_pouch_state_open(path, create, a, options, out, e);
  configured = *options;
  io = ps_native_io;
  io.context = fault;
  if (fault->kind == CANDIDATE_DISK_FULL)
    io.reserve = candidate_reserve;
  else
    io.sync = candidate_sync;
  configured.io = &io;
  rc = __real_ps_pouch_state_open(path, create, a, &configured, out, e);
  fault->candidate_initialized = rc == LC_OK;
  return rc;
}

static int sealed_backup;

int __real_ps_collection_import_workspace(lc_pouch *, ps_namespace *,
                                          const char *, const char *,
                                          const lc_collection_disk_head *,
                                          ps_collection_import_parts_fn, void *,
                                          lc_error *);
int __wrap_ps_collection_import_workspace(lc_pouch *pouch, ps_namespace *ns,
                                          const char *name, const char *id,
                                          const lc_collection_disk_head *head,
                                          ps_collection_import_parts_fn parts,
                                          void *context, lc_error *e) {
  if (sealed_backup && parts)
    return lc_error_set(
        e, LC_ERR_INVALID, 0,
        "Sealed backup attempted to copy pinned input segments into scratch",
        NULL, NULL, "test");
  return __real_ps_collection_import_workspace(pouch, ns, name, id, head, parts,
                                               context, e);
}

int __real_fsync(int fd);

int __wrap_fsync(int fd) {
  restore_fault *fault = armed_fault;
  struct stat synced, current;
  /* Fail the directory barrier after rename, leaving the new inode visible. */
  if (fault && fault->kind == PUBLICATION_SYNC_FAILURE && !fault->hits &&
      fstat(fd, &synced) == 0 && same_file(&synced, &fault->parent) &&
      lstat(fault->path, &current) == 0 &&
      !same_file(&current, &fault->original)) {
    ++fault->hits;
    errno = EIO;
    return -1;
  }
  return __real_fsync(fd);
}

int __real_rename(const char *from, const char *to);

int __wrap_rename(const char *from, const char *to) {
  restore_fault *fault = armed_fault;
  if (fault && fault->kind == CUTOVER_RENAME_FAILURE && !fault->hits &&
      !strcmp(to, fault->path)) {
    lc_error e = {0};
    /* The candidate is ready and restore has locked out new guards. */
    REQUIRE(fault->guard_peer->pouch_guard_open(fault->guard_peer, &session_use,
                                                &fault->guard,
                                                &e) == LC_ERR_PENDING &&
            !fault->guard);
    REQUIRE(e.server_code && !strcmp(e.server_code, "pouch_guard_busy"));
    lc_error_cleanup(&e);
    ++fault->hits;
    errno = EIO;
    return -1;
  }
  return __real_rename(from, to);
}

static void join(char *out, size_t capacity, const char *dir,
                 const char *leaf) {
  int n = snprintf(out, capacity, "%s/%s", dir, leaf);
  REQUIRE(n > 0 && (size_t)n < capacity);
}

static lc_client *open_client(const char *path, const char *key,
                              int single_writer, lc_error *e) {
  char endpoint[4200];
  const char *endpoints[1] = {endpoint};
  lc_client_config config;
  lc_pouch_settings settings;
  lc_client *client = NULL;
  int n = snprintf(endpoint, sizeof(endpoint), "pouch://%s", path);
  REQUIRE(n > 0 && (size_t)n < sizeof(endpoint));
  lc_client_config_init(&config);
  lc_pouch_settings_init(&settings);
  settings.set_mask = LC_POUCH_SETTING_SINGLE_WRITER;
  settings.single_writer = single_writer;
  config.endpoints = endpoints;
  config.endpoint_count = 1;
  config.pouch_crypto_key = key;
  config.pouch_compression = "zlib";
  config.pouch_settings = &settings;
  check(lc_client_open(&config, &client, e), e);
  return client;
}

static lc_collection *get(lc_client *client, const char *name, int create,
                          lc_error *e) {
  lc_collection_config config;
  lc_collection *collection = NULL;
  lc_collection_config_init(&config);
  config.ns = "app";
  config.name = name;
  if (create)
    check(lc_client_create_collection(client, &config, &collection, e), e);
  else
    check(lc_client_open_collection(client, &config, &collection, e), e);
  return collection;
}

typedef struct json {
  size_t size, at;
  char fill;
} json;

static size_t json_read(void *arg, void *buffer, size_t capacity, lc_error *e) {
  json *body = arg;
  char *bytes = buffer;
  size_t i, count = body->size - body->at;
  (void)e;
  if (count > capacity)
    count = capacity;
  for (i = 0; i < count; ++i, ++body->at) {
    if (body->at < 6)
      bytes[i] = "{\"x\":\""[body->at];
    else if (body->at >= body->size - 2)
      bytes[i] = "\"}"[body->at - (body->size - 2)];
    else
      bytes[i] = body->fill;
  }
  return count;
}

static lc_collection_append_res append_using(lc_collection *col, const char *id,
                                             size_t size, char value,
                                             int staged, lc_error *e) {
  json contents = {size, 0, value};
  lc_source *source = NULL;
  lc_collection_append_req request;
  lc_collection_append_res receipt;
  lc_collection_append_req_init(&request);
  request.append_id = id;
  check(lc_source_from_callbacks(json_read, NULL, NULL, &contents, &source, e),
        e);
  check(staged ? col->append_staged(col, &request, source, &receipt, e)
               : col->append(col, &request, source, &receipt, e),
        e);
  lc_source_close(source);
  return receipt;
}
static lc_collection_append_res append(lc_collection *col, const char *id,
                                       size_t size, char value, lc_error *e) {
  return append_using(col, id, size, value, 0, e);
}

static void verify_document(lc_collection *collection, uint64_t after,
                            size_t size, char value, lc_error *e) {
  lc_collection_read_opts options;
  lc_collection_read_res result = {0};
  lc_sink *sink = NULL;
  const void *data;
  const unsigned char *bytes;
  size_t i, length;
  lc_collection_read_opts_init(&options);
  options.has_after = 1;
  options.after = after;
  options.has_first_n = 1;
  options.first_n = 1;
  check(lc_sink_to_memory(&sink, e), e);
  check(lc_collection_read(collection, &options, sink, &result, e), e);
  check(lc_sink_memory_bytes(sink, &data, &length, e), e);
  bytes = data;
  REQUIRE(result.complete && result.completed_records == 1 &&
          length == size + 1);
  for (i = 6; i < size - 2; ++i)
    REQUIRE(bytes[i] == (unsigned char)value);
  REQUIRE(bytes[size] == '\n');
  lc_collection_read_res_cleanup(&result);
  lc_sink_close(sink);
}

static void state_write(lc_client *client, const char *key, const char *value,
                        lc_error *e) {
  lc_client_handle *handle = NULL;
  lc_source *source = NULL;
  lc_pouch_state_write_result result = {0};
  check(lc_client_pin_current((lc_client_handle *)client, &handle, e), e);
  check(lc_source_from_memory(value, strlen(value), &source, e), e);
  check(lc_pouch_state_write(handle->pouch, "history", key, source, NULL,
                             &result, e),
        e);
  lc_pouch_state_write_result_cleanup(&handle->allocator, &result);
  lc_source_close(source);
  lc_client_handle_release(handle);
}

static int consumer(lc_client *client, const char *id, lc_index_seq ack,
                    lc_history_consumer **out, lc_error *e) {
  lc_history_consumer_config config;
  lc_history_consumer_config_init(&config);
  config.ns = "history";
  config.consumer_id = id;
  config.initial_acknowledged_index_seq = ack;
  return lc_client_new_history_consumer(client, &config, out, e);
}

typedef struct rescan_fixture {
  lc_client *client;
  unsigned int calls, seen;
  lc_index_seq baseline;
} rescan_fixture;

static int visit_rescan(void *arg, const lc_history_snapshot_entry *value,
                        lc_error *e) {
  rescan_fixture *fixture = arg;
  char bytes[20];
  size_t got = lc_source_read(value->body, bytes, sizeof(bytes), e);
  if (!strcmp(value->key, "source")) {
    REQUIRE(got == 2 && !memcmp(bytes, "v2", got));
    fixture->seen |= 1;
  } else {
    REQUIRE(!strcmp(value->key, "local"));
    REQUIRE(got == 10 && !memcmp(bytes, "local-only", got));
    fixture->seen |= 2;
  }
  REQUIRE(lc_source_read(value->body, bytes, sizeof(bytes), e) == 0);
  return e->code;
}

static int rescan(void *arg, const char *ns, lc_index_seq index,
                  lc_history_snapshot *snapshot, lc_error *e) {
  rescan_fixture *fixture = arg;
  REQUIRE(!strcmp(ns, "history"));
  fixture->seen = 0;
  fixture->baseline = index;
  if (++fixture->calls == 1)
    return LC_ERR_PENDING;
  state_write(fixture->client, "during-rescan", "newer", e);
  return lc_history_snapshot_visit(snapshot, visit_rescan, fixture, e);
}

static ps_namespace *history_namespace(lc_client *client, lc_error *e) {
  ps_namespace *ns = NULL;
  lc_client_handle *handle = NULL;
  check(lc_client_pin_current((lc_client_handle *)client, &handle, e), e);
  check(ps_root_namespace_acquire(ps_pouch_state_root(handle->pouch), "history",
                                  0, &ns, e),
        e);
  lc_client_handle_release(handle);
  return ns;
}

static int count_versions(void *arg, uint64_t id,
                          const lc_pouch_state_entry *entry, lc_error *e) {
  unsigned int *versions = arg;
  (void)id;
  (void)e;
  if (entry->key && !strcmp(entry->key, "source") && entry->version < 3)
    *versions |= 1U << entry->version;
  return LC_OK;
}

static lc_lease *claim(lc_client *client, const char *owner, lc_error *e) {
  lc_acquire_req request;
  lc_lease *lease = NULL;
  lc_acquire_req_init(&request);
  request.ns = "claims";
  request.key = "held";
  request.owner = owner;
  request.ttl_seconds = 3600;
  check(lc_acquire(client, &request, &lease, e), e);
  return lease;
}

typedef struct restore_workers {
  lc_client *client;
  lc_outbox_dispatcher *dispatcher;
  lc_outbox_job *job;
  lc_error error;
  int pull_rc;
  pthread_mutex_t mutex;
  pthread_cond_t changed;
  int started;
  int delivered;
  int watch_ready;
  int watch_available;
} restore_workers;

static void *pull(void *arg) {
  restore_workers *workers = arg;
  workers->pull_rc = workers->dispatcher->next(workers->dispatcher, 10000L,
                                               &workers->job, &workers->error);
  return NULL;
}

static void consumer_started(void *arg, const lc_consumer_lifecycle_event *e) {
  restore_workers *workers = arg;
  (void)e;
  pthread_mutex_lock(&workers->mutex);
  workers->started = 1;
  pthread_cond_signal(&workers->changed);
  pthread_mutex_unlock(&workers->mutex);
}

static int receive(void *arg, lc_consumer_message *message, lc_error *e) {
  restore_workers *workers = arg;
  (void)e;
  REQUIRE(!strcmp(message->queue, "restored"));
  pthread_mutex_lock(&workers->mutex);
  workers->delivered++;
  pthread_cond_signal(&workers->changed);
  pthread_mutex_unlock(&workers->mutex);
  return LC_OK;
}

static int watch_event(void *arg, const lc_watch_event *event, lc_error *e) {
  restore_workers *workers = arg;
  (void)e;
  pthread_mutex_lock(&workers->mutex);
  workers->watch_ready = 1;
  workers->watch_available = event->available;
  pthread_cond_signal(&workers->changed);
  pthread_mutex_unlock(&workers->mutex);
  return !event->available;
}

static void *watch_queue(void *arg) {
  restore_workers *workers = arg;
  lc_watch_queue_req request;
  lc_watch_handler handler = {watch_event, arg};
  lc_error e = {0};
  lc_watch_queue_req_init(&request);
  request.ns = "workers";
  request.queue = "watched";
  (void)workers->client->watch_queue(workers->client, &request, &handler, &e);
  lc_error_cleanup(&e);
  return NULL;
}

static void await_worker(restore_workers *workers, const int *ready) {
  struct timespec deadline;
  REQUIRE(clock_gettime(CLOCK_REALTIME, &deadline) == 0);
  deadline.tv_sec += 10;
  pthread_mutex_lock(&workers->mutex);
  while (!*ready)
    REQUIRE(pthread_cond_timedwait(&workers->changed, &workers->mutex,
                                   &deadline) == 0);
  pthread_mutex_unlock(&workers->mutex);
}

static void seed_queue(lc_client *client, const char *queue, lc_error *e) {
  lc_enqueue_req enqueue;
  lc_enqueue_res queued = {0};
  lc_source *body;
  lc_enqueue_req_init(&enqueue);
  enqueue.ns = "workers";
  enqueue.queue = queue;
  check(lc_source_from_memory("message", 7, &body, e), e);
  check(lc_enqueue(client, &enqueue, body, &queued, e), e);
  lc_source_close(body);
  lc_enqueue_res_cleanup(&queued);
}

static void seed_workers(lc_client *client, lc_error *e) {
  lc_outbox_config config;
  lc_outbox *outbox;
  lc_outbox_entry entry;
  lc_outbox_receipt receipt = {0};
  lc_outbox_transaction *transaction;
  lc_outbox_commit_result result = {0};
  lc_source *body;
  lc_outbox_config_init(&config);
  config.ns = "workers";
  check(lc_client_new_outbox(client, &config, &outbox, e), e);
  lc_outbox_entry_init(&entry);
  entry.operation_id = "restore-operation";
  entry.effect_id = "restore-effect";
  entry.effect_key = "restore-key";
  entry.payload_digest = "sha256:restore-payload";
  entry.kind = "test";
  entry.destination = "restored";
  entry.content_type = "text/plain";
  check(lc_source_from_memory("payload", 7, &body, e), e);
  check(outbox->append(outbox, &entry, body, &transaction, &receipt, e), e);
  lc_source_close(body);
  check(transaction->commit(transaction, &result, e), e);
  transaction->close(transaction);
  lc_outbox_commit_result_cleanup(&result);
  lc_outbox_receipt_cleanup(&receipt);
  outbox->close(outbox);

  seed_queue(client, "restored", e);
  seed_queue(client, "watched", e);
}

static void restore_with_workers(lc_client *target, lc_client *peer,
                                 lc_client *service_client, const char *archive,
                                 lc_pouch_restore_options *options,
                                 lc_error *e) {
  restore_workers workers = {0};
  lc_outbox_config outbox_config;
  lc_outbox *outbox, *attached;
  lc_outbox_dispatcher *same;
  lc_consumer_config consumer_config;
  lc_consumer_service_config service_config;
  lc_consumer_service *service;
  pthread_t thread, watcher;
  unsigned int attempt;
  lc_lease *old = claim(peer, "old-owner", e);
  lc_message *old_message = NULL;
  lc_dequeue_req dequeue;
  lc_keepalive_req keepalive;
  seed_queue(peer, "old-claim", e);
  lc_dequeue_req_init(&dequeue);
  dequeue.ns = "workers";
  dequeue.queue = "old-claim";
  dequeue.owner = "old-owner";
  check(lc_dequeue(peer, &dequeue, &old_message, e), e);
  REQUIRE(old_message);
  REQUIRE(pthread_mutex_init(&workers.mutex, NULL) == 0);
  REQUIRE(pthread_cond_init(&workers.changed, NULL) == 0);
  workers.client = peer;
  REQUIRE(pthread_create(&watcher, NULL, watch_queue, &workers) == 0);
  await_worker(&workers, &workers.watch_ready);
  lc_outbox_config_init(&outbox_config);
  outbox_config.ns = "workers";
  check(peer->new_outbox(peer, &outbox_config, &outbox, e), e);
  check(outbox->get_or_start_dispatcher(outbox, &workers.dispatcher, e), e);
  REQUIRE(pthread_create(&thread, NULL, pull, &workers) == 0);
  for (attempt = 0; attempt < 3000; ++attempt) {
    lc_outbox_stats stats = {0};
    int waiting;
    check(workers.dispatcher->get_stats(workers.dispatcher, &stats, e), e);
    waiting = stats.waiting_consumers != 0;
    lc_outbox_stats_cleanup(&stats);
    if (waiting)
      break;
    usleep(1000);
  }
  REQUIRE(attempt < 3000);

  lc_consumer_config_init(&consumer_config);
  consumer_config.request.ns = "workers";
  consumer_config.request.queue = "restored";
  consumer_config.request.wait_seconds = 1;
  consumer_config.handle = receive;
  consumer_config.on_start = consumer_started;
  consumer_config.context = &workers;
  lc_consumer_service_config_init(&service_config);
  service_config.consumers = &consumer_config;
  service_config.consumer_count = 1;
  check(service_client->new_consumer_service(service_client, &service_config,
                                             &service, e),
        e);
  lc_client_close(service_client);
  check(lc_consumer_service_start(service, e), e);
  await_worker(&workers, &workers.started);
  check(lc_client_pouch_restore(target, archive, options, NULL, e), e);
  await_worker(&workers, &workers.watch_available);
  REQUIRE(pthread_join(watcher, NULL) == 0);

  lc_keepalive_req_init(&keepalive);
  keepalive.ttl_seconds = 60;
  REQUIRE(lc_lease_keepalive(old, &keepalive, e) != LC_OK);
  REQUIRE(e->server_code && !strcmp(e->server_code, "pouch_root_replaced"));
  lc_error_cleanup(e);
  lc_lease_close(old);
  REQUIRE(lc_message_ack(old_message, e) != LC_OK);
  REQUIRE(e->server_code && !strcmp(e->server_code, "pouch_root_replaced"));
  lc_error_cleanup(e);
  lc_message_close(old_message);

  REQUIRE(pthread_join(thread, NULL) == 0);
  check(workers.pull_rc, &workers.error);
  REQUIRE(workers.job && !strcmp(workers.job->effect_key, "restore-key"));
  workers.job->close(workers.job);
  lc_error_cleanup(&workers.error);
  await_worker(&workers, &workers.delivered);
  check(lc_consumer_service_stop(service), e);
  check(lc_consumer_service_wait(service, e), e);
  lc_consumer_service_close(service);
  REQUIRE(workers.delivered == 1);
  check(peer->new_outbox_with_dispatcher(peer, &outbox_config,
                                         workers.dispatcher, &attached, e),
        e);
  check(attached->get_or_start_dispatcher(attached, &same, e), e);
  REQUIRE(same == workers.dispatcher);
  same->close(same);
  attached->close(attached);
  outbox->close(outbox);
  check(workers.dispatcher->stop(workers.dispatcher, -1L, e), e);
  workers.dispatcher->close(workers.dispatcher);
  REQUIRE(pthread_cond_destroy(&workers.changed) == 0);
  REQUIRE(pthread_mutex_destroy(&workers.mutex) == 0);
}

static void follow_in_child(const char *root, const char *key, int wake,
                            int ready) {
  lc_error e = {0};
  lc_client *client;
  lc_collection *collection;
  char signal;
  REQUIRE(read(wake, &signal, 1) == 1);
  client = open_client(root, key, 0, &e);
  collection = get(client, "events", 0, &e);
  verify_document(collection, 0, 24, 'o', &e);
  lc_collection_close(collection);
  REQUIRE(write(ready, "r", 1) == 1);
  REQUIRE(read(wake, &signal, 1) == 1);
  collection = get(client, "events", 0, &e);
  verify_document(collection, 0, 40, 'a', &e);
  lc_collection_close(collection);
  lc_client_close(client);
  lc_error_cleanup(&e);
}

static void no_staged_files(const char *directory) {
  DIR *dir = opendir(directory);
  struct dirent *entry;
  REQUIRE(dir != NULL);
  for (;;) {
    errno = 0;
    entry = readdir(dir);
    if (!entry)
      break;
    REQUIRE(strncmp(entry->d_name, ".pouch-backup-", 14) != 0);
  }
  REQUIRE(errno == 0 && closedir(dir) == 0);
}

static void restore_through_faults(lc_client *client, const char *directory,
                                   const char *path, const char *key,
                                   const char *archive,
                                   const lc_pouch_restore_options *options,
                                   lc_error *e) {
  static const struct {
    restore_fault_kind kind;
    int error_number;
    const char *message;
  } cases[] = {
      {CANDIDATE_DISK_FULL, ENOSPC, "container preallocation failed"},
      {CANDIDATE_SYNC_FAILURE, EIO, "container sync failed"},
      {CUTOVER_RENAME_FAILURE, EIO, "cannot install restored Pouch root"},
      {PUBLICATION_SYNC_FAILURE, EIO,
       "cannot sync Pouch publication directory"}};
  restore_fault fault = {0};
  struct stat current;
  lc_collection_config config;
  lc_collection *collection = get(client, "events", 1, e);
  lc_client *exclusive;
  size_t i;

  (void)append(collection, "old-events", 24, 'o', e);
  lc_collection_close(collection);
  fault.path = path;
  REQUIRE(lstat(path, &fault.original) == 0 &&
          stat(directory, &fault.parent) == 0);
  fault.guard_peer = open_client(path, key, 0, e);
  fault.kind = LATE_APPLICATION_GUARD;
  armed_fault = &fault;
  REQUIRE(client->pouch_restore(client, archive, options, NULL, e) ==
          LC_ERR_PENDING);
  armed_fault = NULL;
  REQUIRE(fault.hits == 1 && fault.guard);
  REQUIRE(e->server_code &&
          !strcmp(e->server_code, "pouch_restore_guard_busy"));
  lc_error_cleanup(e);
  REQUIRE(lstat(path, &current) == 0 && same_file(&current, &fault.original));
  no_staged_files(directory);
  check(fault.guard->check(fault.guard, e), e);
  fault.guard->close(fault.guard);
  fault.guard = NULL;

  for (i = 0; i < sizeof(cases) / sizeof(*cases); ++i) {
    int rc;
    fault.kind = cases[i].kind;
    fault.hits = fault.candidate_initialized = 0;
    armed_fault = &fault;
    rc = client->pouch_restore(client, archive, options, NULL, e);
    armed_fault = NULL;
    REQUIRE(fault.hits == 1 && rc == LC_ERR_TRANSPORT);
    REQUIRE(e->detail && !strcmp(e->detail, strerror(cases[i].error_number)));
    REQUIRE(e->message && !strcmp(e->message, cases[i].message));
    lc_error_cleanup(e);
    no_staged_files(directory);
    REQUIRE(lstat(path, &current) == 0);
    if (fault.kind != PUBLICATION_SYNC_FAILURE) {
      REQUIRE(same_file(&current, &fault.original));
      collection = get(client, "events", 0, e);
      verify_document(collection, 0, 24, 'o', e);
      lc_collection_close(collection);
    }
    if (fault.kind == CUTOVER_RENAME_FAILURE) {
      check(fault.guard_peer->pouch_guard_open(fault.guard_peer, &session_use,
                                               &fault.guard, e),
            e);
      fault.guard->close(fault.guard);
      fault.guard = NULL;
    }
  }
  lc_client_close(fault.guard_peer);
  REQUIRE(!same_file(&current, &fault.original));

  /* Hold real exclusive admission on the published root while the original
   * shared client makes its first attempt to follow it. */
  exclusive = open_client(path, key, 1, e);
  collection = get(exclusive, "events", 0, e);
  verify_document(collection, 0, 40, 'a', e);
  lc_collection_close(collection);
  collection = NULL;
  lc_collection_config_init(&config);
  config.ns = "app";
  config.name = "events";
  REQUIRE(client->open_collection(client, &config, &collection, e) ==
              LC_ERR_INVALID &&
          !collection);
  REQUIRE(e->server_code && !strcmp(e->server_code, "pouch_root_busy"));
  lc_error_cleanup(e);
  lc_client_close(exclusive);
  collection = get(client, "events", 0, e);
  verify_document(collection, 0, 40, 'a', e);
  lc_collection_close(collection);
}

int main(int argc, char **argv) {
  const size_t staged_bytes = 9U * 1024U * 1024U;
  char directory[4096], from[4096], to[4096], fresh[4096], archive[4096];
  char faulted[4096];
  char *from_key = NULL, *to_key = NULL, *archive_key = NULL;
  lc_client *source, *target, *peer;
  lc_collection *col;
  lc_lease *held;
  lc_history_consumer *origin_reader = NULL, *target_reader = NULL;
  lc_history_consumer *auto_reader = NULL;
  lc_history_consumer *probe = NULL;
  lc_history_consumer_config auto_config;
  rescan_fixture scan = {0};
  lc_history_consumer_position position;
  ps_namespace_view *history = NULL;
  ps_namespace *ns;
  unsigned int versions = 0;
  lc_collection_append_res first, second, staged, retry;
  lc_pouch_backup_options backup_options = {0};
  lc_pouch_restore_options restore_options = {0};
  lc_error e;
  char signal;
  int wake[2], ready[2], status;
  pid_t child;
  REQUIRE(argc == 2);
  join(directory, sizeof(directory), argv[1], "backup-collection.XXXXXX");
  REQUIRE(mkdtemp(directory));
  join(from, sizeof(from), directory, "from");
  join(to, sizeof(to), directory, "to");
  join(fresh, sizeof(fresh), directory, "fresh");
  join(faulted, sizeof(faulted), directory, "faulted");
  join(archive, sizeof(archive), directory, "archive");
  lc_error_init(&e);
  check(lc_pouch_crypto_generate_key_string(&from_key, &e), &e);
  check(lc_pouch_crypto_generate_key_string(&to_key, &e), &e);
  check(lc_pouch_crypto_generate_key_string(&archive_key, &e), &e);
  REQUIRE(pipe(wake) == 0 && pipe(ready) == 0);
  child = fork();
  REQUIRE(child >= 0);
  if (child == 0) {
    close(wake[1]);
    close(ready[0]);
    follow_in_child(to, to_key, wake[0], ready[1]);
    _exit(0);
  }
  close(wake[0]);
  close(ready[1]);
  source = open_client(from, from_key, 0, &e);
  target = open_client(to, to_key, 0, &e);
  peer = open_client(to, to_key, 0, &e);
  col = get(source, "events", 1, &e);
  first = append(col, "first", 40, 'a', &e);
  second = append(col, "second", 455401, 'b', &e);
  staged = append_using(col, "staged", staged_bytes, 'c', 1, &e);
  lc_collection_close(col);
  col = get(target, "events", 1, &e);
  (void)append(col, "old-events", 24, 'o', &e);
  lc_collection_close(col);
  REQUIRE(write(wake[1], "r", 1) == 1 && read(ready[0], &signal, 1) == 1);
  close(ready[0]);
  col = get(target, "survivor", 1, &e);
  (void)append(col, "keep", 41, 'p', &e);
  lc_collection_close(col);
  check(consumer(source, "origin-reader", 0, &origin_reader, &e), &e);
  state_write(source, "source", "v1", &e);
  state_write(source, "source", "v2", &e);
  ns = history_namespace(source, &e);
  check(ps_namespace_checkpoint_flush(ns, &e), &e);
  ps_namespace_release(ns);
  check(consumer(target, "target-reader", 0, &target_reader, &e), &e);
  lc_history_consumer_config_init(&auto_config);
  auto_config.ns = "history";
  auto_config.consumer_id = "automatic-reader";
  scan.client = target;
  check(target->new_history_consumer_with_rescan(target, &auto_config, rescan,
                                                 &scan, &auto_reader, &e),
        &e);
  state_write(target, "local", "local-only", &e);
  held = claim(source, "source-owner", &e);
  seed_workers(source, &e);
  backup_options.archive_key = archive_key;
  sealed_backup = 1;
  check(source->pouch_backup(source, archive, &backup_options, &e), &e);
  sealed_backup = 0;
  lc_lease_close(held);
  restore_options.archive_key = archive_key;
  restore_with_workers(target, peer, open_client(to, to_key, 0, &e), archive,
                       &restore_options, &e);
  REQUIRE(write(wake[1], "r", 1) == 1);
  close(wake[1]);
  REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
          WEXITSTATUS(status) == 0);
  REQUIRE(lc_history_consumer_get_position(target_reader, &position, &e) !=
          LC_OK);
  lc_error_cleanup(&e);
  REQUIRE(lc_history_consumer_get_position(auto_reader, &position, &e) ==
          LC_ERR_PENDING);
  REQUIRE(scan.calls == 1);
  lc_error_cleanup(&e);
  REQUIRE(consumer(target, "automatic-reader", 0, &probe, &e) ==
          LC_ERR_INVALID);
  lc_error_cleanup(&e);
  check(lc_history_consumer_get_position(auto_reader, &position, &e), &e);
  REQUIRE(scan.calls == 2 && scan.seen == 3 &&
          position.acknowledged_index_seq == scan.baseline &&
          position.current_index_seq > scan.baseline);
  check(lc_history_consumer_get_position(auto_reader, &position, &e), &e);
  REQUIRE(scan.calls == 2);
  lc_history_consumer_close(auto_reader);
  lc_history_consumer_close(target_reader);
  target_reader = NULL;
  lc_history_consumer_close(origin_reader);
  origin_reader = NULL;
  lc_client_close(source);
  col = get(peer, "events", 0, &e);
  verify_document(col, second.position, staged_bytes, 'c', &e);
  lc_collection_close(col);
  lc_client_close(peer);
  held = claim(target, "restored-owner", &e);
  lc_lease_close(held);
  col = get(target, "events", 0, &e);
  retry = append(col, "first", 40, 'a', &e);
  REQUIRE(retry.duplicate && retry.position == first.position &&
          !strcmp(retry.etag, first.etag));
  retry = append(col, "second", 455401, 'b', &e);
  REQUIRE(retry.duplicate && retry.position == second.position &&
          !strcmp(retry.etag, second.etag));
  retry = append_using(col, "staged", staged_bytes, 'c', 1, &e);
  REQUIRE(retry.duplicate && retry.position == staged.position &&
          !strcmp(retry.etag, staged.etag));
  verify_document(col, first.position, 455401, 'b', &e);
  verify_document(col, second.position, staged_bytes, 'c', &e);
  lc_collection_close(col);
  col = get(target, "survivor", 0, &e);
  REQUIRE(append(col, "keep", 41, 'p', &e).duplicate);
  lc_collection_close(col);
  REQUIRE(consumer(target, "target-reader", 0, &target_reader, &e) ==
          LC_ERR_INVALID);
  REQUIRE(e.server_code &&
          !strcmp(e.server_code, "pouch_history_rescan_required"));
  lc_error_cleanup(&e);
  check(consumer(target, "target-reader", LC_HISTORY_CONSUMER_START_AT_CURRENT,
                 &target_reader, &e),
        &e);
  check(lc_history_consumer_get_position(target_reader, &position, &e), &e);
  REQUIRE(position.acknowledged_index_seq == position.current_index_seq);
  lc_history_consumer_close(target_reader);
  lc_client_close(target);

  target = open_client(fresh, to_key, 0, &e);
  auto_config.consumer_id = "origin-reader";
  scan.client = target;
  check(lc_client_new_history_consumer_with_rescan(target, &auto_config, rescan,
                                                   &scan, &auto_reader, &e),
        &e);
  restore_options.replace_existing = 1;
  check(target->pouch_restore(target, archive, &restore_options, NULL, &e), &e);
  check(lc_history_consumer_advance(auto_reader, 1, &position, &e), &e);
  REQUIRE(position.acknowledged_index_seq == 0 &&
          position.current_index_seq == 2 && scan.calls == 2);
  ns = history_namespace(target, &e);
  check(ps_namespace_history_view_open(ns, 0, &history, &e), &e);
  check(ps_namespace_view_visit(history, 1, count_versions, &versions, &e), &e);
  REQUIRE(versions == ((1U << 1) | (1U << 2)));
  ps_namespace_view_close(history);
  ps_namespace_release(ns);
  lc_history_consumer_close(auto_reader);
  lc_client_close(target);

  target = open_client(faulted, to_key, 0, &e);
  restore_through_faults(target, directory, faulted, to_key, archive,
                         &restore_options, &e);
  lc_client_close(target);

  lc_pouch_crypto_key_string_free(archive_key);
  lc_pouch_crypto_key_string_free(to_key);
  lc_pouch_crypto_key_string_free(from_key);
  lc_error_cleanup(&e);
  REQUIRE(lc_test_pouch_locks(directory, 1) == 5);
  REQUIRE(unlink(from) == 0 && unlink(to) == 0 && unlink(fresh) == 0 &&
          unlink(faulted) == 0 && unlink(archive) == 0 &&
          rmdir(directory) == 0);
  return 0;
}
