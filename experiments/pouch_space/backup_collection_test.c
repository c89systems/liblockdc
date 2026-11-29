#define _GNU_SOURCE
#include "lc_api_internal.h"
#include "lc_pouch_crypto.h"
#include "namespace.h"
#include "pouch_internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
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

static void join(char *out, size_t capacity, const char *dir,
                 const char *leaf) {
  int n = snprintf(out, capacity, "%s/%s", dir, leaf);
  REQUIRE(n > 0 && (size_t)n < capacity);
}

static lc_client *open_client(const char *path, const char *key, lc_error *e) {
  char endpoint[4200];
  const char *endpoints[1] = {endpoint};
  lc_client_config config;
  lc_client *client = NULL;
  int n = snprintf(endpoint, sizeof(endpoint), "pouch://%s", path);
  REQUIRE(n > 0 && (size_t)n < sizeof(endpoint));
  lc_client_config_init(&config);
  config.endpoints = endpoints;
  config.endpoint_count = 1;
  config.pouch_crypto_key = key;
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

static lc_collection_append_res append(lc_collection *col, const char *id,
                                       size_t size, char value, lc_error *e) {
  json contents = {size, 0, value};
  lc_source *source = NULL;
  lc_collection_append_req request;
  lc_collection_append_res receipt;
  lc_collection_append_req_init(&request);
  request.append_id = id;
  check(lc_source_from_callbacks(json_read, NULL, NULL, &contents, &source, e),
        e);
  check(lc_collection_append(col, &request, source, &receipt, e), e);
  lc_source_close(source);
  return receipt;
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
  lc_client_handle *handle = (lc_client_handle *)client;
  lc_source *source = NULL;
  lc_pouch_state_write_result result = {0};
  check(lc_source_from_memory(value, strlen(value), &source, e), e);
  check(lc_pouch_state_write(handle->pouch, "history", key, source, NULL,
                             &result, e),
        e);
  lc_pouch_state_write_result_cleanup(&handle->allocator, &result);
  lc_source_close(source);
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

static ps_namespace *history_namespace(lc_client *client, lc_error *e) {
  ps_namespace *ns = NULL;
  lc_pouch *pouch = ((lc_client_handle *)client)->pouch;
  check(ps_root_namespace_acquire(ps_pouch_state_root(pouch), "history", 0, &ns,
                                  e),
        e);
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

int main(int argc, char **argv) {
  char directory[4096], from[4096], to[4096], fresh[4096], archive[4096];
  char *from_key = NULL, *to_key = NULL, *archive_key = NULL;
  lc_client *source, *target;
  lc_collection *col;
  lc_lease *held;
  lc_history_consumer *origin_reader = NULL, *target_reader = NULL;
  lc_history_consumer_position position;
  ps_namespace_view *history = NULL;
  ps_namespace *ns;
  unsigned int versions = 0;
  lc_collection_append_res first, second, retry;
  lc_pouch_backup_options backup_options = {0};
  lc_pouch_restore_options restore_options = {0};
  lc_error e;
  REQUIRE(argc == 2);
  join(directory, sizeof(directory), argv[1], "backup-collection.XXXXXX");
  REQUIRE(mkdtemp(directory));
  join(from, sizeof(from), directory, "from");
  join(to, sizeof(to), directory, "to");
  join(fresh, sizeof(fresh), directory, "fresh");
  join(archive, sizeof(archive), directory, "archive");
  lc_error_init(&e);
  check(lc_pouch_crypto_generate_key_string(&from_key, &e), &e);
  check(lc_pouch_crypto_generate_key_string(&to_key, &e), &e);
  check(lc_pouch_crypto_generate_key_string(&archive_key, &e), &e);
  source = open_client(from, from_key, &e);
  target = open_client(to, to_key, &e);
  col = get(source, "events", 1, &e);
  first = append(col, "first", 40, 'a', &e);
  second = append(col, "second", 455401, 'b', &e);
  lc_collection_close(col);
  col = get(target, "events", 1, &e);
  (void)append(col, "old-events", 24, 'o', &e);
  lc_collection_close(col);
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
  state_write(target, "local", "local-only", &e);
  held = claim(source, "source-owner", &e);
  backup_options.archive_key = archive_key;
  check(source->pouch_backup(source, archive, &backup_options, &e), &e);
  lc_lease_close(held);
  restore_options.archive_key = archive_key;
  check(lc_client_pouch_restore(target, archive, &restore_options, NULL, &e),
        &e);
  REQUIRE(lc_history_consumer_get_position(target_reader, &position, &e) !=
          LC_OK);
  lc_error_cleanup(&e);
  lc_history_consumer_close(target_reader);
  target_reader = NULL;
  lc_history_consumer_close(origin_reader);
  origin_reader = NULL;
  lc_client_close(source);
  lc_client_close(target);

  target = open_client(to, to_key, &e);
  held = claim(target, "restored-owner", &e);
  lc_lease_close(held);
  col = get(target, "events", 0, &e);
  retry = append(col, "first", 40, 'a', &e);
  REQUIRE(retry.duplicate && retry.position == first.position &&
          !strcmp(retry.etag, first.etag));
  retry = append(col, "second", 455401, 'b', &e);
  REQUIRE(retry.duplicate && retry.position == second.position &&
          !strcmp(retry.etag, second.etag));
  verify_document(col, first.position, 455401, 'b', &e);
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

  target = open_client(fresh, to_key, &e);
  restore_options.replace_existing = 1;
  check(target->pouch_restore(target, archive, &restore_options, NULL, &e), &e);
  lc_client_close(target);
  target = open_client(fresh, to_key, &e);
  check(consumer(target, "origin-reader", 0, &origin_reader, &e), &e);
  check(lc_history_consumer_get_position(origin_reader, &position, &e), &e);
  REQUIRE(position.acknowledged_index_seq == 0 &&
          position.current_index_seq == 2);
  ns = history_namespace(target, &e);
  check(ps_namespace_history_view_open(ns, &history, &e), &e);
  check(ps_namespace_view_visit(history, 1, count_versions, &versions, &e), &e);
  REQUIRE(versions == ((1U << 1) | (1U << 2)));
  ps_namespace_view_close(history);
  ps_namespace_release(ns);
  lc_history_consumer_close(origin_reader);
  lc_client_close(target);

  lc_pouch_crypto_key_string_free(archive_key);
  lc_pouch_crypto_key_string_free(to_key);
  lc_pouch_crypto_key_string_free(from_key);
  lc_error_cleanup(&e);
  REQUIRE(unlink(from) == 0 && unlink(to) == 0 && unlink(fresh) == 0 &&
          unlink(archive) == 0 && rmdir(directory) == 0);
  return 0;
}
