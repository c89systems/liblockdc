#define _POSIX_C_SOURCE 200809L
#include "../support/lc_test_tmp.h"
#include "catalog.h"
#include "collection_segment.h"
#include "control.h"
#include "lc/lc.h"
#include "lc_api_internal.h"
#include "lc_collection_unit.h"
#include "lc_pouch_crypto.h"
#include "lc_pouch_internal.h"
#include "lc_pouch_state_record.h"
#include "lc_pouch_storage.h"
#include "metadata_codec.h"
#include "metadata_value.h"
#include "migration.h"
#include "namespace.h"
#include "pouch.h"
#include "pouch_internal.h"
#include "revision.h"
#include "space_internal.h"
#include "stream.h"
#include "wire.h"
#include "workspace_io.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#include <zlib.h>

static const char ns[] = "pouch-crypto-private-namespace";
static const char key[] = "pouch-crypto-private-key";
static const char owner[] = "pouch-crypto-private-owner";
static const char collection_name[] = "pouch-crypto-private-collection";
static const char append_id[] = "pouch-crypto-private-append-id";
static const char body[] = "{\"secret\":\"pouch-crypto-private-body\"}";
static const char large_marker[] = "pouch-crypto-wide-checkpoint-metadata";

static void require(int condition, const char *message) {
  if (!condition) {
    fprintf(stderr, "%s\n", message);
    exit(1);
  }
}

static void check(int rc, lc_error *e) {
  if (rc != LC_OK) {
    fprintf(stderr, "Pouch operation failed (%d): %s\n", rc,
            e->message ? e->message : "");
    exit(1);
  }
}

typedef struct private_open {
  int create, sealed, durable;
} private_open;

static int private_store(void *arg, const char *path, const lc_allocator *a,
                         const lc_pouch_open_options *logical, lc_pouch **out,
                         lc_error *e) {
  const private_open *open = arg;
  ps_pouch_state_options options = {0};
  options.logical = *logical;
  if (open->durable)
    options.logical.durable_sync = 1;
  options.seal_metadata = open->sealed;
  options.grow_on_write = 1;
  return ps_pouch_state_open(path, open->create, a, &options, out, e);
}

static lc_client *open_store_with_sync(const char *endpoint,
                                       const char *crypto_key,
                                       int private_format, int create,
                                       int durable, lc_error *e) {
  lc_client_config config;
  lc_client *client = NULL;
  private_open open = {0};
  lc_client_config_init(&config);
  config.endpoints = &endpoint;
  config.endpoint_count = 1;
  config.default_namespace = ns;
  config.pouch_crypto_key = crypto_key;
  open.create = create;
  open.sealed = private_format == 1;
  open.durable = durable;
  if (private_format)
    check(lc_client_open_with_pouch_factory(&config, private_store, &open,
                                            &client, e),
          e);
  else
    check(lc_client_open(&config, &client, e), e);
  return client;
}

static lc_client *open_store(const char *endpoint, const char *crypto_key,
                             int private_format, int create, lc_error *e) {
  return open_store_with_sync(endpoint, crypto_key, private_format, create, 0,
                              e);
}

static void write_or_verify(lc_client *client, int write, int staged,
                            lc_error *e) {
  lc_acquire_req acquire;
  lc_release_req release;
  lc_collection_config config;
  lc_collection_append_req append;
  lc_collection_append_res receipt;
  lc_collection *collection = NULL;
  lc_lease *lease = NULL;
  lc_source *source = NULL;
  lc_acquire_req_init(&acquire);
  acquire.key = key;
  acquire.owner = owner;
  acquire.ttl_seconds = 60;
  check(client->acquire(client, &acquire, &lease, e), e);
  if (write) {
    check(lc_source_from_memory(body, sizeof(body) - 1, &source, e), e);
    check(lease->update(lease, source, NULL, e), e);
    lc_source_close(source);
  } else {
    lc_sink *sink = NULL;
    lc_get_res result = {0};
    const void *bytes = NULL;
    size_t size = 0;
    check(lc_sink_to_memory(&sink, e), e);
    check(lease->get(lease, sink, NULL, &result, e), e);
    check(lc_sink_memory_bytes(sink, &bytes, &size, e), e);
    require(size == sizeof(body) - 1 && !memcmp(bytes, body, size),
            "Reopened state changed");
    lc_get_res_cleanup(&result);
    lc_sink_close(sink);
  }
  lc_release_req_init(&release);
  check(lease->release(lease, &release, e), e);
  lc_collection_config_init(&config);
  config.ns = ns;
  config.name = collection_name;
  if (write)
    check(lc_client_create_collection(client, &config, &collection, e), e);
  else
    check(lc_client_open_collection(client, &config, &collection, e), e);
  lc_collection_append_req_init(&append);
  append.append_id = append_id;
  check(lc_source_from_memory(body, sizeof(body) - 1, &source, e), e);
  check(staged ? collection->append_staged(collection, &append, source,
                                           &receipt, e)
               : collection->append(collection, &append, source, &receipt, e),
        e);
  require(receipt.position == 1 && receipt.duplicate == !write,
          "Collection append receipt changed");
  lc_source_close(source);
  if (!write && staged) {
    lc_collection_read_opts options;
    lc_collection_read_res result = {0};
    lc_sink *sink = NULL;
    const void *bytes;
    size_t size;
    lc_collection_read_opts_init(&options);
    check(lc_sink_to_memory(&sink, e), e);
    check(collection->read(collection, &options, sink, &result, e), e);
    check(lc_sink_memory_bytes(sink, &bytes, &size, e), e);
    require(result.completed_records == 1 && size == sizeof(body) &&
                !memcmp(bytes, body, sizeof(body) - 1) &&
                ((const char *)bytes)[size - 1] == '\n',
            "Migrated staged entry changed");
    lc_collection_read_res_cleanup(&result);
    lc_sink_close(sink);
  }
  lc_collection_close(collection);
}

static void large_metadata(lc_client *client, int write, lc_error *e) {
  static const char state_key[] = "large-metadata";
  lc_client_handle *runtime = NULL;
  ps_namespace *owner_ns = NULL;
  unsigned char *metadata = malloc(24000);
  require(metadata != NULL, "Cannot allocate large metadata fixture");
  memset(metadata, 'm', 24000);
  memcpy(metadata + 6000, large_marker, sizeof(large_marker));
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  if (write) {
    lc_pouch_state_write_options options = {0};
    lc_pouch_state_write_result result = {0};
    lc_source *source = NULL;
    options.has_metadata = 1;
    options.metadata = metadata;
    options.metadata_length = 24000;
    check(lc_source_from_memory(body, sizeof(body) - 1, &source, e), e);
    check(lc_pouch_state_write(runtime->pouch, ns, state_key, source, &options,
                               &result, e),
          e);
    lc_pouch_state_write_result_cleanup(&runtime->allocator, &result);
    lc_source_close(source);
    check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch), ns, 0,
                                    &owner_ns, e),
          e);
    check(ps_namespace_checkpoint_flush(owner_ns, e), e);
    ps_namespace_release(owner_ns);
  } else {
    lc_pouch_state_read_result result = {0};
    check(lc_pouch_state_read(runtime->pouch, ns, state_key, &result, e), e);
    require(result.found && result.metadata_length == 24000 &&
                !memcmp(result.metadata, metadata, 24000),
            "Recovered checkpoint changed large metadata");
    lc_pouch_state_read_result_cleanup(&runtime->allocator, &result);
  }
  lc_client_handle_release(runtime);
  free(metadata);
}

/* Inspect only this fixture's synthetic markers. Keep a bounded read buffer
 * and carry the last possible partial marker across each read. */
static int contains(const char *path, const char *marker) {
  unsigned char *bytes = malloc(8192);
  FILE *file = fopen(path, "rb");
  const size_t length = strlen(marker);
  size_t n, used = 0, i;
  int found = 0;
  require(file && bytes && length < 8192, "Cannot read fixture store");
  while (!found && (n = fread(bytes + used, 1, 8192 - used, file)) != 0) {
    used += n;
    for (i = 0; i + length <= used && !found; ++i)
      found = !memcmp(bytes + i, marker, length);
    if (used >= length) {
      memmove(bytes, bytes + used - (length - 1), length - 1);
      used = length - 1;
    }
  }
  require(!ferror(file), "Cannot finish reading fixture store");
  fclose(file);
  free(bytes);
  return found;
}

static void verify_workspace(const char *path, const char *key_string,
                             lc_error *e) {
  lc_pouch_crypto_open_options options = {0};
  lc_pouch_crypto *crypto = NULL;
  ps_io io = {0};
  unsigned char bytes[48] = {0};
  const off_t offset = PS_PAGE - 10;
  int fd = open(path, O_CREAT | O_EXCL | O_RDWR, 0600);
  require(fd >= 0, "Cannot create workspace fixture");
  options.key_string = key_string;
  check(lc_pouch_crypto_open(NULL, &options, &crypto, NULL, e), e);
  check(ps_workspace_io_open(crypto, &io, e), e);
  require(io.reserve(io.context, fd, 0, 2 * PS_PAGE) == 0,
          "Cannot reserve workspace blocks");
  require(io.write(io.context, fd, large_marker, sizeof(large_marker),
                   offset) == sizeof(large_marker),
          "Cannot write workspace across a block boundary");
  require(io.read(io.context, fd, bytes, sizeof(bytes), offset) ==
                  sizeof(bytes) &&
              !memcmp(bytes, large_marker, sizeof(large_marker)),
          "Workspace did not recover its cross-block value");
  require(!contains(path, large_marker),
          "Private workspace contains plaintext");
  require(io.write(io.context, fd, "!", 1, offset + 2) == 1 &&
              io.read(io.context, fd, bytes, 4, offset) == 4 &&
              !memcmp(bytes, "po!c", 4),
          "Partial workspace overwrite changed adjacent bytes");
  require(pread(fd, bytes, 1, 0) == 1, "Cannot inspect workspace block");
  bytes[0] ^= 1;
  require(pwrite(fd, bytes, 1, 0) == 1, "Cannot change workspace block");
  require(io.read(io.context, fd, bytes, 1, offset) == -1,
          "Workspace accepted a corrupted block");
  require(close(fd) == 0, "Cannot close workspace fixture");
  ps_workspace_io_close(&io);
  lc_pouch_crypto_close(crypto);
}

enum { UNIT_OFFSET = 37 };

typedef struct unit_binding_fixture {
  unsigned char bytes[UNIT_OFFSET + LC_COLLECTION_UNIT_HEADER + 1];
  unsigned int sealed, opened;
} unit_binding_fixture;

static int unit_fixture_read(void *arg, uint64_t offset,
                             const struct iovec *parts, int count,
                             lc_error *e) {
  unit_binding_fixture *fixture = arg;
  int i;
  (void)e;
  for (i = 0; i < count; ++i) {
    memcpy(parts[i].iov_base, fixture->bytes + offset, parts[i].iov_len);
    offset += parts[i].iov_len;
  }
  return LC_OK;
}

static int unit_fixture_patch(void *arg, uint64_t offset,
                              const struct iovec *parts, int count,
                              lc_error *e) {
  unit_binding_fixture *fixture = arg;
  (void)e;
  require(count == 1, "Expected one chunk metadata patch");
  memcpy(fixture->bytes + offset, parts[0].iov_base, parts[0].iov_len);
  return LC_OK;
}

static int unit_fixture_transform(void *arg, int write,
                                  const unsigned char *aad, size_t length,
                                  const struct iovec *parts, size_t count,
                                  unsigned char *envelope, lc_error *e) {
  unit_binding_fixture *fixture = arg;
  const unsigned char *identity = aad + LC_POUCH_RECORD_HEADER_BYTES;
  (void)parts;
  (void)count;
  (void)envelope;
  (void)e;
  require(length == LC_POUCH_RECORD_HEADER_BYTES + 32 &&
              ps_wire_get64(identity) == 11 &&
              ps_wire_get64(identity + 8) == 23 &&
              ps_wire_get64(identity + 16) == 47 &&
              ps_wire_get64(identity + 24) == UNIT_OFFSET,
          "Chunk protection did not receive its canonical stream location");
  if (write)
    ++fixture->sealed;
  else
    ++fixture->opened;
  return LC_OK;
}

static void unit_fixture_protect(void *arg, lc_pouch_record_protection *out) {
  out->context = arg;
  out->transform = unit_fixture_transform;
  out->owner = 11;
  out->stream = 23;
  out->incarnation = 47;
}

static void verify_unit_binding(void) {
  static const lc_pouch_record_io_ops ops = {
      unit_fixture_read,   NULL, unit_fixture_patch, NULL, NULL,
      unit_fixture_protect};
  unit_binding_fixture fixture = {0};
  lc_pouch_record_io io = {&ops, &fixture};
  lc_collection_unit original = {.plain = 1, .stored = 1}, read;
  unsigned char prefix;
  lc_error e = {0};
  check(lc_collection_unit_write_meta(io, UNIT_OFFSET, &original, &e), &e);
  check(lc_collection_unit_read(io, UNIT_OFFSET, 1, &read, &e), &e);
  check(
      lc_collection_unit_read_prefix(io, UNIT_OFFSET, 1, &read, &prefix, 1, &e),
      &e);
  require(fixture.sealed == 1 && fixture.opened == 2,
          "Every chunk I/O path must use location-bound metadata");
  lc_error_cleanup(&e);
}

static void verify_codec(void) {
  unsigned char identity[16] = {1}, other[16] = {2};
  unsigned char envelope[PS_METADATA_ENVELOPE_BYTES];
  unsigned char next[PS_METADATA_ENVELOPE_BYTES],
      bad[PS_METADATA_ENVELOPE_BYTES];
  char record_key[sizeof(key)], record_body[sizeof(body)];
  char saved_key[sizeof(key)], saved_body[sizeof(body)];
  const struct iovec parts[] = {{record_key, sizeof(record_key)},
                                {record_body, sizeof(record_body)}};
  const char aad[] = "checkpoint-record-1";
  const unsigned char domain = 3;
  lc_pouch_crypto_open_options options = {0};
  lc_pouch_crypto *crypto = NULL;
  ps_metadata_codec *writer = NULL, *reader = NULL, *wrong_root = NULL;
  lc_error e = {0};
  char *crypto_key = NULL;
  unsigned int failure;
  int rc;

  check(lc_pouch_crypto_generate_key_string(&crypto_key, &e), &e);
  options.key_string = crypto_key;
  check(lc_pouch_crypto_open(NULL, &options, &crypto, NULL, &e), &e);
  check(ps_metadata_codec_open(crypto, identity, &writer, &e), &e);
  check(ps_metadata_codec_open(crypto, identity, &reader, &e), &e);
  check(ps_metadata_codec_open(crypto, other, &wrong_root, &e), &e);
  memcpy(record_key, key, sizeof(key));
  memcpy(record_body, body, sizeof(body));
  check(ps_metadata_seal(writer, domain, aad, sizeof(aad), parts, 2, envelope,
                         &e),
        &e);
  require(memcmp(record_key, key, sizeof(key)) != 0 &&
              memcmp(record_body, body, sizeof(body)) != 0,
          "Codec left plaintext in a record");
  memcpy(saved_key, record_key, sizeof(saved_key));
  memcpy(saved_body, record_body, sizeof(saved_body));
  for (failure = 0; failure < 5; ++failure) {
    memcpy(record_key, saved_key, sizeof(record_key));
    memcpy(record_body, saved_body, sizeof(record_body));
    memcpy(bad, envelope, sizeof(bad));
    if (failure == 0)
      record_key[0] ^= 1;
    if (failure == 1)
      bad[sizeof(bad) - 1] ^= 1;
    rc = ps_metadata_unseal(
        failure == 2 ? wrong_root : reader, failure == 3 ? domain + 1 : domain,
        aad, failure == 4 ? sizeof(aad) - 1 : sizeof(aad), parts, 2, bad, &e);
    require(rc == LC_ERR_PROTOCOL, "Codec accepted changed or relocated data");
    require(!memcmp(record_key, (char[sizeof(key)]){0}, sizeof(key)) &&
                !memcmp(record_body, (char[sizeof(body)]){0}, sizeof(body)),
            "Codec retained unauthenticated plaintext");
    lc_error_cleanup(&e);
  }
  memcpy(record_key, saved_key, sizeof(record_key));
  memcpy(record_body, saved_body, sizeof(record_body));
  check(ps_metadata_unseal(reader, domain, aad, sizeof(aad), parts, 2, envelope,
                           &e),
        &e);
  require(!memcmp(record_key, key, sizeof(key)) &&
              !memcmp(record_body, body, sizeof(body)),
          "Codec could not recover authenticated parts");
  check(ps_metadata_seal(writer, domain, aad, sizeof(aad), parts, 2, next, &e),
        &e);
  require(memcmp(next, envelope, sizeof(next)) != 0 &&
              memcmp(record_key, saved_key, sizeof(record_key)) != 0,
          "Codec resealed under identical nonce material");
  ps_metadata_codec_close(wrong_root);
  ps_metadata_codec_close(reader);
  ps_metadata_codec_close(writer);
  lc_pouch_crypto_close(crypto);
  lc_pouch_crypto_key_string_free(crypto_key);
  lc_error_cleanup(&e);
}

static void verify_slot(ps_space *space, ps_key slot, lc_error *e) {
  char bytes[sizeof(owner)];
  ps_reader *reader = NULL;
  size_t size = 0;
  check(ps_read_open(space, slot, NULL, &reader, e), e);
  check(ps_read(reader, bytes, sizeof(bytes), &size, e), e);
  require(size == sizeof(owner) && !memcmp(bytes, owner, size),
          "Recovered slot did not match the published revision");
  ps_reader_close(reader);
}

static void verify_checkpoint_control(const char *store, const char *secret,
                                      lc_error *e) {
  const unsigned char value[] = {1, 2, 3, 4, 5};
  unsigned char recovered[sizeof(value)];
  lc_pouch_crypto_open_options crypto_options = {0};
  ps_options options = {0};
  lc_pouch_crypto *crypto = NULL;
  ps_space *space = NULL;
  ps_writer *writer = NULL;
  ps_reader *reader = NULL;
  ps_catalog_info created;
  ps_key control = {0, 1, PS_NAMESPACE_CHECKPOINT};
  ps_entry *entry;
  crypto_options.key_string = secret;
  check(lc_pouch_crypto_open(NULL, &crypto_options, &crypto, NULL, e), e);
  options.metadata_crypto = crypto;
  check(ps_open(store, 1, &options, &space, e), e);
  check(ps_catalog_create_namespace(space, ns, strlen(ns), &created, e), e);
  control.owner = created.id;
  check(ps_begin(space, NULL, control, &writer, e), e);
  check(ps_write(writer, value, sizeof(value), e), e);
  check(ps_publish(writer, NULL, e), e);
  ps_writer_close(writer);
  check(ps_checkpoint(space, e), e);
  entry = ps_internal_lookup(space, control);
  require(entry && entry->checkpoint_ref.offset,
          "Sealed checkpoint control needs an authenticated descriptor");
  check(ps_close(space, e), e);
  check(ps_open(store, 0, &options, &space, e), e);
  check(ps_read_open(space, control, NULL, &reader, e), e);
  check(ps_read_at(reader, 0, recovered, sizeof(recovered), e), e);
  require(!memcmp(recovered, value, sizeof(value)),
          "Checkpoint control changed across recovery");
  ps_reader_close(reader);
  check(ps_close(space, e), e);
  lc_pouch_crypto_close(crypto);
}

typedef struct checkpoint_operations {
  unsigned int writes, syncs;
} checkpoint_operations;

static ssize_t count_checkpoint_write(void *arg, int fd, const void *bytes,
                                      size_t count, off_t offset) {
  checkpoint_operations *operations = arg;
  ++operations->writes;
  return ps_native_io.write(NULL, fd, bytes, count, offset);
}

static int count_checkpoint_sync(void *arg, int fd) {
  checkpoint_operations *operations = arg;
  ++operations->syncs;
  return ps_native_io.sync(NULL, fd);
}

static void verify_certified_checkpoints(const char *store,
                                         const char *crypto_key, lc_error *e) {
  lc_pouch_crypto_open_options crypto_options = {.key_string = crypto_key};
  lc_pouch_crypto *crypto = NULL;
  ps_options options = {.shared = 1};
  ps_space *writer = NULL, *peer = NULL;
  ps_catalog_info created;
  checkpoint_operations operations;
  ps_io observer = ps_native_io;
  unsigned int i, slots = 0;
  check(lc_pouch_crypto_open(NULL, &crypto_options, &crypto, NULL, e), e);
  options.metadata_crypto = crypto;
  check(ps_open(store, 1, &options, &writer, e), e);
  observer.context = &operations;
  observer.write = count_checkpoint_write;
  observer.sync = count_checkpoint_sync;
  memset(&operations, 0, sizeof(operations));
  options.io = &observer;
  check(ps_open(store, 0, &options, &peer, e), e);
  for (i = 0; i < 4; ++i) {
    char name[] = "checkpoint-0";
    ps_catalog_view *view = NULL;
    name[sizeof(name) - 2] += (char)i;
    check(ps_catalog_create_namespace(writer, name, strlen(name), &created, e),
          e);
    check(ps_checkpoint(writer, e), e);
    memset(&operations, 0, sizeof(operations));
    check(ps_refresh(peer, e), e);
    check(ps_catalog_get(peer, 0, PS_CATALOG_NAMESPACE, name, strlen(name),
                         &view, e),
          e);
    require(view && peer->generation == writer->generation &&
                peer->root == writer->root,
            "Peer did not adopt the certified checkpoint");
    require(!operations.writes && !operations.syncs,
            "Certified checkpoint adoption must not write or sync");
    slots |= 1U << peer->root;
    ps_catalog_view_close(view);
  }
  require(slots == 3, "Certified adoption must cover both root slots");
  check(ps_close(peer, e), e);
  check(ps_close(writer, e), e);
  lc_pouch_crypto_close(crypto);
}

static void require_retention_work(lc_pouch *pouch, ps_namespace *bound,
                                   const lc_pouch_retention_work *expected,
                                   lc_error *e) {
  lc_pouch_retention_work work = {0};
  check(ps_namespace_retention_work_load(bound, &pouch->allocator, &work, e),
        e);
  require(work.present && work.phase == expected->phase &&
              work.fencing_token == expected->fencing_token &&
              work.state_version == expected->state_version &&
              !strcmp(work.txn_id, expected->txn_id) &&
              !strcmp(work.key, expected->key),
          "Retention identity or progress changed");
  lc_pouch_retention_work_cleanup(pouch, &work);
}

static void verify_retention_progress(const char *store, const char *crypto_key,
                                      lc_error *e) {
  ps_pouch_state_options options = {
      .seal_metadata = 1, .grow_on_write = 1, .defer_workers = 1};
  lc_pouch_retention_work work = {.present = 1,
                                  .phase = LC_POUCH_RETENTION_ACTIVE,
                                  .key = (char *)key,
                                  .txn_id = "00000000000000000010"};
  lc_pouch *pouch = NULL;
  ps_namespace *bound = NULL;
  options.logical.crypto_key = crypto_key;
  options.logical.durable_sync = 1;
  check(ps_pouch_state_open(store, 1, NULL, &options, &pouch, e), e);
  check(ps_root_namespace_acquire(ps_pouch_state_root(pouch), ns, 1, &bound, e),
        e);
  check(ps_namespace_retention_hint_ensure(bound, e), e);
  check(ps_namespace_retention_work_store(bound, &work, e), e);
  work.fencing_token = UINT64_C(0x1122334455667788);
  work.state_version = UINT64_C(0x1234567890abcdef);
  check(ps_namespace_retention_work_store(bound, &work, e), e);
  require_retention_work(pouch, bound, &work, e);
  check(ps_checkpoint(ps_root_space(ps_pouch_state_root(pouch)), e), e);
  ps_namespace_release(bound);
  lc_pouch_close(pouch);
  require(!contains(store, "LCPSRTPR"),
          "Encrypted checkpoint contains plaintext retention progress");

  check(ps_pouch_state_open(store, 0, NULL, &options, &pouch, e), e);
  check(ps_root_namespace_acquire(ps_pouch_state_root(pouch), ns, 0, &bound, e),
        e);
  require_retention_work(pouch, bound, &work, e);
  work.phase = LC_POUCH_RETENTION_FINISHED;
  check(ps_namespace_retention_work_store(bound, &work, e), e);
  require_retention_work(pouch, bound, &work, e);
  ps_namespace_release(bound);
  lc_pouch_close(pouch);

  check(ps_pouch_state_open(store, 0, NULL, &options, &pouch, e), e);
  check(ps_root_namespace_acquire(ps_pouch_state_root(pouch), ns, 0, &bound, e),
        e);
  require_retention_work(pouch, bound, &work, e);
  ps_namespace_release(bound);
  lc_pouch_close(pouch);
}

typedef struct checkpoint_fault {
  int armed, bad_tag, hit;
} checkpoint_fault;

static ssize_t checkpoint_write(void *arg, int fd, const void *bytes,
                                size_t count, off_t offset) {
  checkpoint_fault *fault = arg;
  unsigned char root[PS_ROOT_BYTES + PS_METADATA_ENVELOPE_BYTES + 4];
  if (!fault->armed || (offset != 0 && offset != PS_PAGE) ||
      count != sizeof(root))
    return pwrite(fd, bytes, count, offset);
  ++fault->hit;
  if (fault->bad_tag) {
    size_t checksum = sizeof(root) - 4;
    memcpy(root, bytes, sizeof(root));
    root[checksum - 1] ^= 1;
    ps_wire_put32(root + checksum, (uint32_t)crc32(0, root, (uInt)checksum));
    require(pwrite(fd, root, sizeof(root), offset) == (ssize_t)sizeof(root),
            "Cannot persist a checkpoint with an invalid tag");
  } else {
    require(pwrite(fd, bytes, PS_ROOT_BYTES, offset) == PS_ROOT_BYTES,
            "Cannot persist a partial checkpoint selector");
  }
  errno = EIO;
  return -1;
}

static void verify_checkpoint_fault(const char *store, const char *key_string,
                                    int bad_tag, lc_error *e) {
  lc_pouch_crypto_open_options crypto_options = {0};
  ps_options options = {0};
  lc_pouch_crypto *crypto = NULL;
  checkpoint_fault fault = {0};
  ps_io io = ps_native_io;
  ps_space *writer = NULL, *peer = NULL;
  ps_catalog_info created;
  unsigned char before[PS_ROOT_BYTES], after[PS_ROOT_BYTES];
  uint64_t generation;
  off_t prior;
  int fd, rc;

  crypto_options.key_string = key_string;
  check(lc_pouch_crypto_open(NULL, &crypto_options, &crypto, NULL, e), e);
  options.metadata_crypto = crypto;
  options.shared = 1;
  io.context = &fault;
  io.write = checkpoint_write;
  options.io = &io;
  check(ps_open(store, 1, &options, &writer, e), e);
  options.io = NULL;
  check(ps_open(store, 0, &options, &peer, e), e);
  check(ps_catalog_create_namespace(writer, ns, strlen(ns), &created, e), e);
  check(ps_refresh(peer, e), e);
  generation = peer->generation;
  prior = (off_t)peer->root * PS_PAGE;
  fd = open(store, O_RDONLY);
  require(fd >= 0 && pread(fd, before, sizeof(before), prior) ==
                         (ssize_t)sizeof(before),
          "Cannot capture the valid predecessor selector");
  fault.armed = 1;
  fault.bad_tag = bad_tag;
  require(ps_checkpoint(writer, e) == LC_ERR_TRANSPORT && fault.hit == 1,
          "Checkpoint fault did not reach the selector write");
  lc_error_cleanup(e);
  rc = ps_refresh(peer, e);
  require(rc == (bad_tag ? LC_ERR_PROTOCOL : LC_OK) &&
              peer->generation == generation,
          "Live refresh adopted an invalid checkpoint selector");
  lc_error_cleanup(e);
  require(pread(fd, after, sizeof(after), prior) == (ssize_t)sizeof(after) &&
              !memcmp(before, after, sizeof(before)) && close(fd) == 0,
          "Live refresh retired the valid predecessor");
  check(ps_close(writer, e), e);
  check(ps_close(peer, e), e);
  if (!bad_tag) {
    ps_catalog_view *view = NULL;
    check(ps_open(store, 0, &options, &peer, e), e);
    check(
        ps_catalog_get(peer, 0, PS_CATALOG_NAMESPACE, ns, strlen(ns), &view, e),
        e);
    require(view != NULL, "Cold open lost the original namespace");
    ps_catalog_view_close(view);
    check(ps_close(peer, e), e);
  }
  lc_pouch_crypto_close(crypto);
}

static void verify_compression_conversion(const char *endpoint,
                                          const char *key_string, lc_error *e) {
  lc_client_config config;
  lc_client *client = open_store(endpoint, key_string, 0, 1, e);
  lc_client_handle *runtime = NULL;
  ps_metadata_codec *held[METADATA_CODEC_SLOTS];
  ps_space *space;
  size_t i;
  write_or_verify(client, 1, 1, e);
  client->close(client);
  lc_client_config_init(&config);
  config.endpoints = &endpoint;
  config.endpoint_count = 1;
  config.default_namespace = ns;
  config.pouch_crypto_key = key_string;
  config.pouch_compression = "zlib";
  check(lc_client_open(&config, &client, e), e);
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  require(!strcmp(lc_pouch_compression_mode(runtime->pouch), "zlib"),
          "Compression conversion did not select zlib");
  space = ps_root_space(ps_pouch_state_root(runtime->pouch));
  /* Keep every cached codec checked out so the next operation derives a fresh
   * codec after the compression conversion has released its old payload key. */
  for (i = 0; i < METADATA_CODEC_SLOTS; ++i)
    check(ps_internal_metadata_borrow(space, &held[i], e), e);
  large_metadata(client, 1, e);
  write_or_verify(client, 0, 1, e);
  for (i = 0; i < METADATA_CODEC_SLOTS; ++i)
    ps_internal_metadata_return(space, held[i]);
  lc_client_handle_release(runtime);
  client->close(client);
}

static void verify_head(ps_space *space, uint64_t collection, lc_error *e) {
  lc_collection_disk_head head;
  check(ps_collection_head_load(space, collection, NULL, &head, e), e);
  require(!strcmp(head.lease.owner, owner) && head.lease.fencing_token == 1 &&
              head.lease.expires_at_unix == 1000000,
          "Restored collection head changed its lease");
}

static void write_and_verify_unit(ps_space *space, uint64_t owner_id,
                                  lc_error *e) {
  ps_key segment_key = {0, 719, PS_STREAM};
  ps_collection_segment *segment = NULL;
  lc_collection_unit unit = {0}, decoded;
  lc_pouch_record_io io;
  unsigned char reserved[LC_COLLECTION_UNIT_HEADER + 4] = {0};
  unsigned char header[LC_COLLECTION_UNIT_HEADER], body_prefix[4];
  struct iovec part;
  segment_key.owner = owner_id;
  check(ps_collection_segment_open(space, segment_key, 1, NULL, NULL, NULL,
                                   &segment, e),
        e);
  io = ps_collection_segment_io(segment);
  part.iov_base = reserved;
  part.iov_len = sizeof(reserved);
  check(lc_pouch_record_io_append(io, &part, 1, e), e);
  unit.plain = unit.stored = sizeof(body_prefix);
  unit.ordinal = 4;
  strcpy(unit.context, append_id);
  check(lc_collection_unit_write_meta(io, 0, &unit, e), e);
  check(lc_collection_unit_read_prefix(io, 0, unit.stored, &decoded,
                                       body_prefix, sizeof(body_prefix), e),
        e);
  require(!strcmp(decoded.context, append_id) && decoded.ordinal == 4,
          "Protected collection unit changed its metadata");
  require(!memcmp(body_prefix, reserved, sizeof(body_prefix)),
          "Protected collection unit rewrote its body");
  part.iov_base = header;
  part.iov_len = sizeof(header);
  check(lc_pouch_record_io_read(io, 0, &part, 1, e), e);
  header[sizeof(header) - 1] ^= 1;
  part.iov_base = header + sizeof(header) - 1;
  part.iov_len = 1;
  check(lc_pouch_record_io_patch(io, sizeof(header) - 1, &part, 1, e), e);
  require(lc_collection_unit_read(io, 0, unit.stored, &decoded, e) ==
              LC_ERR_PROTOCOL,
          "Protected collection unit accepted a changed tag");
  lc_error_cleanup(e);
  check(lc_collection_unit_write_meta(io, 0, &unit, e), e);
  check(ps_collection_segment_publish(segment, PS_COMMIT_DEFAULT, e), e);
  ps_collection_segment_close(segment);
}

typedef struct index_fixture {
  const unsigned char *bytes;
  size_t size;
} index_fixture;

static int produce_index(void *arg, lc_sink *sink, lc_error *e) {
  const index_fixture *fixture = arg;
  size_t offset = 0, take;
  while (offset < fixture->size) {
    take = fixture->size - offset;
    if (take > 393)
      take = 393;
    if (!lc_sink_write(sink, fixture->bytes + offset, take, e))
      return e->code;
    offset += take;
  }
  return LC_OK;
}

static void verify_index_value(ps_space *space, ps_key slot,
                               const index_fixture *fixture, lc_error *e) {
  ps_metadata_value_reader value;
  ps_reader *reader = NULL;
  char probe[128];
  uint64_t offset = PS_CHUNK - PS_METADATA_ENVELOPE_BYTES - 19U;
  check(ps_read_open(space, slot, NULL, &reader, e), e);
  check(ps_metadata_value_reader_init(&value, space, slot, reader, e), e);
  require(value.bytes == fixture->size, "Metadata value length changed");
  check(ps_metadata_value_read_at(&value, offset, probe, sizeof(probe), e), e);
  require(!memcmp(probe, fixture->bytes + offset, sizeof(probe)),
          "Metadata read across extent boundary changed");
  check(ps_metadata_value_read_at(&value, 0, probe, sizeof(probe), e), e);
  require(!memcmp(probe, fixture->bytes, sizeof(probe)),
          "Metadata frame cache retained the wrong extent");
  require(ps_metadata_value_read_at(&value, value.bytes, probe, 1, e) ==
              LC_ERR_PROTOCOL,
          "Metadata read extended beyond the value");
  lc_error_cleanup(e);
  ps_metadata_value_reader_cleanup(&value);
  ++slot.key;
  check(ps_metadata_value_reader_init(&value, space, slot, reader, e), e);
  require(ps_metadata_value_read_at(&value, 0, probe, 1, e) == LC_ERR_PROTOCOL,
          "Metadata value accepted the wrong identity");
  lc_error_cleanup(e);
  ps_metadata_value_reader_cleanup(&value);
  ps_reader_close(reader);
}

static void verify_checkpoint(const char *store, const char *crypto_key,
                              int shared, lc_error *e) {
  lc_pouch_crypto_open_options crypto_options = {0};
  ps_options options = {0};
  ps_catalog_info info;
  ps_catalog_view *view = NULL;
  ps_space *space = NULL, *peer = NULL;
  ps_writer *writer = NULL;
  ps_key slot = {0, 1, PS_KEY_DECISION};
  ps_key index_key = {0, 3, PS_COLLECTION_QUERY};
  lc_collection_disk_head head = {0};
  ps_budget_plan plan = {0};
  ps_budget *budget = NULL;
  index_fixture fixture;
  unsigned char *index_bytes = malloc(2 * PS_CHUNK + sizeof(key));
  lc_pouch_crypto *crypto = NULL, *wrong = NULL;
  char *other_key = NULL, *long_name = malloc(4100);
  unsigned char *page = malloc(PS_PAGE);
  FILE *file;
  size_t i;
  int pages = 0;

  require(long_name && page && index_bytes,
          "Cannot allocate checkpoint fixture");
  fixture.bytes = index_bytes;
  fixture.size = 2 * PS_CHUNK + sizeof(key);
  memset(index_bytes, 'v', fixture.size);
  memcpy(index_bytes, key, sizeof(key));
  memset(long_name, 's', 4100);
  memcpy(long_name, ns, sizeof(ns) - 1);
  crypto_options.key_string = crypto_key;
  check(lc_pouch_crypto_open(NULL, &crypto_options, &crypto, NULL, e), e);
  options.metadata_crypto = crypto;
  options.shared = shared;
  check(ps_open(store, 1, &options, &space, e), e);
  if (shared)
    check(ps_open(store, 0, &options, &peer, e), e);
  check(ps_catalog_create_namespace(space, long_name, 4100, &info, e), e);
  head.active = head.tail_segment = 1;
  head.lease.fencing_token = 1;
  head.lease.expires_at_unix = 1000000;
  strcpy(head.lease.lease_id, "00000000000000000010");
  strcpy(head.lease.owner, owner);
  check(ps_collection_head_store(space, info.id, &head, NULL, e), e);
  write_and_verify_unit(space, info.id, e);
  slot.owner = info.id;
  check(ps_internal_stage_key_record(space, NULL, slot, owner, sizeof(owner),
                                     &writer, e),
        e);
  check(ps_revision_publish(&writer, 1, PS_REVISION_FORCE_DURABLE,
                            PS_COMMIT_DEFAULT, NULL, NULL, e),
        e);
  ps_writer_close(writer);
  index_key.owner = info.id;
  check(ps_metadata_value_plan(space, &plan, fixture.size, e), e);
  check(ps_budget_open(space, &plan, &budget, e), e);
  check(ps_begin(space, budget, index_key, &writer, e), e);
  require(ps_metadata_value_produce(space, index_key, writer, fixture.size - 1,
                                    produce_index, &fixture,
                                    e) == LC_ERR_INVALID,
          "Metadata producer exceeded its admitted bound");
  lc_error_cleanup(e);
  ps_writer_close(writer);
  check(ps_budget_close(budget, e), e);
  check(ps_budget_open(space, &plan, &budget, e), e);
  check(ps_begin(space, budget, index_key, &writer, e), e);
  check(ps_metadata_value_produce(space, index_key, writer, fixture.size,
                                  produce_index, &fixture, e),
        e);
  check(ps_revision_publish(&writer, 1, PS_REVISION_FORCE_DURABLE,
                            PS_COMMIT_DEFAULT, NULL, NULL, e),
        e);
  ps_writer_close(writer);
  check(ps_budget_close(budget, e), e);
  if (peer) {
    check(ps_catalog_get(peer, 0, PS_CATALOG_NAMESPACE, long_name, 4100, &view,
                         e),
          e);
    require(view != NULL, "Shared owner did not adopt encrypted journal");
    ps_catalog_view_close(view);
    verify_slot(peer, slot, e);
    verify_index_value(peer, index_key, &fixture, e);
    verify_head(peer, info.id, e);
    check(ps_close(peer, e), e);
  }
  check(ps_close(space, e), e);
  require(!contains(store, ns), "Journal contains a plaintext catalog name");
  require(!contains(store, owner), "Journal contains a plaintext decision");
  require(!contains(store, key), "Persistent index contains a plaintext term");
  require(!contains(store, append_id), "Collection unit exposes its context");
  check(lc_pouch_crypto_generate_key_string(&other_key, e), e);
  crypto_options.key_string = other_key;
  check(lc_pouch_crypto_open(NULL, &crypto_options, &wrong, NULL, e), e);
  options.metadata_crypto = wrong;
  require(ps_open(store, 0, &options, &space, e) == LC_ERR_PROTOCOL && !space,
          "Journal-only root opened with the wrong key");
  lc_error_cleanup(e);
  options.metadata_crypto = crypto;
  check(ps_open(store, 0, &options, &space, e), e);
  check(
      ps_catalog_get(space, 0, PS_CATALOG_NAMESPACE, long_name, 4100, &view, e),
      e);
  require(view != NULL, "Replayed journal lost namespace");
  ps_catalog_view_close(view);
  verify_slot(space, slot, e);
  verify_index_value(space, index_key, &fixture, e);
  verify_head(space, info.id, e);
  check(ps_checkpoint(space, e), e);
  check(ps_close(space, e), e);
  file = fopen(store, "rb");
  require(file != NULL, "Cannot inspect descriptor pages");
  while (fread(page, 1, PS_PAGE, file) == PS_PAGE) {
    if (ps_wire_get32(page) != META_MAGIC)
      continue;
    ++pages;
    for (i = META_HEADER; i + sizeof(ns) - 1 <= PS_PAGE; ++i)
      require(memcmp(page + i, ns, sizeof(ns) - 1) != 0,
              "Packed checkpoint contains a plaintext catalog name");
  }
  require(!ferror(file) && pages >= 2, "Expected split descriptor pages");
  fclose(file);
  require(ps_open(store, 0, NULL, &space, e) == LC_ERR_INVALID && !space,
          "Checkpoint opened without a key");
  lc_error_cleanup(e);
  options.metadata_crypto = wrong;
  require(ps_open(store, 0, &options, &space, e) == LC_ERR_PROTOCOL && !space,
          "Checkpoint opened with the wrong key");
  lc_error_cleanup(e);
  options.metadata_crypto = crypto;
  check(ps_open(store, 0, &options, &space, e), e);
  check(
      ps_catalog_get(space, 0, PS_CATALOG_NAMESPACE, long_name, 4100, &view, e),
      e);
  require(view != NULL, "Recovered checkpoint lost namespace");
  ps_catalog_view_close(view);
  verify_slot(space, slot, e);
  verify_index_value(space, index_key, &fixture, e);
  verify_head(space, info.id, e);
  check(ps_close(space, e), e);
  lc_pouch_crypto_close(wrong);
  lc_pouch_crypto_close(crypto);
  lc_pouch_crypto_key_string_free(other_key);
  free(page);
  free(long_name);
  free(index_bytes);
}

static void upgrade_store(const char *endpoint, const char *store,
                          const char *crypto_key, lc_error *e) {
  ps_pouch_state_options options = {0};
  lc_allocator allocator;
  lc_client *client;
  struct stat original, current;
  char *wrong = NULL;
  lc_allocator_init(&allocator);
  require(contains(store, append_id),
          "Layout-v2 fixture must expose its append ID before upgrade");
  require(stat(store, &original) == 0, "Cannot inspect layout-v2 fixture");
  check(lc_pouch_crypto_generate_key_string(&wrong, e), e);
  options.logical.crypto_key = wrong;
  require(ps_pouch_metadata_upgrade(store, &allocator, &options, e) != LC_OK,
          "Wrong key allowed metadata rewrite");
  lc_error_cleanup(e);
  lc_pouch_crypto_key_string_free(wrong);
  require(stat(store, &current) == 0 && original.st_ino == current.st_ino,
          "Wrong key replaced the original store");
  client = open_store(endpoint, crypto_key, 0, 0, e);
  client->close(client);
  require(stat(store, &current) == 0 && original.st_ino != current.st_ino,
          "Successful upgrade did not replace the original store");
  original = current;
  client = open_store(endpoint, crypto_key, 0, 0, e);
  client->close(client);
  require(stat(store, &current) == 0 && original.st_ino == current.st_ino,
          "Repeated upgrade replaced a current-format store");
}

static void write_history_key(lc_pouch *pouch, const char *name,
                              const char *state_key, const void *value,
                              size_t size, lc_error *e) {
  lc_pouch_state_write_result result = {0};
  lc_source *source = NULL;
  check(lc_source_from_memory(value, size, &source, e), e);
  check(lc_pouch_state_write(pouch, name, state_key, source, NULL, &result, e),
        e);
  lc_pouch_state_write_result_cleanup(&pouch->allocator, &result);
  lc_source_close(source);
}

static void write_history_value(lc_pouch *pouch, const char *name,
                                const void *value, size_t size, lc_error *e) {
  write_history_key(pouch, name, key, value, size, e);
}

static lc_history_consumer *history_consumer(lc_client *client,
                                             const char *name,
                                             lc_index_seq initial,
                                             lc_error *e) {
  lc_history_consumer_config config;
  lc_history_consumer *consumer = NULL;
  lc_history_consumer_config_init(&config);
  config.ns = name;
  config.consumer_id = "upgrade-consumer";
  config.initial_acknowledged_index_seq = initial;
  check(lc_client_new_history_consumer(client, &config, &consumer, e), e);
  return consumer;
}

typedef struct expiring_upload {
  lc_history_consumer *consumer;
  lc_history_consumer_position position;
  time_t now;
} expiring_upload;

static int expiring_upload_clock(clockid_t id, struct timespec *out,
                                 void *context) {
  if (id != CLOCK_REALTIME)
    return clock_gettime(id, out);
  out->tv_sec = __atomic_load_n((time_t *)context, __ATOMIC_RELAXED);
  out->tv_nsec = 0;
  return 0;
}

static size_t read_expiring_upload(void *context, void *bytes, size_t count,
                                   lc_error *e) {
  expiring_upload *upload = context;
  if (__atomic_load_n(&upload->now, __ATOMIC_RELAXED) != 1000)
    return 0;
  check(
      lc_history_consumer_get_position(upload->consumer, &upload->position, e),
      e);
  require(count >= 2, "Expiry fixture requires room for a JSON object");
  memcpy(bytes, "{}", 2);
  __atomic_store_n(&upload->now, 1301, __ATOMIC_RELAXED);
  return 2;
}

static void upgrade_after_aborted_upload(const char *endpoint, const char *path,
                                         const char *secret, lc_error *e) {
  lc_client *client;
  lc_client_handle *runtime = NULL;
  lc_history_consumer *consumer;
  lc_history_consumer_position before, after;
  lc_lease *lease = NULL;
  lc_acquire_req request;
  lc_source *upload = NULL;
  expiring_upload fixture = {0};
  char archive[4096];
  int length = snprintf(archive, sizeof(archive), "%s.archive", path);
  require(length > 0 && (size_t)length < sizeof(archive),
          "Archive path too long");
  fixture.now = 1000;
  lc_pouch_test_queue_clock_gettime = expiring_upload_clock;
  lc_pouch_test_queue_time_context = &fixture.now;
  client = open_store(endpoint, secret, 2, 1, e);
  consumer = history_consumer(client, ns, 0, e);
  fixture.consumer = consumer;
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  write_history_value(runtime->pouch, ns, body, sizeof(body) - 1, e);
  lc_acquire_req_init(&request);
  request.key = key;
  request.owner = owner;
  request.ttl_seconds = 300;
  check(lc_acquire(client, &request, &lease, e), e);
  check(lc_history_consumer_get_position(consumer, &before, e), e);
  check(lc_source_from_callbacks(read_expiring_upload, NULL, NULL, &fixture,
                                 &upload, e),
        e);
  require(lc_lease_update(lease, upload, NULL, e) == LC_ERR_INVALID &&
              fixture.now == 1301 && e->message &&
              strstr(e->message, "lease validation failed"),
          "A lease that expired during upload must reject the staged value");
  lc_error_cleanup(e);
  lc_source_close(upload);
  lc_lease_close(lease);
  write_history_key(runtime->pouch, ns, "following-key", "{}", 2, e);
  check(lc_client_pouch_backup(client, archive, NULL, e), e);
  check(lc_history_consumer_get_position(consumer, &after, e), e);
  require(fixture.position.current_index_seq == before.current_index_seq,
          "A private upload advanced the committed history position");
  require(after.current_index_seq == before.current_index_seq + 1,
          "An aborted upload consumed committed index sequences");
  lc_history_consumer_close(consumer);
  lc_client_handle_release(runtime);
  client->close(client);
  lc_pouch_test_queue_clock_gettime = NULL;
  lc_pouch_test_queue_time_context = NULL;

  client = open_store(endpoint, secret, 0, 0, e);
  consumer =
      history_consumer(client, ns, LC_HISTORY_CONSUMER_START_AT_CURRENT, e);
  check(lc_history_consumer_get_position(consumer, &after, e), e);
  require(after.acknowledged_index_seq == before.acknowledged_index_seq &&
              after.current_index_seq == before.current_index_seq + 1,
          "Upgrade changed the pending history after an aborted upload");
  lc_history_consumer_close(consumer);
  client->close(client);
}

static void verify_released_upload_history(lc_client *client, lc_error *e) {
  static const char expected[] = "{\"record\":2}";
  lc_history_consumer_config config;
  lc_history_consumer_position position;
  lc_history_consumer *consumer = NULL;
  lc_client_handle *runtime = NULL;
  lc_pouch_state_read_result value = {0};
  char bytes[sizeof(expected)];

  lc_history_consumer_config_init(&config);
  config.ns = "default";
  config.consumer_id = "legacy-gap";
  config.initial_acknowledged_index_seq = LC_HISTORY_CONSUMER_START_AT_CURRENT;
  check(lc_client_new_history_consumer(client, &config, &consumer, e), e);
  check(lc_history_consumer_get_position(consumer, &position, e), e);
  require(position.acknowledged_index_seq == 2 &&
              position.current_index_seq == 3,
          "The released writer's next committed sequence must remain pending");
  lc_history_consumer_close(consumer);

  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  check(lc_pouch_state_read(runtime->pouch, config.ns, "second", &value, e), e);
  require(value.found && value.index_seq == 3 && value.body &&
              lc_source_read(value.body, bytes, sizeof(bytes), e) ==
                  sizeof(expected) - 1 &&
              !memcmp(bytes, expected, sizeof(expected) - 1),
          "The upgrade must preserve the pending revision and its body");
  lc_pouch_state_read_result_cleanup(&runtime->allocator, &value);
  lc_client_handle_release(runtime);
}

static void upgrade_released_aborted_upload(const char *fixture,
                                            const char *endpoint,
                                            const char *store, lc_error *e) {
  static const char key_string[] =
      "lc-pouch-key-v1:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
  char before[4096], after[4096], restored[4120], bytes[8192];
  gzFile input;
  FILE *output;
  lc_client *client;
  int count, length;

  length = snprintf(before, sizeof(before), "%s.before", store);
  require(length > 0 && (size_t)length < sizeof(before),
          "Pre-upgrade archive path too long");
  length = snprintf(after, sizeof(after), "%s.after", store);
  require(length > 0 && (size_t)length < sizeof(after),
          "Post-upgrade archive path too long");
  length = snprintf(restored, sizeof(restored), "%s.restored", endpoint);
  require(length > 0 && (size_t)length < sizeof(restored),
          "Restore endpoint too long");
  input = gzopen(fixture, "rb");
  require(input != NULL, "Cannot open the released SDK fixture");
  output = fopen(store, "wb");
  require(output != NULL, "Cannot copy the released SDK fixture");
  while ((count = gzread(input, bytes, sizeof(bytes))) > 0)
    require(fwrite(bytes, 1, (size_t)count, output) == (size_t)count,
            "Cannot write the released SDK fixture");
  require(count == 0 && gzclose(input) == Z_OK && fclose(output) == 0,
          "Cannot unpack the released SDK fixture");

  client = open_store(endpoint, key_string, 2, 0, e);
  verify_released_upload_history(client, e);
  check(lc_client_pouch_backup(client, before, NULL, e), e);
  client->close(client);

  client = open_store(endpoint, key_string, 0, 0, e);
  verify_released_upload_history(client, e);
  check(lc_client_pouch_backup(client, after, NULL, e), e);
  client->close(client);

  client = open_store(restored, key_string, 0, 1, e);
  check(lc_client_pouch_restore(client, after, NULL, NULL, e), e);
  verify_released_upload_history(client, e);
  client->close(client);
}

static unsigned int existing_root_opens;

static void count_existing_root_open(const char *phase) {
  if (!strcmp(phase, "existing-root-open"))
    ++existing_root_opens;
}

static void upgrade_compression_with_history(const char *endpoint,
                                             const char *store,
                                             const char *secret, lc_error *e) {
  lc_client *client = open_store(endpoint, secret, 2, 1, e);
  lc_client_handle *runtime = NULL;
  lc_history_consumer_position position;
  lc_history_consumer *consumer;
  lc_client_config config;
  struct stat original, current;

  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  write_history_value(runtime->pouch, "lagging", "a", 1, e);
  consumer = history_consumer(client, "lagging", 1, e);
  write_history_value(runtime->pouch, "lagging", "b", 1, e);
  lc_history_consumer_close(consumer);
  lc_client_handle_release(runtime);
  client->close(client);
  client = NULL;
  require(stat(store, &original) == 0, "Cannot stat unsealed store");

  lc_client_config_init(&config);
  config.endpoints = &endpoint;
  config.endpoint_count = 1;
  config.pouch_crypto_key = secret;
  config.pouch_compression = "zlib";
  require(lc_client_open(&config, &client, e) == LC_ERR_PENDING && !client &&
              e->server_code && !strcmp(e->server_code, "pouch_history_pinned"),
          "Metadata upgrade must honor the compression history pin");
  lc_error_cleanup(e);
  require(stat(store, &current) == 0 && current.st_dev == original.st_dev &&
              current.st_ino == original.st_ino,
          "Pinned compression change replaced the source");

  config.pouch_compression = "";
  check(lc_client_open(&config, &client, e), e);
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  require(ps_space_metadata_sealed(
              ps_root_space(ps_pouch_state_root(runtime->pouch))) &&
              !strcmp(lc_pouch_compression_mode(runtime->pouch), "none"),
          "An empty legacy codec setting must keep none and seal metadata");
  consumer = history_consumer(client, "lagging",
                              LC_HISTORY_CONSUMER_START_AT_CURRENT, e);
  check(lc_history_consumer_get_position(consumer, &position, e), e);
  require(position.acknowledged_index_seq == 1 &&
              position.current_index_seq == 2,
          "Same-codec upgrade changed the history position");
  lc_history_consumer_close(consumer);
  lc_client_handle_release(runtime);
  client->close(client);

  existing_root_opens = 0;
  ps_migration_test_hook = count_existing_root_open;
  check(lc_client_open(&config, &client, e), e);
  ps_migration_test_hook = NULL;
  require(existing_root_opens == 1,
          "An equivalent codec must keep the original open admission");
  consumer = history_consumer(client, "lagging",
                              LC_HISTORY_CONSUMER_START_AT_CURRENT, e);
  check(lc_history_consumer_unregister(consumer, e), e);
  lc_history_consumer_close(consumer);
  client->close(client);

  config.pouch_compression = "zlib";
  check(lc_client_open(&config, &client, e), e);
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  require(!strcmp(lc_pouch_compression_mode(runtime->pouch), "zlib"),
          "Unregistering the consumer must allow the codec change");
  lc_client_handle_release(runtime);
  client->close(client);
}

enum sparse_checkpoint {
  SPARSE_STREAM_ONLY,
  SPARSE_CHECKPOINT_TAIL,
  SPARSE_CHECKPOINT_INTERLEAVED
};

typedef struct upgrade_history {
  lc_pouch *pouch;
  ps_namespace *ns;
  lc_index_seq ack;
  unsigned int versions;
  unsigned int expected;
  enum sparse_checkpoint checkpoint;
} upgrade_history;

static const char checkpoint_history_key[] = "checkpoint-history-key";
static const char following_history_key[] = "following-history-key";
static const unsigned char history_metadata[] = "{\"phase\":\"checkpoint\"}";

static int verify_history_value(void *arg, uint64_t id,
                                const lc_pouch_state_entry *entry,
                                lc_error *e) {
  upgrade_history *history = arg;
  ps_namespace_window *window = NULL;
  lc_sink *sink = NULL;
  const void *bytes;
  size_t size;
  unsigned int kind, ordinal, bit;
  int checkpoint_metadata = 0;
  char expected_body;
  uint64_t source;
  (void)id;
  if (!entry->key || !entry->found ||
      (strcmp(entry->key, key) &&
       (history->checkpoint != SPARSE_CHECKPOINT_INTERLEAVED ||
        (strcmp(entry->key, checkpoint_history_key) &&
         strcmp(entry->key, following_history_key)))))
    return LC_OK;
  require(entry->index_seq > history->ack &&
              entry->index_seq <= history->ack + history->expected,
          "Unexpected history record after upgrade");
  ordinal = (unsigned int)(entry->index_seq - history->ack);
  bit = 1U << ordinal;
  if (history->checkpoint && !(history->versions & bit))
    require(history->versions == bit - 2,
            "Upgrade changed the order of pending history");
  expected_body = (char)('w' + ordinal);
  if (history->checkpoint == SPARSE_CHECKPOINT_TAIL && ordinal == 3) {
    checkpoint_metadata = 1;
    expected_body = 'y';
  } else if (history->checkpoint == SPARSE_CHECKPOINT_INTERLEAVED) {
    static const char *const keys[] = {key,
                                       key,
                                       checkpoint_history_key,
                                       checkpoint_history_key,
                                       key,
                                       following_history_key};
    require(!strcmp(entry->key, keys[ordinal - 1]),
            "Upgrade changed the key for a pending sequence");
    checkpoint_metadata = ordinal == 4 || ordinal == 5;
    expected_body = "xyqqyz"[ordinal - 1];
  }
  if (checkpoint_metadata)
    require(entry->metadata_length == sizeof(history_metadata) - 1 &&
                !memcmp(entry->metadata, history_metadata,
                        sizeof(history_metadata) - 1),
            "Upgrade lost the checkpoint-only metadata");
  require(ps_namespace_parse_source_leaf(entry->payload_span.container_leaf,
                                         &kind, &source),
          "Invalid migrated history body source");
  check(ps_namespace_read_open(history->ns, kind, source,
                               entry->payload_span.payload_offset,
                               entry->cipher_bytes, &window, e),
        e);
  check(lc_sink_to_memory(&sink, e), e);
  check(lc_pouch_state_record_backup_body(
            &history->pouch->allocator, history->pouch->crypto, "lagging",
            ps_namespace_read_input(window), entry, sink, e),
        e);
  check(lc_sink_memory_bytes(sink, &bytes, &size, e), e);
  require(size == 1 && *(const char *)bytes == expected_body,
          "Pinned historical value changed during upgrade");
  history->versions |= bit;
  lc_sink_close(sink);
  ps_namespace_read_close(window);
  return LC_OK;
}

static void upgrade_compacted_store(const char *endpoint, const char *store,
                                    const char *crypto_key, int checkpoint,
                                    lc_error *e) {
  static const char *const names[] = {"unpinned", "caught-up", "lagging"};
  static const unsigned char metadata[] = "retained metadata";
  const size_t old_size = 256 * 1024;
  ps_pouch_state_options options = {0};
  lc_pouch_state_write_options update = {0};
  lc_history_consumer_position positions[2], position;
  lc_client_handle *runtime = NULL;
  ps_namespace_view *view = NULL;
  upgrade_history history = {.expected = 2};
  lc_client *client;
  lc_pouch *pouch = NULL;
  unsigned char current[4096], *old = malloc(old_size);
  size_t i;
  require(old != NULL, "Cannot allocate history fixture");
  memset(old, 'a', old_size);
  memset(current, 'b', sizeof(current));
  options.grow_on_write = options.defer_workers = 1;
  options.logical.crypto_key = crypto_key;
  options.logical.background_compaction_enabled_set = 1;
  options.logical.query_indexing_enabled_set = 1;
  options.logical.durable_sync = 1;
  options.logical.segment_target_bytes = 65536;
  options.logical.compression = "none";
  check(ps_pouch_state_open(store, 1, NULL, &options, &pouch, e), e);
  for (i = 0; i < sizeof(names) / sizeof(names[0]); ++i)
    write_history_value(pouch, names[i], old, old_size, e);
  lc_pouch_close(pouch);
  free(old);

  options.logical.compression = "zlib";
  check(ps_pouch_state_open(store, 0, NULL, &options, &pouch, e), e);
  update.has_metadata = 1;
  update.metadata = metadata;
  update.metadata_length = sizeof(metadata) - 1;
  for (i = 0; i < sizeof(names) / sizeof(names[0]); ++i) {
    lc_pouch_state_write_result result = {0};
    ps_pouch_compaction_result compact = {0};
    check(lc_pouch_state_update_metadata(pouch, names[i], key, &update, &result,
                                         e),
          e);
    lc_pouch_state_write_result_cleanup(&pouch->allocator, &result);
    write_history_value(pouch, names[i], current, sizeof(current), e);
    check(ps_pouch_state_compact(pouch, names[i], &compact, e), e);
    require(compact.reclaimed_sources > 0, "Compaction reclaimed no sources");
  }
  lc_pouch_close(pouch);

  client = open_store(endpoint, crypto_key, 2, 0, e);
  for (i = 0; i < 2; ++i) {
    lc_history_consumer *consumer = history_consumer(
        client, names[i + 1], LC_HISTORY_CONSUMER_START_AT_CURRENT, e);
    check(lc_history_consumer_get_position(consumer, &positions[i], e), e);
    require(positions[i].acknowledged_index_seq ==
                positions[i].current_index_seq,
            "History consumer did not start at the current sequence");
    lc_history_consumer_close(consumer);
  }
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  write_history_value(runtime->pouch, "lagging", "x", 1, e);
  write_history_value(runtime->pouch, "lagging", "y", 1, e);
  if (checkpoint) {
    ps_namespace *pending = NULL;
    check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch),
                                    "lagging", 0, &pending, e),
          e);
    check(ps_namespace_checkpoint_flush(pending, e), e);
    ps_namespace_release(pending);
  }
  lc_client_handle_release(runtime);
  client->close(client);

  client = open_store(endpoint, crypto_key, 0, 0, e);
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  for (i = 0; i < 2; ++i) {
    lc_history_consumer *consumer;
    lc_pouch_state_read_result value = {0};
    unsigned char bytes[sizeof(current)];
    check(lc_pouch_state_read(runtime->pouch, names[i], key, &value, e), e);
    require(value.found && value.bytes == sizeof(current) && value.body,
            "Current value was lost in compacted store upgrade");
    require(lc_source_read(value.body, bytes, sizeof(bytes), e) ==
                    sizeof(bytes) &&
                !memcmp(bytes, current, sizeof(bytes)),
            "Current body changed in compacted store upgrade");
    lc_pouch_state_read_result_cleanup(&runtime->allocator, &value);
    consumer = history_consumer(client, names[i + 1], 0, e);
    check(lc_history_consumer_get_position(consumer, &position, e), e);
    require(position.acknowledged_index_seq ==
                    positions[i].acknowledged_index_seq &&
                position.current_index_seq ==
                    positions[i].current_index_seq + 2 * i,
            "History position changed during upgrade");
    lc_history_consumer_close(consumer);
  }
  history.pouch = runtime->pouch;
  history.ack = positions[1].acknowledged_index_seq;
  check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch),
                                  "lagging", 0, &history.ns, e),
        e);
  check(ps_namespace_history_view_open(history.ns, history.ack, &view, e), e);
  check(ps_namespace_view_visit(view, 0, verify_history_value, &history, e), e);
  require(history.versions == 6, "Upgrade lost pending history versions");
  ps_namespace_view_close(view);
  ps_namespace_release(history.ns);
  lc_client_handle_release(runtime);
  client->close(client);
}

typedef struct migration_rescan {
  lc_index_seq baseline;
  char expected;
  int found;
} migration_rescan;

static int visit_migration_rescan(void *arg,
                                  const lc_history_snapshot_entry *row,
                                  lc_error *e) {
  migration_rescan *rescan = arg;
  char byte;
  if (!strcmp(row->key, key)) {
    require(row->body && lc_source_read(row->body, &byte, 1, e) == 1 &&
                byte == rescan->expected,
            "Migration rescan lost the latest body");
    rescan->found = 1;
  }
  return LC_OK;
}

static int migration_rescan_callback(void *arg, const char *name,
                                     lc_index_seq seq,
                                     lc_history_snapshot *snapshot,
                                     lc_error *e) {
  migration_rescan *rescan = arg;
  require(!strcmp(name, "lagging"), "Unexpected migration rescan namespace");
  rescan->baseline = seq;
  return lc_history_snapshot_visit(snapshot, visit_migration_rescan, rescan, e);
}

static lc_client *
require_history_upgrade_rescan(const char *endpoint, const char *store,
                               const char *crypto_key, char expected,
                               const char *archive, lc_error *e) {
  lc_client_config open;
  pslog_config logging;
  lc_client_handle *runtime = NULL;
  lc_client *client;
  lc_history_consumer *consumer = NULL;
  lc_history_consumer_config config;
  lc_history_consumer_position position;
  migration_rescan rescan = {.expected = expected};
  struct stat original, current;
  FILE *log;
  char log_path[4096], line[1024];
  int warned = 0,
      length = snprintf(log_path, sizeof(log_path), "%s.log", store);
  require(length > 0 && (size_t)length < sizeof(log_path), "Log path too long");
  log = fopen(log_path, "w+");
  require(log != NULL, "Cannot capture migration warnings");
  pslog_default_config(&logging);
  logging.min_level = PSLOG_LEVEL_WARN;
  logging.output = pslog_output_from_fp(log, 0);
  lc_client_config_init(&open);
  open.endpoints = &endpoint;
  open.endpoint_count = 1;
  open.pouch_crypto_key = crypto_key;
  open.logger = pslog_new(&logging);
  require(open.logger != NULL, "Cannot create migration logger");
  require(stat(store, &original) == 0, "Cannot identify the legacy store");
  check(lc_client_open(&open, &client, e), e);
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  require(ps_space_metadata_sealed(
              ps_root_space(ps_pouch_state_root(runtime->pouch))),
          "Recoverable store must have sealed metadata after migration");
  lc_client_handle_release(runtime);
  client->close(client);
  open.logger->destroy(open.logger);
  require(stat(store, &current) == 0 && original.st_ino != current.st_ino,
          "Migration did not publish the recovered store");
  rewind(log);
  while (fgets(line, sizeof(line), log)) {
    if (strstr(line, "migration.history_rescan_required") &&
        strstr(line, "lagging"))
      warned = 1;
  }
  require(warned && fclose(log) == 0,
          "Migration did not warn about lost history");

  client = open_store(endpoint, crypto_key, 0, 0, e);
  consumer = history_consumer(client, "lagging",
                              LC_HISTORY_CONSUMER_START_AT_CURRENT, e);
  require(lc_history_consumer_get_position(consumer, &position, e) ==
                  LC_ERR_INVALID &&
              e->server_code &&
              !strcmp(e->server_code, "pouch_history_rescan_required"),
          "Reopening an invalidated consumer must require rescan");
  lc_error_cleanup(e);
  require(lc_history_consumer_advance(consumer, 0, &position, e) ==
                  LC_ERR_INVALID &&
              e->server_code &&
              !strcmp(e->server_code, "pouch_history_rescan_required"),
          "An advance must not bypass migration rescan");
  lc_error_cleanup(e);
  lc_history_consumer_close(consumer);
  if (archive)
    check(lc_client_pouch_backup(client, archive, NULL, e), e);
  lc_history_consumer_config_init(&config);
  config.ns = "lagging";
  config.consumer_id = "upgrade-consumer";
  check(lc_client_new_history_consumer_with_rescan(
            client, &config, migration_rescan_callback, &rescan, &consumer, e),
        e);
  check(lc_history_consumer_get_position(consumer, &position, e), e);
  require(rescan.found && rescan.baseline &&
              position.acknowledged_index_seq == rescan.baseline &&
              position.current_index_seq == rescan.baseline,
          "Successful rescan must acknowledge the snapshot baseline");
  lc_history_consumer_close(consumer);
  return client;
}

static lc_client *open_history_store(const char *endpoint, const char *secret,
                                     int durable, int shared, lc_error *e) {
  lc_pouch_settings settings;
  lc_client_config config;
  lc_client *client = NULL;
  lc_pouch_settings_init(&settings);
  settings.set_mask = LC_POUCH_SETTING_DURABLE_SYNC |
                      LC_POUCH_SETTING_SINGLE_WRITER |
                      LC_POUCH_SETTING_BACKGROUND_COMPACTION;
  settings.durable_sync = durable;
  settings.single_writer = !shared;
  settings.background_compaction_enabled = 0;
  lc_client_config_init(&config);
  config.pouch_settings = &settings;
  config.endpoints = &endpoint;
  config.endpoint_count = 1;
  config.pouch_crypto_key = secret;
  check(lc_client_open(&config, &client, e), e);
  return client;
}

static const unsigned char pending_metadata[][12] = {"{\"phase\":1}",
                                                     "{\"phase\":2}"};

static void update_pinned_metadata(lc_pouch *pouch, unsigned int revision,
                                   lc_index_seq sequence, lc_error *e) {
  lc_pouch_state_write_options update = {0};
  lc_pouch_state_write_result write = {0};
  update.has_metadata = 1;
  update.metadata = pending_metadata[revision];
  update.metadata_length = sizeof(pending_metadata[0]) - 1;
  check(
      lc_pouch_state_update_metadata(pouch, "lagging", key, &update, &write, e),
      e);
  require(write.index_seq == sequence, "Metadata write changed the sequence");
  lc_pouch_state_write_result_cleanup(&pouch->allocator, &write);
}

typedef struct pinned_metadata_history {
  lc_pouch *pouch;
  ps_namespace *bound;
  unsigned int seen;
} pinned_metadata_history;

static int visit_pinned_metadata(void *arg, uint64_t id,
                                 const lc_pouch_state_entry *entry,
                                 lc_error *e) {
  pinned_metadata_history *history = arg;
  ps_namespace_window *window = NULL;
  lc_sink *sink = NULL;
  const void *bytes;
  size_t size;
  unsigned int kind, index;
  uint64_t source;
  (void)id;
  if (!entry->key || strcmp(entry->key, key) || entry->index_seq <= 1)
    return LC_OK;
  require(entry->index_seq <= 4, "Unexpected pending sequence");
  index = (unsigned int)entry->index_seq;
  if (index == 4) {
    require(!entry->found, "History lost the deletion");
  } else {
    require(entry->found &&
                entry->metadata_length == sizeof(pending_metadata[0]) - 1 &&
                !memcmp(entry->metadata, pending_metadata[index - 2],
                        entry->metadata_length),
            "History lost a distinct pending metadata revision");
    require(ps_namespace_parse_source_leaf(entry->payload_span.container_leaf,
                                           &kind, &source),
            "History lost the metadata revision's body reference");
    check(ps_namespace_read_open(history->bound, kind, source,
                                 entry->payload_span.payload_offset,
                                 entry->cipher_bytes, &window, e),
          e);
    check(lc_sink_to_memory(&sink, e), e);
    check(lc_pouch_state_record_backup_body(
              &history->pouch->allocator, history->pouch->crypto, "lagging",
              ps_namespace_read_input(window), entry, sink, e),
          e);
    check(lc_sink_memory_bytes(sink, &bytes, &size, e), e);
    require(size == 1 && *(const char *)bytes == 'x',
            "History changed the metadata revision's body");
    lc_sink_close(sink);
    ps_namespace_read_close(window);
  }
  history->seen |= 1U << index;
  return LC_OK;
}

static void verify_pinned_metadata(lc_client *client, lc_error *e) {
  lc_client_handle *runtime = NULL;
  lc_history_consumer *consumer = history_consumer(client, "lagging", 0, e);
  lc_history_consumer_position position;
  pinned_metadata_history history = {0};
  ps_namespace_view *view = NULL;
  check(lc_history_consumer_get_position(consumer, &position, e), e);
  require(position.acknowledged_index_seq == 1 &&
              position.current_index_seq == 4,
          "Backup or reopen changed the history consumer position");
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  history.pouch = runtime->pouch;
  check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch),
                                  "lagging", 0, &history.bound, e),
        e);
  check(ps_namespace_history_view_open(history.bound, 1, &view, e), e);
  check(ps_namespace_view_visit(view, 1, visit_pinned_metadata, &history, e),
        e);
  require(history.seen == 28,
          "History must include both updates and the deletion");
  ps_namespace_view_close(view);
  ps_namespace_release(history.bound);
  lc_client_handle_release(runtime);
  lc_history_consumer_close(consumer);
}

static void preserve_pinned_metadata(const char *endpoint, const char *store,
                                     const char *secret, int shared, int rotate,
                                     lc_error *e) {
  lc_client *writer = open_history_store(endpoint, secret, !rotate, shared, e);
  lc_client *registrar = writer;
  lc_client_handle *runtime = NULL;
  lc_history_consumer *consumer;
  lc_pouch_state_write_result write = {0};
  ps_namespace *bound = NULL;
  ps_namespace_status status;
  char archive[4096], restored[4120];
  int length;
  length = snprintf(archive, sizeof(archive), "%s.archive", store);
  require(length > 0 && (size_t)length < sizeof(archive),
          "Archive path too long");
  length = snprintf(restored, sizeof(restored), "%s.restored", endpoint);
  require(length > 0 && (size_t)length < sizeof(restored),
          "Restore path too long");
  check(lc_client_pin_current((lc_client_handle *)writer, &runtime, e), e);
  write_history_value(runtime->pouch, "lagging", "x", 1, e);
  if (shared)
    registrar = open_history_store(endpoint, secret, 1, 1, e);
  consumer = history_consumer(registrar, "lagging", 1, e);
  if (rotate)
    runtime->pouch->segment_target_bytes = 1;
  update_pinned_metadata(runtime->pouch, 0, 2, e);
  update_pinned_metadata(runtime->pouch, 1, 3, e);
  check(lc_pouch_state_delete(runtime->pouch, "lagging", key, NULL, &write, e),
        e);
  require(write.index_seq == 4, "Deletion changed the pending sequence");
  lc_pouch_state_write_result_cleanup(&runtime->allocator, &write);
  if (rotate) {
    ps_pouch_compaction_result result = {0};
    check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch),
                                    "lagging", 0, &bound, e),
          e);
    check(ps_namespace_status_get(bound, &status, e), e);
    require(status.bound_segments == 4,
            "Pinned updates and deletion must survive rollover");
    ps_namespace_release(bound);
    check(ps_pouch_state_compact(runtime->pouch, "lagging", &result, e), e);
  }
  check(lc_client_pouch_backup(writer, archive, NULL, e), e);
  lc_history_consumer_close(consumer);
  lc_client_handle_release(runtime);
  if (shared)
    registrar->close(registrar);
  writer->close(writer);

  writer = open_history_store(endpoint, secret, !rotate, shared, e);
  verify_pinned_metadata(writer, e);
  if (!rotate && !shared) {
    ps_namespace_status before;
    consumer = history_consumer(writer, "lagging", 0, e);
    check(lc_history_consumer_unregister(consumer, e), e);
    lc_history_consumer_close(consumer);
    check(lc_client_pin_current((lc_client_handle *)writer, &runtime, e), e);
    write_history_value(runtime->pouch, "lagging", "x", 1, e);
    check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch),
                                    "lagging", 0, &bound, e),
          e);
    check(ps_namespace_status_get(bound, &before, e), e);
    update_pinned_metadata(runtime->pouch, 0, 6, e);
    check(ps_namespace_status_get(bound, &status, e), e);
    require(status.active_segment == before.active_segment &&
                status.tail == before.tail,
            "Removing the last pin must re-enable checkpoint-only metadata");
    ps_namespace_release(bound);
    lc_client_handle_release(runtime);
  }
  writer->close(writer);
  writer = open_history_store(restored, secret, 1, 0, e);
  check(lc_client_pouch_restore(writer, archive, NULL, NULL, e), e);
  verify_pinned_metadata(writer, e);
  writer->close(writer);
}

static void verify_intact_history(lc_client *client, lc_index_seq acknowledged,
                                  lc_index_seq current, lc_error *e) {
  static const unsigned char metadata[] = "{\"phase\":2}";
  lc_client_handle *runtime = NULL;
  lc_pouch_state_read_result value = {0};
  lc_history_consumer *consumer = history_consumer(client, "lagging", 0, e);
  lc_history_consumer_position position;
  char byte;
  check(lc_history_consumer_get_position(consumer, &position, e), e);
  require(position.acknowledged_index_seq == acknowledged &&
              position.current_index_seq == current,
          "Upgrade or restore changed the saved history position");
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  check(lc_pouch_state_read(runtime->pouch, "lagging", key, &value, e), e);
  require(value.found && value.index_seq == 3 &&
              value.metadata_length == sizeof(metadata) - 1 &&
              !memcmp(value.metadata, metadata, sizeof(metadata) - 1) &&
              value.body && lc_source_read(value.body, &byte, 1, e) == 1 &&
              byte == 'x',
          "Upgrade or restore lost the checkpoint-only state");
  lc_pouch_state_read_result_cleanup(&runtime->allocator, &value);
  lc_client_handle_release(runtime);
  lc_history_consumer_close(consumer);
}

static void seed_intact_checkpoint_gap(lc_client *client, int ack_latest,
                                       int later_record, lc_error *e) {
  static const unsigned char updates[][12] = {"{\"phase\":1}", "{\"phase\":2}"};
  lc_client_handle *runtime = NULL;
  lc_history_consumer *consumer;
  ps_namespace *bound = NULL;
  ps_namespace_status before, after;
  lc_pouch_state_write_options update = {0};
  int i;
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  write_history_value(runtime->pouch, "lagging", "x", 1, e);
  check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch),
                                  "lagging", 0, &bound, e),
        e);
  check(ps_namespace_status_get(bound, &before, e), e);
  update.has_metadata = 1;
  update.metadata_length = sizeof(updates[0]) - 1;
  for (i = 0; i < 2; ++i) {
    lc_pouch_state_write_result write = {0};
    update.metadata = updates[i];
    check(lc_pouch_state_update_metadata(runtime->pouch, "lagging", key,
                                         &update, &write, e),
          e);
    check(ps_namespace_status_get(bound, &after, e), e);
    require(after.active_segment == before.active_segment &&
                after.tail == before.tail && after.bound_segments == 1 &&
                write.index_seq == (lc_pouch_generation)(2 + i),
            "Fixture must replace checkpoint metadata without an append");
    lc_pouch_state_write_result_cleanup(&runtime->allocator, &write);
  }
  consumer = history_consumer(client, "lagging", ack_latest ? 2 : 1, e);
  if (later_record)
    write_history_key(runtime->pouch, "lagging", following_history_key, "z", 1,
                      e);
  lc_history_consumer_close(consumer);
  ps_namespace_release(bound);
  lc_client_handle_release(runtime);
}

static void upgrade_intact_history(const char *endpoint, const char *store,
                                   const char *crypto_key, int ack_latest,
                                   int later_record, lc_error *e) {
  lc_client *client = open_store_with_sync(endpoint, crypto_key, 2, 1, 1, e);
  lc_client_handle *runtime = NULL;
  lc_history_consumer *unaffected = NULL;
  lc_history_consumer_position position;
  char archive[4096], restored[4120];
  struct stat info;
  int length = snprintf(archive, sizeof(archive), "%s.archive", store);
  require(length > 0 && (size_t)length < sizeof(archive),
          "Archive path too long");
  seed_intact_checkpoint_gap(client, ack_latest, later_record, e);
  if (ack_latest) {
    check(lc_client_pouch_backup(client, archive, NULL, e), e);
  } else {
    unaffected = history_consumer(client, "unaffected", 0, e);
    check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
    write_history_value(runtime->pouch, "unaffected", "u", 1, e);
    lc_client_handle_release(runtime);
    lc_history_consumer_close(unaffected);
    require(lc_client_pouch_backup(client, archive, NULL, e) ==
                    LC_ERR_PROTOCOL &&
                e->server_code &&
                !strcmp(e->server_code, "pouch_history_unavailable"),
            "Backup published incomplete pending history");
    lc_error_cleanup(e);
    require(stat(archive, &info) == -1 && errno == ENOENT,
            "Backup left an archive with incomplete history");
  }
  client->close(client);
  if (!ack_latest) {
    client = require_history_upgrade_rescan(endpoint, store, crypto_key, 'x',
                                            archive, e);
    verify_intact_history(client, later_record ? 4 : 3, later_record ? 4 : 3,
                          e);
    unaffected = history_consumer(client, "unaffected", 0, e);
    check(lc_history_consumer_get_position(unaffected, &position, e), e);
    require(position.acknowledged_index_seq == 0 &&
                position.current_index_seq == 1,
            "Migration changed a consumer with complete history");
    lc_history_consumer_close(unaffected);
    client->close(client);
    require(unlink(archive) == 0, "Cannot remove fixture archive");
    return;
  }
  client = open_store(endpoint, crypto_key, 0, 0, e);
  verify_intact_history(client, 2, 3, e);
  client->close(client);
  length = snprintf(restored, sizeof(restored), "%s.restored", endpoint);
  require(length > 0 && (size_t)length < sizeof(restored),
          "Restore path too long");
  client = open_store(restored, crypto_key, 0, 1, e);
  check(lc_client_pouch_restore(client, archive, NULL, NULL, e), e);
  verify_intact_history(client, 2, 3, e);
  require(unlink(archive) == 0, "Cannot remove fixture archive");
  check(lc_client_pouch_backup(client, archive, NULL, e), e);
  client->close(client);
}

static void merge_intact_checkpoint_gap(const char *endpoint, const char *store,
                                        lc_error *e) {
  lc_client *target = open_history_store(endpoint, NULL, 1, 0, e);
  lc_client *source;
  lc_client_handle *runtime = NULL;
  lc_history_consumer *consumer;
  lc_history_consumer_position position;
  lc_pouch_state_read_result value = {0};
  char from[4120], archive[4096];
  int length = snprintf(from, sizeof(from), "%s.source", endpoint);
  require(length > 0 && (size_t)length < sizeof(from), "Source path too long");
  length = snprintf(archive, sizeof(archive), "%s.archive", store);
  require(length > 0 && (size_t)length < sizeof(archive),
          "Archive path too long");
  seed_intact_checkpoint_gap(target, 0, 0, e);
  consumer = history_consumer(target, "lagging", 1, e);
  source = open_store(from, NULL, 0, 1, e);
  check(lc_client_pin_current((lc_client_handle *)source, &runtime, e), e);
  write_history_value(runtime->pouch, "other", "x", 1, e);
  check(lc_client_pouch_backup(source, archive, NULL, e), e);
  require(lc_client_pouch_restore(target, archive, NULL, NULL, e) ==
                  LC_ERR_PROTOCOL &&
              e->server_code &&
              !strcmp(e->server_code, "pouch_history_unavailable"),
          "Merge must preserve pending history in untouched namespaces");
  lc_error_cleanup(e);
  verify_intact_history(target, 1, 3, e);

  write_history_key(runtime->pouch, "lagging", following_history_key, "z", 1,
                    e);
  lc_client_handle_release(runtime);
  require(unlink(archive) == 0, "Cannot remove fixture archive");
  check(lc_client_pouch_backup(source, archive, NULL, e), e);
  source->close(source);
  check(lc_client_pouch_restore(target, archive, NULL, NULL, e), e);
  require(lc_history_consumer_get_position(consumer, &position, e) != LC_OK &&
              e->server_code &&
              !strcmp(e->server_code, "pouch_history_rescan_required"),
          "Merging a namespace with a gap must require a rescan");
  lc_error_cleanup(e);
  lc_history_consumer_close(consumer);
  consumer = history_consumer(target, "lagging",
                              LC_HISTORY_CONSUMER_START_AT_CURRENT, e);
  check(lc_history_consumer_get_position(consumer, &position, e), e);
  require(position.current_index_seq == 4 &&
              position.acknowledged_index_seq == position.current_index_seq,
          "Rescan must start from the merged history position");
  lc_history_consumer_close(consumer);
  verify_intact_history(target, 4, 4, e);
  check(lc_client_pin_current((lc_client_handle *)target, &runtime, e), e);
  check(lc_pouch_state_read(runtime->pouch, "lagging", following_history_key,
                            &value, e),
        e);
  require(value.found && value.index_seq == 4,
          "Merge must publish the imported revision after the destination cut");
  lc_pouch_state_read_result_cleanup(&runtime->allocator, &value);
  lc_client_handle_release(runtime);
  target->close(target);
}

static void expect_catalog_binding(ps_space *space, uint64_t owner,
                                   unsigned int kind, const char *name,
                                   size_t size, const ps_catalog_info *expected,
                                   const void *value, size_t length,
                                   lc_error *e) {
  ps_catalog_view *view = NULL;
  ps_catalog_info actual;
  check(ps_catalog_get(space, owner, kind, name, size, &view, e), e);
  require(view != NULL, "Catalog name was lost");
  check(ps_catalog_view_info(view, &actual, e), e);
  require(actual.id == expected->id &&
              actual.revision.incarnation == expected->revision.incarnation &&
              actual.stream.owner == expected->stream.owner &&
              actual.stream.key == expected->stream.key &&
              actual.stream.kind == expected->stream.kind &&
              actual.target.incarnation == expected->target.incarnation,
          "Catalog binding changed during recovery");
  if (value) {
    const unsigned char *stored;
    size_t count;
    check(ps_catalog_view_marker(view, &stored, &count, e), e);
    require(count == length && (!length || !memcmp(stored, value, length)),
            "Catalog marker bytes changed during recovery");
  }
  ps_catalog_view_close(view);
}

static void verify_catalog_limits(const char *store, const char *crypto_key,
                                  int shared, lc_error *e) {
  static const size_t sizes[] = {PS_CATALOG_NAME_MAX - 29,
                                 PS_CATALOG_NAME_MAX - 28,
                                 PS_CATALOG_NAME_MAX - 27, PS_CATALOG_NAME_MAX};
  const size_t marker_length = PS_CATALOG_NAME_MAX - PS_CATALOG_MARKER_MAX;
  lc_pouch_crypto_open_options crypto_options = {.key_string = crypto_key};
  ps_options options = {0};
  lc_pouch_crypto *crypto = NULL;
  ps_space *writer = NULL, *peer = NULL;
  ps_stream *stream = NULL;
  ps_stream_info stream_info;
  ps_catalog_info namespaces[sizeof(sizes) / sizeof(*sizes)], marker, binding;
  ps_catalog_info empty, empty_marker;
  ps_key target = {91, 13, PS_STREAM};
  ps_stats stats;
  char *name = malloc(PS_CATALOG_NAME_MAX + 1);
  unsigned char *value = malloc(PS_CATALOG_MARKER_MAX);
  size_t i;
  require(name && value, "Cannot allocate catalog boundary fixture");
  memset(name, 'n', PS_CATALOG_NAME_MAX + 1);
  memset(value, 0x7d, PS_CATALOG_MARKER_MAX);
  value[0] = 0;
  check(lc_pouch_crypto_open(NULL, &crypto_options, &crypto, NULL, e), e);
  options.metadata_crypto = crypto;
  options.shared = shared;
  check(ps_open(store, 1, &options, &writer, e), e);
  if (shared)
    check(ps_open(store, 0, &options, &peer, e), e);
  require(ps_catalog_create_namespace(writer, name, PS_CATALOG_NAME_MAX + 1,
                                      &binding, e) == LC_ERR_INVALID,
          "Catalog accepted an oversized namespace");
  lc_error_cleanup(e);
  check(ps_catalog_create_namespace(writer, "", 0, &empty, e), e);
  if (peer)
    expect_catalog_binding(peer, 0, PS_CATALOG_NAMESPACE, "", 0, &empty, NULL,
                           0, e);
  for (i = 0; i < sizeof(sizes) / sizeof(*sizes); ++i) {
    check(
        ps_catalog_create_namespace(writer, name, sizes[i], &namespaces[i], e),
        e);
    if (peer)
      expect_catalog_binding(peer, 0, PS_CATALOG_NAMESPACE, name, sizes[i],
                             &namespaces[i], NULL, 0, e);
  }
  check(ps_catalog_put_marker(writer, NULL, namespaces[0].id, name,
                              marker_length, NULL, value, PS_CATALOG_MARKER_MAX,
                              &marker, e),
        e);
  if (peer)
    expect_catalog_binding(peer, namespaces[0].id, PS_CATALOG_MARKER, name,
                           marker_length, &marker, value, PS_CATALOG_MARKER_MAX,
                           e);
  check(ps_catalog_put_marker(writer, NULL, namespaces[0].id, "empty", 5, NULL,
                              NULL, 0, &empty_marker, e),
        e);
  if (peer)
    expect_catalog_binding(peer, namespaces[0].id, PS_CATALOG_MARKER, "empty",
                           5, &empty_marker, value, 0, e);
  require(ps_catalog_put_marker(
              writer, NULL, namespaces[0].id, name, marker_length + 1, NULL,
              value, PS_CATALOG_MARKER_MAX, &binding, e) == LC_ERR_INVALID,
          "Catalog accepted an oversized marker");
  lc_error_cleanup(e);
  check(ps_stream_open(writer, NULL, target, 1, NULL, NULL, NULL, &stream, e),
        e);
  check(ps_stream_status(stream, &stream_info, e), e);
  check(ps_catalog_put(writer, NULL, namespaces[0].id, PS_CATALOG_COLLECTION,
                       name, PS_CATALOG_NAME_MAX, NULL, target,
                       &stream_info.ref, &binding, e),
        e);
  check(ps_status(writer, &stats, e), e);
  require(stats.journal_bytes == PS_JOURNAL, "Fixture must fill the journal");
  if (peer) {
    expect_catalog_binding(peer, namespaces[0].id, PS_CATALOG_COLLECTION, name,
                           PS_CATALOG_NAME_MAX, &binding, NULL, 0, e);
    check(ps_close(peer, e), e);
  }
  check(ps_stream_close(stream, e), e);
  check(ps_close(writer, e), e);
  check(ps_open(store, 0, &options, &writer, e), e);
  expect_catalog_binding(writer, 0, PS_CATALOG_NAMESPACE, "", 0, &empty, NULL,
                         0, e);
  for (i = 0; i < sizeof(sizes) / sizeof(*sizes); ++i)
    expect_catalog_binding(writer, 0, PS_CATALOG_NAMESPACE, name, sizes[i],
                           &namespaces[i], NULL, 0, e);
  expect_catalog_binding(writer, namespaces[0].id, PS_CATALOG_MARKER, name,
                         marker_length, &marker, value, PS_CATALOG_MARKER_MAX,
                         e);
  expect_catalog_binding(writer, namespaces[0].id, PS_CATALOG_MARKER, "empty",
                         5, &empty_marker, value, 0, e);
  expect_catalog_binding(writer, namespaces[0].id, PS_CATALOG_COLLECTION, name,
                         PS_CATALOG_NAME_MAX, &binding, NULL, 0, e);
  check(ps_catalog_remove(writer, namespaces[0].id, PS_CATALOG_COLLECTION, name,
                          PS_CATALOG_NAME_MAX, &binding.revision, e),
        e);
  check(ps_checkpoint(writer, e), e);
  check(ps_close(writer, e), e);
  check(ps_open(store, 0, &options, &writer, e), e);
  {
    ps_catalog_view *removed = NULL;
    check(ps_catalog_get(writer, namespaces[0].id, PS_CATALOG_COLLECTION, name,
                         PS_CATALOG_NAME_MAX, &removed, e),
          e);
    require(!removed, "Removed boundary binding survived checkpoint");
  }
  expect_catalog_binding(writer, namespaces[0].id, PS_CATALOG_MARKER, name,
                         marker_length, &marker, value, PS_CATALOG_MARKER_MAX,
                         e);
  check(ps_close(writer, e), e);
  lc_pouch_crypto_close(crypto);
  free(value);
  free(name);
}

static void upgrade_catalog_max(const char *endpoint, const char *crypto_key,
                                lc_error *e) {
  static const char marker_name[] = "boundary-marker";
  static const unsigned char marker_value[] = {7, 0, 9};
  lc_client *client = open_store(endpoint, crypto_key, 2, 1, e);
  lc_client_handle *runtime = NULL;
  ps_namespace *bound = NULL;
  ps_catalog_view *view = NULL;
  ps_catalog_info owner_info, marker;
  ps_space *space;
  const unsigned char *stored;
  size_t count;
  char *name = malloc(PS_CATALOG_NAME_MAX + 1);
  require(name != NULL, "Cannot allocate legacy namespace name");
  memset(name, 'n', PS_CATALOG_NAME_MAX);
  name[PS_CATALOG_NAME_MAX] = 0;
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch), name, 1,
                                  &bound, e),
        e);
  ps_namespace_release(bound);
  space = ps_root_space(ps_pouch_state_root(runtime->pouch));
  check(ps_catalog_get(space, 0, PS_CATALOG_NAMESPACE, name,
                       PS_CATALOG_NAME_MAX, &view, e),
        e);
  require(view != NULL, "Legacy namespace was not created");
  check(ps_catalog_view_info(view, &owner_info, e), e);
  ps_catalog_view_close(view);
  check(ps_catalog_put_marker(space, NULL, owner_info.id, marker_name,
                              sizeof(marker_name) - 1, NULL, marker_value,
                              sizeof(marker_value), &marker, e),
        e);
  lc_client_handle_release(runtime);
  client->close(client);
  client = open_store(endpoint, crypto_key, 0, 0, e);
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  space = ps_root_space(ps_pouch_state_root(runtime->pouch));
  check(ps_catalog_get(space, 0, PS_CATALOG_NAMESPACE, name,
                       PS_CATALOG_NAME_MAX, &view, e),
        e);
  require(view != NULL, "Upgrade lost the maximum-length namespace");
  check(ps_catalog_view_info(view, &owner_info, e), e);
  ps_catalog_view_close(view);
  check(ps_catalog_get(space, owner_info.id, PS_CATALOG_MARKER, marker_name,
                       sizeof(marker_name) - 1, &view, e),
        e);
  require(view != NULL, "Upgrade lost the maximum-length namespace's marker");
  check(ps_catalog_view_marker(view, &stored, &count, e), e);
  require(count == sizeof(marker_value) && !memcmp(stored, marker_value, count),
          "Upgrade changed the maximum-length namespace's marker");
  ps_catalog_view_close(view);
  lc_client_handle_release(runtime);
  client->close(client);
  free(name);
}

static void upgrade_reclaimed_history(const char *endpoint, const char *store,
                                      const char *crypto_key, int missing,
                                      lc_error *e) {
  const size_t size = 256 * 1024;
  upgrade_history history = {.ack = 1, .expected = 2};
  lc_client *client = open_store(endpoint, crypto_key, 2, 1, e);
  lc_client_handle *runtime = NULL;
  lc_history_consumer *consumer;
  lc_history_consumer_position position;
  ps_namespace_view *view = NULL;
  ps_namespace_status status;
  unsigned char *body = malloc(size);
  require(body != NULL, "Cannot allocate reclaimed history fixture");
  memset(body, 'a', size);
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  runtime->pouch->segment_target_bytes = 65536;
  write_history_value(runtime->pouch, "lagging", body, size, e);
  write_history_value(runtime->pouch, "lagging", "x", 1, e);
  free(body);
  check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch),
                                  "lagging", 0, &history.ns, e),
        e);
  check(ps_namespace_reclaim(history.ns, PS_CATALOG_SEGMENT, 1, e), e);
  consumer = history_consumer(client, "lagging", missing ? 0 : history.ack, e);
  write_history_value(runtime->pouch, "lagging", "y", 1, e);
  check(ps_namespace_checkpoint_flush(history.ns, e), e);
  check(ps_namespace_status_get(history.ns, &status, e), e);
  require(status.bound_segments == 1 && status.active_segment == 2 &&
              status.covered_segment == 2 &&
              status.covered_offset == status.tail,
          "Fixture must retire the entire first segment");
  ps_namespace_release(history.ns);
  lc_client_handle_release(runtime);
  lc_history_consumer_close(consumer);
  client->close(client);

  if (missing) {
    client = require_history_upgrade_rescan(endpoint, store, crypto_key, 'y',
                                            NULL, e);
    client->close(client);
    return;
  }
  client = open_store(endpoint, crypto_key, 0, 0, e);
  consumer = history_consumer(client, "lagging", 0, e);
  check(lc_history_consumer_get_position(consumer, &position, e), e);
  require(position.acknowledged_index_seq == history.ack &&
              position.current_index_seq == history.ack + history.expected,
          "Upgrade changed the reclaimed history position");
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  history.pouch = runtime->pouch;
  check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch),
                                  "lagging", 0, &history.ns, e),
        e);
  check(ps_namespace_history_view_open(history.ns, history.ack, &view, e), e);
  check(ps_namespace_view_visit(view, 0, verify_history_value, &history, e), e);
  require(history.versions == 6,
          "Upgrade lost history after acknowledged reclaim");
  ps_namespace_view_close(view);
  ps_namespace_release(history.ns);
  lc_client_handle_release(runtime);
  lc_history_consumer_close(consumer);
  client->close(client);
}

static void drop_sparse_history_cut(lc_pouch *pouch, ps_namespace *bound,
                                    lc_error *e) {
  static const char name[] = PS_NAMESPACE_HISTORY_CUT_MARKER;
  ps_space *space = ps_root_space(ps_pouch_state_root(pouch));
  ps_namespace_info ns_info;
  ps_catalog_info marker;
  ps_catalog_view *view = NULL;
  check(ps_namespace_identity(bound, &ns_info, e), e);
  check(ps_catalog_get(space, ns_info.owner, PS_CATALOG_MARKER, name,
                       sizeof(name) - 1, &view, e),
        e);
  if (view) {
    check(ps_catalog_view_info(view, &marker, e), e);
    ps_catalog_view_close(view);
    check(ps_catalog_remove(space, ns_info.owner, PS_CATALOG_MARKER, name,
                            sizeof(name) - 1, &marker.revision, e),
          e);
  }
}

static void upgrade_stream_history(const char *endpoint, const char *store,
                                   const char *crypto_key, int repack,
                                   int rotate, int missing, int legacy,
                                   enum sparse_checkpoint mode, lc_error *e) {
  const size_t size = 768 * 1024;
  ps_pouch_compaction_result result = {0};
  ps_namespace_status before, compacted, staged;
  lc_history_consumer_position position;
  lc_pouch_generation initial;
  int interleaved = mode == SPARSE_CHECKPOINT_INTERLEAVED;
  upgrade_history history = {.expected = interleaved ? 6 : 2 + rotate + mode,
                             .checkpoint = mode};
  lc_client_handle *runtime = NULL;
  ps_namespace_view *view = NULL;
  lc_client *client = open_store_with_sync(endpoint, crypto_key, 2, 1,
                                           mode != SPARSE_STREAM_ONLY, e);
  lc_history_consumer *consumer;
  unsigned char *body = malloc(size);
  require(body != NULL, "Cannot allocate sparse history fixture");
  memset(body, 'a', size);
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  write_history_value(runtime->pouch, "lagging", body, size, e);
  write_history_value(runtime->pouch, "lagging", "s", 1, e);
  free(body);
  check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch),
                                  "lagging", 0, &history.ns, e),
        e);
  check(ps_namespace_status_get(history.ns, &before, e), e);
  compacted = before;
  if (repack) {
    check(ps_pouch_state_compact(runtime->pouch, "lagging", &result, e), e);
    check(ps_namespace_status_get(history.ns, &compacted, e), e);
    require(compacted.active_segment == before.active_segment &&
                compacted.runs < before.runs && compacted.runs,
            "Fixture must partially repack the active segment");
    if (legacy)
      drop_sparse_history_cut(runtime->pouch, history.ns, e);
  }
  check(lc_pouch_state_index_seq(runtime->pouch, "lagging", &initial, e), e);
  history.ack = missing ? 0 : initial;
  write_history_value(runtime->pouch, "lagging", "x", 1, e);
  write_history_value(runtime->pouch, "lagging", "y", 1, e);
  if (interleaved)
    write_history_key(runtime->pouch, "lagging", checkpoint_history_key, "q", 1,
                      e);
  check(ps_namespace_status_get(history.ns, &staged, e), e);
  require(staged.active_segment == compacted.active_segment &&
              staged.tail > compacted.tail,
          "Pending versions must share the selected segment");
  if (mode != SPARSE_STREAM_ONLY) {
    lc_pouch_state_write_options update = {0};
    int i;
    update.has_metadata = 1;
    update.metadata = history_metadata;
    update.metadata_length = sizeof(history_metadata) - 1;
    for (i = 0; i <= interleaved; ++i) {
      lc_pouch_state_write_result write = {0};
      ps_namespace_status updated;
      const char *state_key = interleaved && !i ? checkpoint_history_key : key;
      check(lc_pouch_state_update_metadata(runtime->pouch, "lagging", state_key,
                                           &update, &write, e),
            e);
      check(ps_namespace_status_get(history.ns, &updated, e), e);
      require(updated.active_segment == staged.active_segment &&
                  updated.tail == staged.tail &&
                  updated.covered_offset == staged.tail &&
                  write.index_seq == initial + 3 + interleaved + i,
              "Fixture must persist the update solely in the checkpoint");
      lc_pouch_state_write_result_cleanup(&runtime->allocator, &write);
    }
    if (interleaved)
      write_history_key(runtime->pouch, "lagging", following_history_key, "z",
                        1, e);
  }
  if (rotate) {
    runtime->pouch->segment_target_bytes = 65536;
    write_history_value(runtime->pouch, "lagging", "z", 1, e);
  }
  /* Create the legacy pin after seeding checkpoint-only history. */
  consumer = history_consumer(client, "lagging", history.ack, e);
  check(ps_namespace_checkpoint_flush(history.ns, e), e);
  check(ps_namespace_status_get(history.ns, &staged, e), e);
  require(staged.active_segment == compacted.active_segment + rotate &&
              staged.covered_offset == staged.tail,
          "Fixture must checkpoint all pending records after compaction");
  ps_namespace_release(history.ns);
  lc_client_handle_release(runtime);
  lc_history_consumer_close(consumer);
  client->close(client);

  if (missing || legacy) {
    client = require_history_upgrade_rescan(endpoint, store, crypto_key,
                                            rotate ? 'z' : 'y', NULL, e);
    client->close(client);
    return;
  }

  client = open_store(endpoint, crypto_key, 0, 0, e);
  consumer = history_consumer(client, "lagging",
                              LC_HISTORY_CONSUMER_START_AT_CURRENT, e);
  check(lc_history_consumer_get_position(consumer, &position, e), e);
  require(position.acknowledged_index_seq == history.ack &&
              position.current_index_seq == history.ack + history.expected,
          "Upgrade changed the sparse history consumer position");
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  history.pouch = runtime->pouch;
  check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch),
                                  "lagging", 0, &history.ns, e),
        e);
  check(ps_namespace_history_view_open(history.ns, history.ack, &view, e), e);
  check(ps_namespace_view_visit(view, 0, verify_history_value, &history, e), e);
  require(history.versions == (2U << history.expected) - 2,
          "Upgrade lost pending versions from the selected segment");
  ps_namespace_view_close(view);
  ps_namespace_release(history.ns);
  lc_client_handle_release(runtime);
  lc_history_consumer_close(consumer);
  client->close(client);
}

enum sparse_backup_mode { SPARSE_BINARY, SPARSE_LEGACY, SPARSE_LEGACY_SLOT };

static void verify_sparse_history(lc_client *client, upgrade_history *history,
                                  lc_error *e) {
  lc_client_handle *runtime = NULL;
  ps_namespace_view *view = NULL;
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  history->pouch = runtime->pouch;
  history->versions = 0;
  check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch),
                                  "lagging", 0, &history->ns, e),
        e);
  check(ps_namespace_history_view_open(history->ns, history->ack, &view, e), e);
  check(ps_namespace_view_visit(view, 0, verify_history_value, history, e), e);
  require(history->versions == (2U << history->expected) - 2,
          "Replay must retain every pending body");
  ps_namespace_view_close(view);
  ps_namespace_release(history->ns);
  lc_client_handle_release(runtime);
}

static void backup_sparse_history(const char *endpoint, const char *store,
                                  enum sparse_backup_mode mode, lc_error *e) {
  const size_t size = 768 * 1024;
  const lc_allocator allocator = {0};
  upgrade_history history = {.ack = 2, .expected = 2};
  lc_history_consumer_position position;
  ps_pouch_compaction_result result = {0};
  ps_namespace_status before, compacted;
  lc_client_handle *runtime = NULL;
  lc_client *client = open_history_store(endpoint, NULL, 0, 0, e);
  lc_history_consumer *consumer;
  lc_pouch_record_io fixture;
  unsigned char *binary = malloc(size);
  char archive[4096], record[4096], restored[4120];
  uint64_t bytes;
  int fd, length;

  require(binary != NULL, "Cannot allocate binary history fixture");
  memset(binary, 'a', size);
  if (mode == SPARSE_BINARY) {
    length = snprintf(record, sizeof(record), "%s.record", store);
    require(length > 0 && (size_t)length < sizeof(record),
            "Record path too long");
    fd = open(record, O_RDWR | O_CREAT | O_EXCL, 0600);
    require(fd >= 0 && !unlink(record), "Cannot create binary record fixture");
    fixture = lc_pouch_record_file_io(fd);
    check(lc_pouch_state_record_write_high_water(&allocator, fixture, 1, 1, e),
          e);
    check(lc_pouch_record_io_tail(fixture, &bytes, e), e);
    require(bytes <= 1024 && pread(fd, binary + size - 1024, (size_t)bytes,
                                   0) == (ssize_t)bytes,
            "Cannot read binary record fixture");
    require(!close(fd), "Cannot close binary record fixture");
  }

  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  write_history_value(runtime->pouch, "lagging", binary, size, e);
  free(binary);
  write_history_value(runtime->pouch, "lagging", "s", 1, e);
  check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch),
                                  "lagging", 0, &history.ns, e),
        e);
  check(ps_namespace_status_get(history.ns, &before, e), e);
  check(ps_pouch_state_compact(runtime->pouch, "lagging", &result, e), e);
  check(ps_namespace_status_get(history.ns, &compacted, e), e);
  require(compacted.active_segment == before.active_segment &&
              compacted.runs < before.runs && compacted.runs,
          "Fixture must partially repack the active segment");
  if (mode != SPARSE_BINARY)
    drop_sparse_history_cut(runtime->pouch, history.ns, e);
  consumer = history_consumer(client, "lagging", history.ack, e);
  write_history_value(runtime->pouch, "lagging", "x", 1, e);
  if (mode == SPARSE_LEGACY_SLOT)
    history.expected = 1;
  else
    write_history_value(runtime->pouch, "lagging", "y", 1, e);
  check(ps_namespace_checkpoint_flush(history.ns, e), e);
  ps_namespace_release(history.ns);
  lc_history_consumer_close(consumer);
  lc_client_handle_release(runtime);
  client->close(client);

  client = open_history_store(endpoint, NULL, 0, 0, e);
  length = snprintf(archive, sizeof(archive), "%s.archive", store);
  require(length > 0 && (size_t)length < sizeof(archive),
          "Archive path too long");
  if (mode == SPARSE_LEGACY) {
    require(lc_client_pouch_backup(client, archive, NULL, e) ==
                    LC_ERR_PROTOCOL &&
                e->server_code &&
                !strcmp(e->server_code, "pouch_history_unavailable") &&
                access(archive, F_OK) != 0,
            "Unverifiable sparse history must leave the archive unpublished");
    lc_error_cleanup(e);
    client->close(client);
    return;
  }
  if (mode == SPARSE_BINARY)
    verify_sparse_history(client, &history, e);
  check(lc_client_pouch_backup(client, archive, NULL, e), e);
  client->close(client);

  length = snprintf(restored, sizeof(restored), "%s.restored", endpoint);
  require(length > 0 && (size_t)length < sizeof(restored),
          "Restore path too long");
  client = open_history_store(restored, NULL, 1, 0, e);
  check(lc_client_pouch_restore(client, archive, NULL, NULL, e), e);
  consumer = history_consumer(client, "lagging", 0, e);
  check(lc_history_consumer_get_position(consumer, &position, e), e);
  require(position.acknowledged_index_seq == history.ack &&
              position.current_index_seq == history.ack + history.expected,
          "Backup and restore must preserve the history position");
  verify_sparse_history(client, &history, e);
  lc_history_consumer_close(consumer);
  client->close(client);
}

enum { HISTORY_VERSIONS = 24, HISTORY_BODY_BYTES = 768 * 1024 };

typedef struct pinned_fixture {
  lc_pouch *pouch;
  ps_namespace *history;
  uint32_t seen;
  int unique;
} pinned_fixture;

typedef struct pinned_body {
  unsigned char expected;
  size_t bytes;
} pinned_body;

static int check_pinned_body(lc_sink *sink, const void *input, size_t count,
                             lc_error *e) {
  pinned_body *body = sink->impl;
  const unsigned char *bytes = input;
  size_t i;
  (void)e;
  for (i = 0; i < count; ++i)
    require(bytes[i] == body->expected, "Upgrade changed a pending body");
  body->bytes += count;
  return 1;
}

static int count_pinned_versions(void *arg, uint64_t id,
                                 const lc_pouch_state_entry *entry,
                                 lc_error *e) {
  pinned_fixture *fixture = arg;
  ps_namespace_window *window = NULL;
  pinned_body body = {0};
  lc_sink sink = {.write = check_pinned_body, .impl = &body};
  unsigned int kind;
  uint64_t source;
  uint32_t bit;
  (void)id;
  if (entry->found && entry->key && !strcmp(entry->key, key)) {
    require(entry->index_seq && entry->index_seq <= HISTORY_VERSIONS &&
                entry->bytes == HISTORY_BODY_BYTES &&
                entry->payload_span.present,
            "Upgrade changed a pending history version");
    bit = UINT32_C(1) << (entry->index_seq - 1);
    require(!fixture->unique || !(fixture->seen & bit),
            "Upgrade copied a pending history version twice");
    require(ps_namespace_parse_source_leaf(entry->payload_span.container_leaf,
                                           &kind, &source),
            "Invalid pinned body source");
    check(ps_namespace_read_open(fixture->history, kind, source,
                                 entry->payload_span.payload_offset,
                                 entry->cipher_bytes, &window, e),
          e);
    body.expected = (unsigned char)entry->index_seq;
    check(lc_pouch_state_record_backup_body(
              &fixture->pouch->allocator, fixture->pouch->crypto, "pinned",
              ps_namespace_read_input(window), entry, &sink, e),
          e);
    require(body.bytes == HISTORY_BODY_BYTES,
            "Upgrade truncated a pending body");
    ps_namespace_read_close(window);
    fixture->seen |= bit;
  }
  return LC_OK;
}

static void require_pinned_versions(lc_pouch *pouch, int checkpoint, int unique,
                                    lc_error *e) {
  pinned_fixture fixture = {.pouch = pouch, .unique = unique};
  ps_namespace_view *view = NULL;
  check(ps_root_namespace_acquire(ps_pouch_state_root(pouch), "pinned", 0,
                                  &fixture.history, e),
        e);
  if (checkpoint)
    check(ps_namespace_checkpoint_flush(fixture.history, e), e);
  check(ps_namespace_history_view_open(fixture.history, 0, &view, e), e);
  check(ps_namespace_view_visit(view, 0, count_pinned_versions, &fixture, e),
        e);
  require(fixture.seen == (UINT32_C(1) << HISTORY_VERSIONS) - 1,
          "Pinned history must retain every pending version");
  ps_namespace_view_close(view);
  ps_namespace_release(fixture.history);
}

static void write_pinned_versions(lc_pouch *pouch, lc_error *e) {
  unsigned char *body = malloc(HISTORY_BODY_BYTES);
  unsigned int version;
  require(body != NULL, "Cannot allocate pinned history fixture");
  for (version = 1; version <= HISTORY_VERSIONS; ++version) {
    memset(body, (int)version, HISTORY_BODY_BYTES);
    write_history_value(pouch, "pinned", body, HISTORY_BODY_BYTES, e);
  }
  free(body);
}

static void upgrade_pinned_store(const char *endpoint, const char *crypto_key,
                                 lc_error *e) {
  lc_client *client = open_store(endpoint, crypto_key, 2, 1, e);
  lc_history_consumer *consumer = history_consumer(client, "pinned", 0, e);
  lc_history_consumer_position position;
  lc_client_handle *runtime = NULL;
  lc_pouch_state_read_result value = {0};
  unsigned char byte;
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  write_pinned_versions(runtime->pouch, e);
  require_pinned_versions(runtime->pouch, 1, 1, e);
  lc_client_handle_release(runtime);
  lc_history_consumer_close(consumer);
  client->close(client);

  client = open_store(endpoint, crypto_key, 0, 0, e);
  consumer = history_consumer(client, "pinned",
                              LC_HISTORY_CONSUMER_START_AT_CURRENT, e);
  check(lc_history_consumer_get_position(consumer, &position, e), e);
  require(position.acknowledged_index_seq == 0 &&
              position.current_index_seq == HISTORY_VERSIONS,
          "Upgrade changed the pinned consumer position");
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  require_pinned_versions(runtime->pouch, 0, 1, e);
  check(lc_pouch_state_read(runtime->pouch, "pinned", key, &value, e), e);
  require(value.found && value.index_seq == HISTORY_VERSIONS &&
              value.bytes == HISTORY_BODY_BYTES && value.body &&
              lc_source_read(value.body, &byte, 1, e) == 1 &&
              byte == HISTORY_VERSIONS,
          "Upgrade lost the current value of a pending revision");
  lc_pouch_state_read_result_cleanup(&runtime->allocator, &value);
  lc_client_handle_release(runtime);
  lc_history_consumer_close(consumer);
  client->close(client);
}

static void restore_growing_history(const char *endpoint, const char *store,
                                    const char *secret, lc_error *e) {
  lc_client *client = open_history_store(endpoint, secret, 0, 0, e);
  lc_history_consumer *consumer = history_consumer(client, "pinned", 0, e);
  lc_client_handle *runtime = NULL;
  lc_history_consumer_position position;
  char archive[4096], restored[4120];
  ps_stats stats;
  int length;

  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  runtime->pouch->segment_target_bytes = HISTORY_BODY_BYTES;
  check(ps_grow(ps_root_space(ps_pouch_state_root(runtime->pouch)), 16 * PS_MIB,
                e),
        e);
  write_pinned_versions(runtime->pouch, e);
  length = snprintf(archive, sizeof(archive), "%s.archive", store);
  require(length > 0 && (size_t)length < sizeof(archive),
          "Archive path too long");
  check(lc_client_pouch_backup(client, archive, NULL, e), e);
  lc_history_consumer_close(consumer);
  lc_client_handle_release(runtime);
  client->close(client);

  length = snprintf(restored, sizeof(restored), "%s.restored", endpoint);
  require(length > 0 && (size_t)length < sizeof(restored),
          "Restore path too long");
  client = open_history_store(restored, secret, 1, 0, e);
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  runtime->pouch->segment_target_bytes = HISTORY_BODY_BYTES;
  lc_client_handle_release(runtime);
  check(lc_client_pouch_restore(client, archive, NULL, NULL, e), e);
  consumer = history_consumer(client, "pinned",
                              LC_HISTORY_CONSUMER_START_AT_CURRENT, e);
  check(lc_history_consumer_get_position(consumer, &position, e), e);
  require(position.acknowledged_index_seq == 0 &&
              position.current_index_seq == HISTORY_VERSIONS,
          "Growing restore must preserve the history position");
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, e), e);
  check(
      ps_status(ps_root_space(ps_pouch_state_root(runtime->pouch)), &stats, e),
      e);
  require_pinned_versions(runtime->pouch, 0, 0, e);
  require(stats.capacity > PS_DEFAULT_CAPACITY,
          "Archive must outgrow the initial capacity");
  lc_client_handle_release(runtime);
  lc_history_consumer_close(consumer);
  client->close(client);
}

int main(int argc, char **argv) {
  static const char *const markers[] = {
      ns, key, owner, collection_name, append_id, body, large_marker};
  char root[4096], pattern[4096], prefix[4096], endpoint[4120];
  char *crypto_key = NULL;
  const char *store;
  lc_client *client;
  lc_error e = {0};
  size_t i;
  int n, exposed = 0;
  const char *mode = argc == 3 ? argv[2] : "";
  int released_aborted_upload =
      argc == 4 && !strcmp(argv[2], "--upgrade-released-aborted-upload");
  int private_format = !strcmp(mode, "--private-format");
  int upgrade = !strcmp(mode, "--upgrade-format");
  int compacted = !strcmp(mode, "--upgrade-compacted");
  int checkpoint_history = !strcmp(mode, "--upgrade-compacted-checkpoint");
  int rotated = !strcmp(mode, "--upgrade-sparse-history-rotated");
  int legacy_sparse_upgrade =
      !strcmp(mode, "--upgrade-sparse-history-without-cut");
  int checkpoint_missing =
      !strcmp(mode, "--upgrade-sparse-history-checkpoint-missing");
  int missing_history =
      checkpoint_missing || !strcmp(mode, "--upgrade-sparse-history-missing");
  int intact_retained = !strcmp(mode, "--upgrade-intact-history-retained");
  enum sparse_checkpoint sparse_mode =
      intact_retained ||
              !strcmp(mode, "--upgrade-sparse-history-checkpoint-interleaved")
          ? SPARSE_CHECKPOINT_INTERLEAVED
      : checkpoint_missing ||
              !strcmp(mode, "--upgrade-sparse-history-checkpoint-tail")
          ? SPARSE_CHECKPOINT_TAIL
          : SPARSE_STREAM_ONLY;
  int sparse_history = rotated || missing_history || sparse_mode ||
                       legacy_sparse_upgrade ||
                       !strcmp(mode, "--upgrade-sparse-history-active");
  int pinned = !strcmp(mode, "--upgrade-pinned");
  int reclaimed_missing = !strcmp(mode, "--upgrade-reclaimed-history-missing");
  int reclaimed = reclaimed_missing ||
                  !strcmp(mode, "--upgrade-reclaimed-history-acknowledged");
  int intact_latest = !strcmp(mode, "--upgrade-intact-history-acknowledged");
  int intact_interleaved =
      !strcmp(mode, "--upgrade-intact-history-interleaved");
  int intact = intact_latest || intact_interleaved ||
               !strcmp(mode, "--upgrade-intact-history-tail");
  int merge_gap = !strcmp(mode, "--merge-intact-history-gap");
  int catalog_shared = !strcmp(mode, "--catalog-limits-shared");
  int catalog = catalog_shared || !strcmp(mode, "--catalog-limits");
  int catalog_upgrade = !strcmp(mode, "--upgrade-catalog-max");
  int pinned_shared = !strcmp(mode, "--pinned-metadata-shared");
  int pinned_rotate = !strcmp(mode, "--pinned-metadata-rollover");
  int pinned_metadata = pinned_shared || pinned_rotate ||
                        !strcmp(mode, "--pinned-metadata-durable");
  int sparse_binary = !strcmp(mode, "--backup-sparse-binary-history");
  int legacy_sparse_backup =
      !strcmp(mode, "--backup-sparse-history-without-cut");
  int legacy_sparse_slot =
      !strcmp(mode, "--backup-sparse-history-from-checkpoint");
  int sparse_backup =
      sparse_binary || legacy_sparse_backup || legacy_sparse_slot;
  int growing_history = !strcmp(mode, "--restore-growing-history");
  int upgrade_compression = !strcmp(mode, "--upgrade-compression-history");
  int aborted_upload = !strcmp(mode, "--upgrade-aborted-upload");
  int shared = !strcmp(mode, "--checkpoint-shared");
  int checkpoint = shared || !strcmp(mode, "--checkpoint");
  int torn = !strcmp(mode, "--checkpoint-torn");
  int bad_tag = !strcmp(mode, "--checkpoint-bad-tag");
  int convert = !strcmp(mode, "--compression-conversion");
  int control = !strcmp(mode, "--checkpoint-control");
  int certified = !strcmp(mode, "--checkpoint-certified");
  int retention = !strcmp(mode, "--retention-progress");
  int workspace = !strcmp(mode, "--workspace");
  int codec = !strcmp(mode, "--codec");
  require(argc == 2 || checkpoint || private_format || upgrade || compacted ||
              checkpoint_history || sparse_history || pinned || workspace ||
              codec || torn || bad_tag || convert || control || certified ||
              reclaimed || retention || intact || merge_gap || catalog ||
              catalog_upgrade || pinned_metadata || sparse_backup ||
              growing_history || upgrade_compression || aborted_upload ||
              released_aborted_upload,
          "Pass the testing directory");
  if (codec) {
    verify_codec();
    verify_unit_binding();
    return 0;
  }
  n = snprintf(prefix, sizeof(prefix), "%s/metadata-crypto-", argv[1]);
  require(n > 0 && (size_t)n < sizeof(prefix), "Test prefix too long");
  n = snprintf(pattern, sizeof(pattern), "%sXXXXXX", prefix);
  require(n > 0 && (size_t)n < sizeof(pattern), "Test directory too long");
  require(lc_test_tmp_mkdtemp(pattern, root, sizeof(root), prefix),
          "Cannot create fixture directory");
  n = snprintf(endpoint, sizeof(endpoint), "pouch://%s/store", root);
  require(n > 0 && (size_t)n < sizeof(endpoint), "Fixture endpoint too long");
  store = endpoint + sizeof("pouch://") - 1;
  if (released_aborted_upload) {
    upgrade_released_aborted_upload(argv[3], endpoint, store, &e);
    lc_error_cleanup(&e);
    lc_test_tmp_cleanup_path(root, prefix);
    return 0;
  }
  check(lc_pouch_crypto_generate_key_string(&crypto_key, &e), &e);
  if (checkpoint || workspace || torn || bad_tag || convert || control ||
      compacted || checkpoint_history || sparse_history || pinned ||
      certified || reclaimed || retention || intact || merge_gap || catalog ||
      catalog_upgrade || pinned_metadata || sparse_backup || growing_history ||
      upgrade_compression || aborted_upload) {
    if (workspace)
      verify_workspace(store, crypto_key, &e);
    else if (compacted || checkpoint_history)
      upgrade_compacted_store(endpoint, store, crypto_key, checkpoint_history,
                              &e);
    else if (sparse_history)
      upgrade_stream_history(endpoint, store, crypto_key, !intact_retained,
                             rotated, missing_history, legacy_sparse_upgrade,
                             sparse_mode, &e);
    else if (reclaimed)
      upgrade_reclaimed_history(endpoint, store, crypto_key, reclaimed_missing,
                                &e);
    else if (intact)
      upgrade_intact_history(endpoint, store, crypto_key, intact_latest,
                             intact_interleaved, &e);
    else if (merge_gap)
      merge_intact_checkpoint_gap(endpoint, store, &e);
    else if (catalog)
      verify_catalog_limits(store, crypto_key, catalog_shared, &e);
    else if (catalog_upgrade)
      upgrade_catalog_max(endpoint, crypto_key, &e);
    else if (pinned_metadata)
      preserve_pinned_metadata(endpoint, store, crypto_key, pinned_shared,
                               pinned_rotate, &e);
    else if (sparse_backup)
      backup_sparse_history(endpoint, store,
                            sparse_binary        ? SPARSE_BINARY
                            : legacy_sparse_slot ? SPARSE_LEGACY_SLOT
                                                 : SPARSE_LEGACY,
                            &e);
    else if (growing_history)
      restore_growing_history(endpoint, store, crypto_key, &e);
    else if (upgrade_compression)
      upgrade_compression_with_history(endpoint, store, crypto_key, &e);
    else if (aborted_upload)
      upgrade_after_aborted_upload(endpoint, store, crypto_key, &e);
    else if (certified)
      verify_certified_checkpoints(store, crypto_key, &e);
    else if (retention)
      verify_retention_progress(store, crypto_key, &e);
    else if (pinned)
      upgrade_pinned_store(endpoint, crypto_key, &e);
    else if (torn || bad_tag)
      verify_checkpoint_fault(store, crypto_key, bad_tag, &e);
    else if (convert)
      verify_compression_conversion(endpoint, crypto_key, &e);
    else if (control)
      verify_checkpoint_control(store, crypto_key, &e);
    else
      verify_checkpoint(store, crypto_key, shared, &e);
    lc_pouch_crypto_key_string_free(crypto_key);
    lc_error_cleanup(&e);
    lc_test_tmp_cleanup_path(root, prefix);
    return 0;
  }
  client =
      open_store(endpoint, crypto_key, upgrade ? 2 : private_format, 1, &e);
  write_or_verify(client, 1, upgrade, &e);
  large_metadata(client, 1, &e);
  client->close(client);
  if (upgrade)
    upgrade_store(endpoint, store, crypto_key, &e);
  client = open_store(endpoint, crypto_key, private_format, 0, &e);
  write_or_verify(client, 0, upgrade, &e);
  large_metadata(client, 0, &e);
  client->close(client);
  for (i = 0; i < sizeof(markers) / sizeof(markers[0]); ++i) {
    if (contains(store, markers[i])) {
      fprintf(stderr, "Encrypted store contains fixture marker %zu\n", i);
      exposed = 1;
    }
  }
  lc_pouch_crypto_key_string_free(crypto_key);
  lc_error_cleanup(&e);
  lc_test_tmp_cleanup_path(root, prefix);
  return exposed;
}
