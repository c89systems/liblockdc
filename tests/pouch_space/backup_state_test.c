#define _GNU_SOURCE
#include "../support/lc_test_pouch_locks.h"
#include "backup.h"
#include "backup_root.h"
#include "lc_api_internal.h"
#include "lc_pouch_xa.h"
#include "outbox_markers.h"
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
enum { PAYLOAD_BYTES = 192714 };
static const char name[] = "backup/archive";

static void check(int rc, lc_error *e) {
  if (rc != LC_OK)
    fprintf(stderr, "state archive error %d: %s\n", rc, e->message);
  REQUIRE(rc == LC_OK);
}

typedef struct repeated_bytes {
  size_t remaining;
  unsigned char value;
} repeated_bytes;

static size_t read_repeated(void *arg, void *bytes, size_t count, lc_error *e) {
  repeated_bytes *input = arg;
  (void)e;
  if (count > input->remaining)
    count = input->remaining;
  memset(bytes, input->value, count);
  input->remaining -= count;
  return count;
}

static void put(lc_pouch *pouch, const lc_allocator *allocator, const char *ns,
                const char *key, size_t length, unsigned char value,
                lc_error *e) {
  static const unsigned char metadata[] = "example metadata";
  repeated_bytes input = {length, value};
  lc_pouch_state_write_options options = {0};
  lc_pouch_state_write_result result = {0};
  lc_source *source = NULL;
  options.has_metadata = 1;
  options.metadata = metadata;
  options.metadata_length = sizeof(metadata) - 1;
  options.content_type = "application/backup-test";
  check(lc_source_from_callbacks(read_repeated, NULL, NULL, &input, &source, e),
        e);
  check(lc_pouch_state_write(pouch, ns, key, source, &options, &result, e), e);
  lc_source_close(source);
  lc_pouch_state_write_result_cleanup(allocator, &result);
}

static int cutovers;

static void commit_late_value(lc_pouch *pouch) {
  lc_allocator allocator;
  lc_error error;
  if (++cutovers != 1)
    return;
  lc_allocator_init(&allocator);
  lc_error_init(&error);
  put(pouch, &allocator, name, "written-during-restore", 128, 'r', &error);
  lc_error_cleanup(&error);
}

static void write_marker(lc_pouch *pouch, const char *value, lc_error *e) {
  lc_pouch_outbox_store markers = {0};
  check(ps_outbox_markers_open(ps_pouch_state_root(pouch), name, 0, 1, &markers,
                               e),
        e);
  check(markers.ops->write(markers.context, "test-marker",
                           (const unsigned char *)value, strlen(value), e),
        e);
  check(lc_pouch_outbox_store_close(&markers, LC_OK, e), e);
}

static void verify(lc_pouch *pouch, const lc_allocator *allocator, int merge,
                   lc_error *e) {
  unsigned char bytes[1130];
  lc_pouch_state_read_result r = {0};
  lc_pouch_outbox_store markers = {0};
  unsigned char *marker = NULL;
  size_t length = 0;
  size_t i, n, total = 0;
  check(lc_pouch_state_read(pouch, name, "key", &r, e), e);
  REQUIRE(r.found && r.version == 1 && r.bytes == PAYLOAD_BYTES);
  REQUIRE(!strcmp(r.content_type, "application/backup-test"));
  REQUIRE(r.metadata_length == strlen("example metadata") &&
          !memcmp(r.metadata, "example metadata", r.metadata_length));
  while ((n = lc_source_read(r.body, bytes, sizeof(bytes), e)) != 0) {
    for (i = 0; i < n; ++i)
      REQUIRE(bytes[i] == 's');
    total += n;
  }
  REQUIRE(e->code == LC_OK && total == PAYLOAD_BYTES);
  lc_pouch_state_read_result_cleanup(allocator, &r);
  check(ps_outbox_markers_open(ps_pouch_state_root(pouch), name, 0, 0, &markers,
                               e),
        e);
  check(markers.ops->read(markers.context, "test-marker", allocator, 0, 10,
                          &marker, &length, e),
        e);
  REQUIRE(length == 3 && !memcmp(marker, "old", length));
  lc_free_with_allocator(allocator, marker);
  check(lc_pouch_outbox_store_close(&markers, LC_OK, e), e);
  check(lc_pouch_state_read(pouch, name, "local-only", &r, e), e);
  REQUIRE(r.found == merge);
  if (merge) {
    REQUIRE(r.bytes == 354 && r.version == 1);
    REQUIRE(lc_source_read(r.body, bytes, sizeof(bytes), e) == 354);
    for (i = 0; i < 354; ++i)
      REQUIRE(bytes[i] == 'p');
  }
  lc_pouch_state_read_result_cleanup(allocator, &r);
  check(lc_pouch_state_read(pouch, name, "written-during-restore", &r, e), e);
  REQUIRE(r.found == merge);
  if (merge)
    REQUIRE(r.bytes == 128);
  lc_pouch_state_read_result_cleanup(allocator, &r);
}

static void join(char *out, size_t capacity, const char *dir,
                 const char *leaf) {
  int n = snprintf(out, capacity, "%s/%s", dir, leaf);
  REQUIRE(n > 0 && (size_t)n < capacity);
}

static void prepare_xa(lc_pouch *pouch, lc_xa_branch_record *branch,
                       lc_error *e) {
  strcpy(branch->txn_id, "00000000000000000000");
  strcpy(branch->resource_id, "00000000000000000010");
  strcpy(branch->branch_id, "00000000000000000020");
  strcpy(branch->gid, "lc-backup-xa");
  strcpy(branch->full_xid, "12345");
  strcpy(branch->system_id, "7695692707854696465");
  strcpy(branch->database_oid, "16384");
  strcpy(branch->role_oid, "16385");
  check(lc_pouch_xa_branch_write(pouch, branch, e), e);
  branch->phase = LC_XA_PREPARE_SENT;
  check(lc_pouch_xa_branch_write(pouch, branch, e), e);
  branch->phase = LC_XA_PREPARED;
  branch->prepared_observed = 1;
  check(lc_pouch_xa_branch_write(pouch, branch, e), e);
}

static void restore(const char *path, const lc_allocator *a,
                    ps_pouch_state_options *options, const char *archive,
                    const char *key, int merge, int decision_conflict,
                    lc_error *e) {
  lc_pouch *original = NULL, *restored = NULL;
  ps_space *space;
  lc_pouch_restore_options restore_options = {0};
  lc_string_list report = {0};
  lc_xa_branch_record prepared = {0}, recovered;
  char branch_key[LC_POUCH_XA_KEY_SIZE];
  check(ps_pouch_state_open(path, 1, a, options, &original, e), e);
  space = ps_root_space(ps_pouch_state_root(original));
  put(original, a, name, "key", 12, 'o', e);
  put(original, a, name, "local-only", 354, 'p', e);
  write_marker(original, "target", e);
  prepare_xa(original, &prepared, e);
  if (decision_conflict)
    put(original, a, ".txns", prepared.txn_id, 40, 'c', e);
  check(lc_pouch_xa_branch_key(&prepared, branch_key, sizeof(branch_key), e),
        e);
  restore_options.replace_existing = !merge;
  REQUIRE(ps_pouch_restore(original, archive, &restore_options, &report, e) !=
          LC_OK);
  lc_error_cleanup(e);
  REQUIRE(report.count == 0 && ps_check(space, e) == LC_OK);
  restore_options.archive_key = key;
  if (!merge || decision_conflict) {
    REQUIRE(ps_pouch_restore(original, archive, &restore_options, &report, e) ==
            LC_ERR_PENDING);
    REQUIRE(e->server_code &&
            !strcmp(e->server_code, "pouch_restore_prepared_xa"));
    lc_error_cleanup(e);
    REQUIRE(report.count == 1 && !strcmp(report.items[0], prepared.txn_id));
    lc_string_list_cleanup(&report);
    check(lc_pouch_xa_branch_read(original, branch_key, &recovered, e), e);
    REQUIRE(recovered.phase == LC_XA_PREPARED);
    restore_options.force = 1;
  }
  cutovers = 0;
  if (merge)
    ps_backup_test_before_cutover = commit_late_value;
  check(ps_pouch_restore(original, archive, &restore_options, &report, e), e);
  ps_backup_test_before_cutover = NULL;
  REQUIRE(cutovers == (merge ? 2 : 0));
  REQUIRE(report.count == (size_t)(!merge || decision_conflict));
  lc_string_list_cleanup(&report);
  REQUIRE(ps_check(space, e) != LC_OK);
  lc_error_cleanup(e);
  lc_pouch_close(original);
  check(ps_pouch_state_open(path, 0, a, options, &restored, e), e);
  verify(restored, a, merge, e);
  if (merge) {
    check(lc_pouch_xa_branch_read(restored, branch_key, &recovered, e), e);
    REQUIRE(recovered.phase == LC_XA_PREPARED);
  }
  lc_pouch_close(restored);
  REQUIRE(unlink(path) == 0);
}

int main(int argc, char **argv) {
  char directory[4096], source_path[4096], target_path[4096], path[4096];
  char default_archive[4096], decision_archive[4096];
  char *source_key = NULL, *target_key = NULL, *archive_key = NULL;
  lc_pouch *source = NULL;
  lc_pouch_crypto *archive_crypto = NULL;
  ps_backup_view *view = NULL;
  ps_pouch_state_options options = {0};
  lc_pouch_crypto_open_options archive_options = {0};
  lc_pouch_state_write_result deleted = {0};
  lc_xa_branch_record prepared = {0};
  lc_allocator allocator;
  lc_error e;
  int fd;
  REQUIRE(argc == 2);
  join(directory, sizeof(directory), argv[1], "backup-state.XXXXXX");
  REQUIRE(mkdtemp(directory));
  join(source_path, sizeof(source_path), directory, "source");
  join(target_path, sizeof(target_path), directory, "target");
  join(path, sizeof(path), directory, "archive.XXXXXX");
  fd = mkstemp(path);
  REQUIRE(fd >= 0);
  join(default_archive, sizeof(default_archive), directory, "default");
  join(decision_archive, sizeof(decision_archive), directory, "decision");
  lc_allocator_init(&allocator);
  lc_error_init(&e);
  check(lc_pouch_crypto_generate_key_string(&source_key, &e), &e);
  check(lc_pouch_crypto_generate_key_string(&target_key, &e), &e);
  check(lc_pouch_crypto_generate_key_string(&archive_key, &e), &e);
  archive_options.key_string = archive_key;
  archive_options.compression_enabled = 1;
  check(lc_pouch_crypto_open(&allocator, &archive_options, &archive_crypto,
                             NULL, &e),
        &e);
  options.logical.background_compaction_enabled_set = 1;
  options.logical.query_indexing_enabled_set = 1;
  options.logical.compression = "none";
  options.logical.crypto_key = source_key;
  check(ps_pouch_state_open(source_path, 1, &allocator, &options, &source, &e),
        &e);
  put(source, &allocator, name, "key", PAYLOAD_BYTES, 's', &e);
  put(source, &allocator, name, "local-only", 32, 'q', &e);
  check(lc_pouch_state_delete(source, name, "local-only", NULL, &deleted, &e),
        &e);
  lc_pouch_state_write_result_cleanup(&allocator, &deleted);
  write_marker(source, "old", &e);
  check(ps_pouch_backup(source, default_archive, NULL, &e), &e);
  REQUIRE(ps_pouch_backup(source, default_archive, NULL, &e) != LC_OK);
  lc_error_cleanup(&e);
  check(ps_backup_view_open(source, &view, &e), &e);
  prepare_xa(source, &prepared, &e);
  put(source, &allocator, ".txns", prepared.txn_id, 40, 'o', &e);
  check(ps_pouch_backup(source, decision_archive, NULL, &e), &e);
  put(source, &allocator, name, "key", 256, 'n', &e);
  write_marker(source, "new", &e);
  check(ps_backup_root_write(fd, source, view, archive_crypto, NULL, &e), &e);
  ps_backup_view_close(view);
  lc_pouch_close(source);

  options.logical.crypto_key = target_key;
  options.logical.single_writer_set = options.logical.single_writer = 1;
  restore(target_path, &allocator, &options, path, archive_key, 0, 0, &e);
  restore(target_path, &allocator, &options, path, archive_key, 1, 0, &e);
  restore(target_path, &allocator, &options, default_archive, source_key, 1, 0,
          &e);
  restore(target_path, &allocator, &options, decision_archive, source_key, 1, 1,
          &e);
  lc_pouch_crypto_close(archive_crypto);
  lc_pouch_crypto_key_string_free(source_key);
  lc_pouch_crypto_key_string_free(target_key);
  lc_pouch_crypto_key_string_free(archive_key);
  lc_error_cleanup(&e);
  REQUIRE(close(fd) == 0);
  REQUIRE(lc_test_pouch_locks(directory, 1) == 3);
  REQUIRE(unlink(path) == 0 && unlink(default_archive) == 0 &&
          unlink(decision_archive) == 0 && unlink(source_path) == 0 &&
          rmdir(directory) == 0);
  return 0;
}
