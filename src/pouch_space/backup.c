#define _GNU_SOURCE
#include "backup.h"
#include "backup_root.h"
#include "backup_stage.h"
#include "lc_api_internal.h"
#include "lc_pouch_internal.h"
#include "lc_pouch_xa.h"
#include "pouch_internal.h"
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#ifdef LOCKDC_TEST_BUILD
void (*ps_backup_test_before_cutover)(lc_pouch *);
#endif

static int failure(lc_error *e, int code, const char *server_code,
                   const char *message, const char *detail) {
  return lc_error_set(e, code, 0, message, detail, server_code, "pouch");
}

static int open_key(lc_pouch *pouch, const char *key, const char *key_file,
                    int plaintext, lc_pouch_crypto **out, lc_error *e) {
  lc_pouch_crypto_open_options open = {0};
  open.compression_enabled = 1;
  if ((key && key_file) || (plaintext && (key || key_file)) || (key && !*key) ||
      (key_file && !*key_file))
    return failure(e, LC_ERR_INVALID, NULL,
                   "provide one Pouch backup key source", NULL);
  open.key_string = key;
  open.key_file = key_file;
  if (key || key_file)
    return lc_pouch_crypto_open(&pouch->allocator, &open, out, NULL, e);
  return lc_pouch_crypto_clone(&pouch->allocator,
                               plaintext ? NULL : pouch->crypto, 1, out, e);
}

static int sync_output(int fd, lc_error *e) {
  int rc;
  do {
#ifdef __APPLE__
    rc = fcntl(fd, F_FULLFSYNC);
#else
    rc = fsync(fd);
#endif
  } while (rc != 0 && errno == EINTR);
  return rc == 0 ? LC_OK
                 : failure(e, LC_ERR_TRANSPORT, NULL,
                           "cannot sync Pouch backup output", strerror(errno));
}

int ps_pouch_backup(lc_pouch *pouch, const char *path,
                    const lc_pouch_backup_options *options, lc_error *e) {
  ps_backup_stage *stage = NULL;
  ps_backup_view *view = NULL;
  lc_pouch_crypto *key = NULL;
  int fd = -1, cleanup, rc;
  if (!ps_pouch_state_root(pouch))
    return failure(e, LC_ERR_UNSUPPORTED, NULL,
                   "backup requires a single-file Pouch root", NULL);
  rc = open_key(pouch, options ? options->archive_key : NULL,
                options ? options->archive_key_file : NULL, 0, &key, e);
  if (rc == LC_OK)
    rc = ps_backup_stage_open(path, &pouch->allocator, &stage, e);
  if (rc == LC_OK) {
    fd = open(ps_backup_stage_candidate(stage),
              O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd < 0)
      rc = failure(e, LC_ERR_TRANSPORT, NULL,
                   "cannot open Pouch backup candidate", strerror(errno));
  }
  if (rc == LC_OK)
    rc = ps_backup_view_open(pouch, &view, e);
  if (rc == LC_OK)
    rc = ps_backup_root_write(fd, pouch, view, key,
                              ps_backup_stage_workspace(stage), e);
  ps_backup_view_close(view);
  if (rc == LC_OK)
    rc = sync_output(fd, e);
  if (fd >= 0 && close(fd) != 0 && rc == LC_OK)
    rc = failure(e, LC_ERR_TRANSPORT, NULL, "cannot close Pouch backup output",
                 strerror(errno));
  if (rc == LC_OK)
    rc = ps_backup_stage_publish(stage, e);
  cleanup = ps_backup_stage_close(stage, rc == LC_OK ? e : NULL);
  lc_pouch_crypto_close(key);
  return rc == LC_OK ? cleanup : rc;
}

typedef struct prepared_xa {
  lc_pouch *original, *candidate;
  lc_string_list *ids;
  int merge;
} prepared_xa;

static int add_id(lc_string_list *list, const char *id, lc_error *e) {
  char **items;
  char *copy;
  size_t i;
  for (i = 0; i < list->count; ++i)
    if (!strcmp(list->items[i], id))
      return LC_OK;
  if (list->count >= (size_t)-1 / sizeof(*items))
    return failure(e, LC_ERR_NOMEM, NULL,
                   "Pouch XA restore report exceeds local capacity", NULL);
  items = realloc(list->items, (list->count + 1) * sizeof(*items));
  if (!items)
    return failure(e, LC_ERR_NOMEM, NULL, "cannot extend Pouch XA report",
                   NULL);
  list->items = items;
  copy = strdup(id);
  if (!copy)
    return failure(e, LC_ERR_NOMEM, NULL, "cannot copy Pouch XA identity",
                   NULL);
  list->items[list->count++] = copy;
  return LC_OK;
}

static int compare_decision(prepared_xa *guard, const char *txn, int *same,
                            lc_error *e) {
  lc_pouch_state_read_result before = {0}, after = {0};
  int rc =
      lc_pouch_state_read_metadata(guard->original, ".txns", txn, &before, e);
  if (rc == LC_OK)
    rc =
        lc_pouch_state_read_metadata(guard->candidate, ".txns", txn, &after, e);
  if (rc == LC_OK)
    *same = before.found == after.found &&
            (!before.found ||
             (before.etag && after.etag && !strcmp(before.etag, after.etag)));
  lc_pouch_state_read_result_cleanup(&guard->original->allocator, &before);
  lc_pouch_state_read_result_cleanup(&guard->candidate->allocator, &after);
  return rc;
}

static int compare_prepared(void *arg, uint64_t segment,
                            const lc_pouch_state_entry *entry, lc_error *e) {
  prepared_xa *guard = arg;
  lc_xa_branch_record branch, replacement;
  int rc, same = 0;
  lc_error read_error;
  (void)segment;
  if (!entry->found || !entry->key || strncmp(entry->key, "branch/", 7))
    return LC_OK;
  rc = lc_pouch_xa_branch_read(guard->original, entry->key, &branch, e);
  if (rc != LC_OK || branch.phase < LC_XA_PREPARE_SENT ||
      branch.phase >= LC_XA_COMMITTED)
    return rc;
  if (guard->merge) {
    lc_error_init(&read_error);
    rc = lc_pouch_xa_branch_read(guard->candidate, entry->key, &replacement,
                                 &read_error);
    same = rc == LC_OK && !memcmp(&branch, &replacement, sizeof(branch));
    lc_error_cleanup(&read_error);
  }
  if (same) {
    rc = compare_decision(guard, branch.txn_id, &same, e);
    if (rc != LC_OK)
      return rc;
  }
  return same ? LC_OK : add_id(guard->ids, branch.txn_id, e);
}

static int scan_prepared(void *arg, const ps_backup_namespace *ns,
                         lc_error *e) {
  prepared_xa *guard = arg;
  if (strcmp(ps_backup_namespace_name(ns), LC_POUCH_XA_NAMESPACE))
    return LC_OK;
  return ps_backup_namespace_records(guard->original, ns, compare_prepared,
                                     guard, e);
}

static int restore_candidate(lc_pouch *pouch, ps_backup_stage *stage,
                             const ps_backup_view *view, int fd,
                             lc_pouch_crypto *key, int merge, lc_pouch **out,
                             lc_error *e) {
  ps_pouch_state_options config = {0};
  const char *path = ps_backup_stage_candidate(stage);
  lc_pouch *candidate = NULL;
  int rc;
  config.logical.single_writer_set = config.logical.single_writer = 1;
  config.logical.background_compaction_enabled_set = 1;
  config.logical.query_indexing_enabled_set = 1;
  config.logical.compression = pouch->compression;
  config.logical.segment_target_bytes = pouch->segment_target_bytes;
  config.crypto_source = pouch->crypto;
  config.seal_metadata =
      ps_space_metadata_sealed(ps_root_space(ps_pouch_state_root(pouch)));
  config.grow_on_write = 1;
  config.defer_workers = 1;
  rc = ps_pouch_state_open(path, 1, &pouch->allocator, &config, &candidate, e);
  if (rc == LC_OK && merge)
    rc = ps_backup_root_seed(pouch, view, candidate,
                             ps_backup_stage_workspace(stage), 0, e);
  if (rc == LC_OK)
    rc = ps_backup_root_import(fd, candidate, key,
                               ps_backup_stage_workspace(stage), merge, e);
  if (rc == LC_OK)
    rc = ps_flush(ps_root_space(ps_pouch_state_root(candidate)), e);
  lc_pouch_close(candidate);
#ifdef LOCKDC_TEST_BUILD
  if (rc == LC_OK && ps_backup_test_before_cutover)
    ps_backup_test_before_cutover(pouch);
#endif
  if (rc == LC_OK)
    rc = ps_pouch_state_open(path, 0, &pouch->allocator, &config, out, e);
  return rc;
}

static int restore_once(lc_pouch *pouch, ps_root *root, int fd,
                        lc_pouch_crypto *key,
                        const lc_pouch_restore_options *options,
                        lc_string_list *ids, lc_error *e) {
  ps_backup_stage *stage = NULL;
  ps_backup_view *view = NULL;
  lc_pouch *candidate = NULL;
  prepared_xa guard = {0};
  int cleanup, rc;
  rc = ps_backup_stage_open(pouch->root_path, &pouch->allocator, &stage, e);
  if (rc == LC_OK)
    rc = ps_backup_view_open(pouch, &view, e);
  guard.original = pouch;
  guard.ids = ids;
  guard.merge = !options || !options->replace_existing;
  if (rc == LC_OK)
    rc = restore_candidate(pouch, stage, view, fd, key, guard.merge, &candidate,
                           e);
  guard.candidate = candidate;
  if (rc == LC_OK)
    rc = ps_backup_view_visit(view, scan_prepared, &guard, e);
  if (rc == LC_OK && guard.ids->count && (!options || !options->force))
    rc = failure(e, LC_ERR_PENDING, "pouch_restore_prepared_xa",
                 "Pouch restore would overwrite unresolved prepared XA work",
                 "resolve the reported transactions or use force");
  lc_pouch_close(candidate);
  if (rc == LC_OK)
    rc = ps_backup_stage_replace(stage, ps_root_space(root),
                                 ps_backup_view_cut(view),
                                 options && options->force, e);
  ps_backup_view_close(view);
  cleanup = ps_backup_stage_close(stage, rc == LC_OK ? e : NULL);
  return rc == LC_OK ? cleanup : rc;
}

int ps_pouch_restore(lc_pouch *pouch, const char *path,
                     const lc_pouch_restore_options *options,
                     lc_string_list *ids, lc_error *e) {
  ps_root *root = ps_pouch_state_root(pouch);
  ps_backup_archive *probe = NULL;
  lc_pouch_crypto *key = NULL;
  lc_string_list local_ids = {0};
  lc_error local_error = {0};
  int fd = -1, rc, attempt;
  if (!ids)
    ids = &local_ids;
  memset(ids, 0, sizeof(*ids));
  if (!root)
    return failure(e, LC_ERR_UNSUPPORTED, NULL,
                   "restore requires a single-file Pouch root", NULL);
  if (!path || !*path)
    return failure(e, LC_ERR_INVALID, NULL, "restore requires an archive path",
                   NULL);
  if (!e)
    e = &local_error;
  rc = open_key(pouch, options ? options->archive_key : NULL,
                options ? options->archive_key_file : NULL,
                options && options->plaintext_archive, &key, e);
  if (rc == LC_OK) {
    fd = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0)
      rc = failure(e, LC_ERR_TRANSPORT, NULL, "cannot open Pouch backup file",
                   strerror(errno));
  }
  if (rc == LC_OK)
    rc = ps_backup_archive_open(fd, key, &probe, e);
  ps_backup_archive_close(probe);
  if (rc == LC_OK)
    for (attempt = 0; attempt < 3; ++attempt) {
      rc = restore_once(pouch, root, fd, key, options, ids, e);
      if (rc != LC_ERR_PENDING || !e->server_code ||
          strcmp(e->server_code, "pouch_restore_target_changed") ||
          attempt == 2)
        break;
      lc_string_list_cleanup(ids);
      lc_error_cleanup(e);
    }
  lc_pouch_crypto_close(key);
  if (fd >= 0)
    close(fd);
  lc_string_list_cleanup(&local_ids);
  lc_error_cleanup(&local_error);
  return rc;
}
