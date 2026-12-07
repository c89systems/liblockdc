#define _GNU_SOURCE
#include "migration.h"
#include "application_guard.h"
#include "backup_root.h"
#include "backup_stage.h"
#include "lc_api_internal.h"
#include "lc_pouch_internal.h"
#include "lc_pouch_path.h"
#include "lc_pouch_recode.h"
#include "pouch_internal.h"
#include "space_internal.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <openssl/evp.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#ifdef __linux__
#include <linux/fs.h>
#include <sys/syscall.h>
#include <sys/xattr.h>
#elif defined(__APPLE__)
#include <sys/acl.h>
#endif

typedef struct migration_path {
  const lc_allocator *allocator;
  char *root, *parent;
} migration_path;

static int lock_destination(const migration_path *, int *, lc_error *);
static const char creation_stage_prefix[] = ".pouch-create-";
static int stage_open(const char *, const lc_allocator *, const char *,
                      int destination_locked, int preserve_access,
                      ps_backup_stage **, lc_error *);

#ifdef LOCKDC_TEST_BUILD
void (*ps_migration_test_hook)(const char *phase);
int ps_creation_test_link_fallback;
#endif
static void boundary(const char *phase) {
#ifdef LOCKDC_TEST_BUILD
  if (ps_migration_test_hook)
    ps_migration_test_hook(phase);
#endif
  (void)phase;
}

static int failure(lc_error *e, int code, const char *reason,
                   const char *message, const char *detail) {
  return lc_error_set(e, code, 0L, message, detail, reason, "pouch");
}

typedef struct published_root_name {
  char *runtime, *container;
} published_root_name;

static int prepare_root_name(lc_pouch *pouch, const char *path,
                             published_root_name *name, lc_error *e) {
  name->runtime = lc_strdup_with_allocator(&pouch->allocator, path);
  if (pouch->filesystem_is_nfs)
    name->container = lc_strdup_with_allocator(NULL, path);
  if (!name->runtime || (pouch->filesystem_is_nfs && !name->container))
    return failure(e, LC_ERR_NOMEM, NULL, "cannot retain published pouch path",
                   path);
  return LC_OK;
}

static void publish_root_name(lc_pouch *pouch, published_root_name *name) {
  ps_space *space = ps_root_space(ps_pouch_state_root(pouch));
  lc_free_with_allocator(&pouch->allocator, pouch->root_path);
  pouch->root_path = name->runtime;
  name->runtime = NULL;
  lc_free_with_allocator(NULL, space->managed_name);
  space->managed_name = name->container;
  name->container = NULL;
}

static void discard_root_name(lc_pouch *pouch, published_root_name *name) {
  if (name->runtime)
    lc_free_with_allocator(&pouch->allocator, name->runtime);
  lc_free_with_allocator(NULL, name->container);
}

static int paths_open(migration_path *paths, const lc_allocator *allocator,
                      const char *path, lc_error *e) {
  size_t length = path ? strlen(path) : 0;
  const char *slash;
  size_t parent;
  paths->allocator = allocator;
  while (length && path[length - 1] == '/')
    --length;
  if (!length)
    return failure(e, LC_ERR_INVALID, NULL, "pouch requires a root path", path);
  paths->root = lc_alloc_with_allocator(allocator, length + 1);
  if (!paths->root)
    return failure(e, LC_ERR_NOMEM, NULL, "cannot allocate pouch root path",
                   path);
  memcpy(paths->root, path, length);
  paths->root[length] = 0;
  slash = strrchr(paths->root, '/');
  if (!slash)
    paths->parent = lc_strdup_with_allocator(allocator, ".");
  else {
    parent = slash == paths->root ? 1 : (size_t)(slash - paths->root);
    paths->parent = lc_alloc_with_allocator(allocator, parent + 1);
    if (paths->parent) {
      memcpy(paths->parent, paths->root, parent);
      paths->parent[parent] = 0;
    }
  }
  return paths->parent ? LC_OK
                       : failure(e, LC_ERR_NOMEM, NULL,
                                 "cannot allocate pouch parent", path);
}

static char *stage_path(const migration_path *paths, const char *token,
                        lc_error *e) {
  char leaf[sizeof(".pouch-import-") + LC_XID_STRING_SIZE];
  char *path;
  (void)snprintf(leaf, sizeof(leaf), ".pouch-import-%s", token);
  path = lc_pouch_path_join(paths->allocator, paths->parent, leaf);
  if (!path)
    failure(e, LC_ERR_NOMEM, NULL, "cannot allocate pouch migration path",
            paths->root);
  return path;
}

static int directory_receipt(const char *directory, const lc_allocator *a,
                             int create, char token[LC_XID_STRING_SIZE],
                             int *found, lc_error *e) {
  char *path = lc_pouch_path_join(a, directory, PS_MIGRATION_RECEIPT);
  FILE *file;
  int fd, rc = LC_OK;
  *found = 0;
  if (!path)
    return failure(e, LC_ERR_NOMEM, NULL, "cannot allocate migration receipt",
                   directory);
  fd = open(path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
  if (fd < 0 && errno == ENOENT && create) {
    rc = lc_xid_new(token, e);
    if (rc == LC_OK)
      rc = lc_pouch_path_write_bytes_file(path, token, LC_XID_STRING_SIZE, e);
    *found = rc == LC_OK;
  } else if (fd < 0 && errno != ENOENT) {
    rc = failure(e, LC_ERR_TRANSPORT, NULL, "cannot open migration receipt",
                 path);
  } else if (fd >= 0) {
    file = fdopen(fd, "rb");
    if (!file) {
      close(fd);
      rc = failure(e, LC_ERR_TRANSPORT, NULL, "cannot read migration receipt",
                   path);
    } else {
      if (fread(token, 1, LC_XID_STRING_SIZE, file) != LC_XID_STRING_SIZE ||
          fgetc(file) != EOF || ferror(file) || token[LC_XID_STRING_SIZE - 1] ||
          !lc_xid_is_valid(token))
        rc = failure(e, LC_ERR_PROTOCOL, "pouch_migration_receipt",
                     "legacy pouch migration receipt is invalid", path);
      if (fclose(file) != 0 && rc == LC_OK)
        rc = failure(e, LC_ERR_TRANSPORT, NULL,
                     "cannot close migration receipt", path);
      *found = rc == LC_OK;
    }
  }
  lc_free_with_allocator(a, path);
  return rc;
}

static ps_key receipt_key(void) {
  ps_key key = {0, 3, PS_CONTROL};
  return key;
}

static int write_receipt(ps_space *space, const char *token, lc_error *e) {
  ps_writer *writer = NULL;
  int rc = ps_begin(space, NULL, receipt_key(), &writer, e);
  if (rc == LC_OK)
    rc = ps_write(writer, token, LC_XID_STRING_SIZE, e);
  if (rc == LC_OK)
    rc = ps_publish(writer, NULL, e);
  ps_writer_close(writer);
  return rc;
}

static int read_receipt(ps_space *space, char token[LC_XID_STRING_SIZE],
                        ps_ref *ref, int *found, lc_error *e) {
  ps_reader *reader = NULL;
  uint64_t length;
  int rc = ps_value_info(space, receipt_key(), ref, &length, found, e);
  if (rc != LC_OK || !*found)
    return rc;
  if (length != LC_XID_STRING_SIZE)
    return failure(e, LC_ERR_PROTOCOL, "pouch_migration_receipt",
                   "container migration receipt has invalid length", NULL);
  rc = ps_read_open(space, receipt_key(), ref, &reader, e);
  if (rc == LC_OK)
    rc = ps_read_at(reader, 0, token, LC_XID_STRING_SIZE, e);
  ps_reader_close(reader);
  if (rc == LC_OK && (token[LC_XID_STRING_SIZE - 1] || !lc_xid_is_valid(token)))
    rc = failure(e, LC_ERR_PROTOCOL, "pouch_migration_receipt",
                 "container migration receipt is invalid", NULL);
  return rc;
}

static int remove_legacy(const migration_path *paths, const char *old,
                         const char *token, lc_error *e) {
  const lc_allocator *a = paths->allocator;
  char confirmed[LC_XID_STRING_SIZE];
  int fd, found, rc = LC_OK;
  DIR *dir;
  struct dirent *entry;
  fd = open(old, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  if (fd < 0)
    return errno == ENOENT
               ? LC_OK
               : failure(e, LC_ERR_INVALID, "pouch_migration_layout",
                         "cannot identify the retired legacy root", old);
  dir = fdopendir(fd);
  if (!dir) {
    close(fd);
    return failure(e, LC_ERR_TRANSPORT, NULL,
                   "cannot open legacy pouch reclamation directory", old);
  }
  rc = directory_receipt(old, a, 0, confirmed, &found, e);
  if (rc == LC_OK && !found) {
    /* An interrupted cleanup can have removed the last receipt already. */
    if (rmdir(old) != 0 && errno != ENOENT)
      rc = failure(e, LC_ERR_INVALID, "pouch_migration_receipt",
                   "retired legacy root has no migration receipt", old);
    closedir(dir);
    return rc;
  }
  if (rc == LC_OK && strcmp(confirmed, token))
    rc = failure(e, LC_ERR_PROTOCOL, "pouch_migration_receipt",
                 "retired legacy root belongs to another migration", old);
  if (rc == LC_OK)
    rc = ps_pouch_migration_inventory(old, a, e);
  while (rc == LC_OK) {
    char *child;
    errno = 0;
    entry = readdir(dir);
    if (!entry) {
      if (errno)
        rc = failure(e, LC_ERR_TRANSPORT, NULL,
                     "cannot enumerate retired legacy pouch", old);
      break;
    }
    if (!strcmp(entry->d_name, ".") || !strcmp(entry->d_name, "..") ||
        !strcmp(entry->d_name, PS_MIGRATION_RECEIPT))
      continue;
    child = lc_pouch_path_join(a, old, entry->d_name);
    rc = child ? lc_pouch_recode_remove_tree(child, e)
               : failure(e, LC_ERR_NOMEM, NULL,
                         "cannot allocate retired pouch entry path", old);
    lc_free_with_allocator(a, child);
  }
  if (rc == LC_OK && unlinkat(fd, PS_MIGRATION_RECEIPT, 0) != 0)
    rc = failure(e, LC_ERR_TRANSPORT, NULL,
                 "cannot retire legacy migration receipt", old);
  if (rc == LC_OK)
    boundary("legacy-receipt-removed");
  if (rc == LC_OK && fsync(fd) != 0)
    rc = failure(e, LC_ERR_TRANSPORT, NULL, "cannot sync legacy cleanup", old);
  if (rc == LC_OK && rmdir(old) != 0)
    rc = failure(e, LC_ERR_TRANSPORT, NULL,
                 "cannot remove the retired legacy pouch directory", old);
  closedir(dir);
  return rc;
}

static int finish_migration(const migration_path *paths, lc_pouch *pouch,
                            int destination_locked, lc_error *e) {
  ps_space *space = ps_root_space(ps_pouch_state_root(pouch));
  char token[LC_XID_STRING_SIZE], *old = NULL;
  ps_ref ref;
  int lock = -1, found, rc = read_receipt(space, token, &ref, &found, e);
  if (rc != LC_OK || !found)
    return rc;
  old = stage_path(paths, token, e);
  if (!old)
    return LC_ERR_NOMEM;
  if (!destination_locked)
    rc = lock_destination(paths, &lock, e);
  if (rc == LC_OK)
    rc = lc_pouch_path_fsync_directory(paths->parent,
                                       "cannot sync pouch cutover", e);
  if (rc == LC_OK)
    rc = remove_legacy(paths, old, token, e);
  if (rc == LC_OK)
    boundary("legacy-retired");
  if (rc == LC_OK)
    rc = lc_pouch_path_fsync_directory(
        paths->parent, "cannot sync pouch migration cleanup", e);
  /* A shared owner can observe the receipt concurrently. Keep it until the
   * first exclusive reopen, which can retire it without a peer racing. */
  if (rc == LC_OK && pouch->single_writer)
    rc = ps_value_remove(space, receipt_key(), &ref, e);
  if (lock >= 0)
    close(lock);
  lc_free_with_allocator(paths->allocator, old);
  return rc;
}

static int exchange(const char *old, const char *stage, lc_error *e) {
#if defined(__linux__) && defined(SYS_renameat2)
  if (syscall(SYS_renameat2, AT_FDCWD, old, AT_FDCWD, stage, RENAME_EXCHANGE) ==
      0)
    return LC_OK;
#elif defined(__APPLE__)
  if (renamex_np(old, stage, RENAME_SWAP) == 0)
    return LC_OK;
#else
  (void)stage;
  errno = ENOSYS;
#endif
  return failure(e,
                 errno == ENOSYS || errno == ENOTSUP || errno == EINVAL
                     ? LC_ERR_UNSUPPORTED
                     : LC_ERR_TRANSPORT,
                 "pouch_migration_exchange",
                 "cannot atomically replace legacy pouch directory",
                 strerror(errno));
}

static int legacy_candidate(const char *stage, const struct stat *original,
                            lc_error *e) {
  struct stat info;
  if (lstat(stage, &info) != 0)
    return errno == ENOENT
               ? LC_OK
               : failure(e, LC_ERR_TRANSPORT, NULL,
                         "cannot inspect earlier migration candidate", stage);
  if (!S_ISREG(info.st_mode) || info.st_nlink != 1 ||
      info.st_dev != original->st_dev || info.st_uid != geteuid())
    return failure(e, LC_ERR_INVALID, "pouch_migration_layout",
                   "earlier migration candidate has unexpected identity",
                   stage);
  if (unlink(stage) != 0)
    return failure(e, LC_ERR_TRANSPORT, NULL,
                   "cannot retire unpublished migration candidate", stage);
  return LC_OK;
}

static int key_outside_legacy(const char *root, const char *key_file,
                              lc_error *e) {
  char *key, *base, *copy = NULL;
  const char *slash;
  int rc = LC_OK;
  size_t length;
  if (!key_file || !*key_file)
    return LC_OK;
  key = realpath(key_file, NULL);
  if (!key && (slash = strrchr(key_file, '/'))) {
    copy =
        strndup(key_file, slash == key_file ? 1 : (size_t)(slash - key_file));
    if (!copy)
      return failure(e, LC_ERR_NOMEM, NULL, "cannot resolve pouch key path",
                     key_file);
    key = realpath(copy, NULL);
  }
  if (!key) {
    free(copy);
    return LC_OK;
  }
  base = realpath(root, NULL);
  if (!base)
    rc = failure(e, LC_ERR_TRANSPORT, NULL, "cannot resolve legacy pouch root",
                 root);
  else {
    length = strlen(base);
    if (!strncmp(base, key, length) &&
        (key[length] == '/' || (copy && key[length] == '\0')))
      rc = failure(e, LC_ERR_INVALID, "pouch_migration_layout",
                   "move the pouch key file outside the legacy root first",
                   key_file);
  }
  free(base);
  free(key);
  free(copy);
  return rc;
}

static int resolve_key(lc_pouch_open_options *, const lc_allocator *, int,
                       char **, lc_error *);

static int check_empty_root(const char *root, const struct stat *original,
                            lc_error *e) {
  struct stat current;
  struct dirent *entry;
  DIR *dir;
  int rc = LC_OK;
  int fd = open(root, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  if (fd < 0)
    return failure(e, LC_ERR_TRANSPORT, NULL, "cannot open pouch directory",
                   root);
  dir = fdopendir(fd);
  if (!dir) {
    close(fd);
    return failure(e, LC_ERR_TRANSPORT, NULL, "cannot list pouch directory",
                   root);
  }
  if (fstat(fd, &current) != 0 || current.st_dev != original->st_dev ||
      current.st_ino != original->st_ino)
    rc = failure(e, LC_ERR_PENDING, NULL,
                 "pouch directory is changing during initialization", root);
  while (rc == LC_OK) {
    errno = 0;
    entry = readdir(dir);
    if (!entry) {
      if (errno)
        rc = failure(e, LC_ERR_TRANSPORT, NULL, "cannot list pouch directory",
                     root);
      break;
    }
    if (strcmp(entry->d_name, ".") && strcmp(entry->d_name, "..") &&
        strcmp(entry->d_name, PS_MIGRATION_RECEIPT))
      rc = failure(e, LC_ERR_INVALID, "pouch_migration_layout",
                   "nonempty directory has no legacy pouch manifest", root);
  }
  closedir(dir);
  return rc;
}

static int migrate(const migration_path *paths, ps_pouch_state_options *options,
                   int disable_migration, const struct stat *original,
                   char **default_key_file, lc_pouch **out, lc_error *e) {
  const lc_allocator *a = paths->allocator;
  char token[LC_XID_STRING_SIZE], *stage = NULL, *manifest;
  published_root_name new_path = {0};
  struct stat current, parent;
  lc_pouch *source = NULL, *target = NULL;
  ps_backup_stage *scratch = NULL;
  lc_pouch_open_options source_options;
  ps_pouch_state_options private_options;
  ps_space *space;
  int legacy = 0, found, published = 0, candidate_owned = 0, rc = LC_OK;

  if (stat(paths->parent, &parent) != 0 || parent.st_dev != original->st_dev)
    return failure(e, LC_ERR_INVALID, "pouch_migration_layout",
                   "pouch migration requires a movable root directory",
                   paths->root);
  manifest = lc_pouch_path_join(a, paths->root, "manifest");
  if (!manifest)
    return failure(e, LC_ERR_NOMEM, NULL,
                   "cannot allocate legacy manifest path", paths->root);
  if (lstat(manifest, &current) == 0) {
    if (S_ISREG(current.st_mode))
      legacy = 1;
    else
      rc = failure(e, LC_ERR_INVALID, "pouch_migration_layout",
                   "legacy pouch manifest must be a regular file", paths->root);
  } else if (errno != ENOENT)
    rc = failure(e, LC_ERR_INVALID, "pouch_migration_layout",
                 "cannot identify legacy pouch manifest", paths->root);
  lc_free_with_allocator(a, manifest);
  if (rc == LC_OK && legacy && disable_migration)
    rc = failure(e, LC_ERR_UNSUPPORTED, "pouch_migration_disabled",
                 "legacy pouch requires migration to open", paths->root);
  if (rc == LC_OK && !legacy)
    rc = check_empty_root(paths->root, original, e);
  if (rc == LC_OK)
    rc = key_outside_legacy(paths->root, options->logical.crypto_key_file, e);
  if (rc == LC_OK)
    rc = resolve_key(&options->logical, a, !legacy, default_key_file, e);
  if (rc == LC_OK)
    rc = ps_pouch_migration_inventory(paths->root, a, e);
  source_options = options->logical;
  private_options = *options;
  source_options.single_writer_set = source_options.single_writer = 1;
  source_options.background_compaction_enabled_set = 1;
  source_options.query_indexing_enabled_set = 1;
  source_options.background_compaction_enabled = 0;
  source_options.query_indexing_enabled = 0;
  source_options.crypto_generate_key_file = 0;
  source_options.compression = NULL;
  if (rc == LC_OK && legacy)
    rc = lc_pouch_prepare_multifile(paths->root, a, &source_options, 0, &source,
                                    e);
  if (rc == LC_OK && source &&
      (source->root_inode != (uint64_t)original->st_ino ||
       source->root_device != (uint64_t)original->st_dev))
    rc = failure(e, LC_ERR_PENDING, NULL,
                 "pouch root changed while acquiring migration ownership",
                 paths->root);
  if (rc == LC_OK)
    rc = directory_receipt(paths->root, a, 1, token, &found, e);
  if (rc == LC_OK) {
    stage = stage_path(paths, token, e);
    if (!stage)
      rc = LC_ERR_NOMEM;
  }
  if (rc == LC_OK)
    rc = legacy_candidate(stage, original, e);
  if (rc == LC_OK && source && lc_pouch_crypto_enabled(source->crypto)) {
    rc = stage_open(paths->root, a, creation_stage_prefix, 1, 0, &scratch, e);
  }
  if (rc == LC_OK) {
    candidate_owned = 1;
    private_options.logical = source_options;
    private_options.logical.compression = options->logical.compression;
    if (source && (!private_options.logical.compression ||
                   !*private_options.logical.compression))
      private_options.logical.compression = source->compression;
    rc = ps_pouch_state_open(stage, 1, a, &private_options, &target, e);
  }
  if (rc == LC_OK && source)
    rc = ps_pouch_import_legacy(
        source, target, scratch ? ps_backup_stage_workspace(scratch) : NULL, e);
  if (rc == LC_OK && source && source->legacy_state_format)
    rc = lc_pouch_control_migration_import(source, target, e);
  if (scratch) {
    int cleaned = ps_backup_stage_close(scratch, rc == LC_OK ? e : NULL);
    if (rc == LC_OK)
      rc = cleaned;
  }
  if (rc == LC_OK) {
    space = ps_root_space(ps_pouch_state_root(target));
    rc = write_receipt(space, token, e);
    if (rc == LC_OK)
      rc = ps_flush(space, e);
  }
  lc_pouch_close(target);
  target = NULL;
  if (rc == LC_OK) {
    /* Verify with the requested lifetime ownership while the container is
     * still private. Carry that owner across exchange into the caller. */
    ps_pouch_state_options ready = *options;
    ready.defer_workers = 1;
    rc = ps_pouch_state_open(stage, 0, a, &ready, &target, e);
    if (rc == LC_OK && lc_pouch_crypto_enabled(target->crypto) &&
        !ps_space_metadata_sealed(ps_root_space(ps_pouch_state_root(target))))
      rc = failure(e, LC_ERR_PROTOCOL, NULL,
                   "legacy import did not seal the candidate", stage);
  }
  if (rc == LC_OK)
    rc = prepare_root_name(target, paths->root, &new_path, e);
  if (rc == LC_OK)
    rc = ps_pouch_migration_inventory(paths->root, a, e);
  if (rc == LC_OK) {
    boundary("candidate-ready");
    rc = exchange(paths->root, stage, e);
  }
  published = rc == LC_OK;
  if (published) {
    publish_root_name(target, &new_path);
    boundary("root-exchanged");
    rc = finish_migration(paths, target, 1, e);
    if (source)
      (void)lc_pouch_abort(source, NULL);
  }
  if (rc == LC_OK) {
    *out = target;
    target = NULL;
  }
  discard_root_name(target, &new_path);
  lc_pouch_close(target);
  lc_pouch_close(source);
  if (!published && candidate_owned)
    (void)unlink(stage);
  lc_free_with_allocator(a, stage);
  return rc;
}

static int resolve_key(lc_pouch_open_options *options,
                       const lc_allocator *allocator, int create,
                       char **default_file, lc_error *error) {
  int rc = LC_OK;
  if (!options->crypto_generate_key_file)
    return LC_OK;
  options->crypto_generate_key_file = 0;
  if (options->crypto_key && options->crypto_key[0])
    return LC_OK;
  if (!options->crypto_key_file || !options->crypto_key_file[0]) {
    rc = lc_pouch_crypto_default_key_file(default_file, error);
    if (rc == LC_OK)
      options->crypto_key_file = *default_file;
  }
  if (rc == LC_OK && create) {
    lc_pouch_crypto_open_options crypto_options = {0};
    lc_pouch_crypto *crypto = NULL;
    crypto_options.key_file = options->crypto_key_file;
    crypto_options.generate_key_file = 1;
    rc = lc_pouch_crypto_open(allocator, &crypto_options, &crypto, NULL, error);
    lc_pouch_crypto_close(crypto);
  }
  return rc;
}

static int existing_root(const char *path, const lc_allocator *allocator,
                         ps_pouch_state_options *options, lc_pouch **out,
                         lc_error *e) {
  ps_pouch_state_options exclusive = *options;
  lc_pouch *temporary = NULL;
  int rc;
  boundary("existing-root-open");
  rc = ps_pouch_state_open(path, 0, allocator, options, out, e);
  if (!e->server_code ||
      strcmp(e->server_code, "pouch_root_conversion_exclusive"))
    return rc;

  lc_error_cleanup(e);
  exclusive.logical.single_writer = exclusive.logical.single_writer_set = 1;
  exclusive.logical.background_compaction_enabled_set = 1;
  exclusive.logical.query_indexing_enabled_set = 1;
  exclusive.logical.background_compaction_enabled = 0;
  exclusive.logical.query_indexing_enabled = 0;
  rc = ps_pouch_state_open(path, 0, allocator, &exclusive, &temporary, e);
  lc_pouch_close(temporary);
  if (rc != LC_OK &&
      (!e->server_code || strcmp(e->server_code, "pouch_root_busy")))
    return rc;

  lc_error_cleanup(e);
  if (rc != LC_OK)
    options->logical.compression = NULL;
  return ps_pouch_state_open(path, 0, allocator, options, out, e);
}

static int publish_new_root(const char *stage, const char *root, int *competed,
                            int *linked, lc_error *error) {
  int reason = EOPNOTSUPP;
  *linked = 0;
#ifdef LOCKDC_TEST_BUILD
  if (!ps_creation_test_link_fallback) {
#endif
#if defined(__linux__) && defined(SYS_renameat2)
    if (syscall(SYS_renameat2, AT_FDCWD, stage, AT_FDCWD, root,
                RENAME_NOREPLACE) == 0)
      return LC_OK;
    reason = errno;
#elif defined(__APPLE__)
  if (renamex_np(stage, root, RENAME_EXCL) == 0)
    return LC_OK;
  reason = errno;
#endif
#ifdef LOCKDC_TEST_BUILD
  }
#endif
  if (reason == EINVAL || reason == ENOSYS || reason == EOPNOTSUPP ||
      reason == ENOTSUP) {
    /* NFS can publish a regular file without overwriting through LINK.
     * Keep the staged name until normal cleanup, including after a crash. */
    if (link(stage, root) == 0) {
      *linked = 1;
      boundary("creation-linked");
      return LC_OK;
    }
    reason = errno;
  }
  *competed = reason == EEXIST;
  return failure(error, LC_ERR_TRANSPORT, NULL, "cannot publish new pouch root",
                 strerror(reason));
}

/* The same parent inode and final leaf identify one staging sibling, even
 * when callers use different spellings of the parent path. */
static int staging_sibling(const migration_path *paths, const char *prefix,
                           char **out, lc_error *error) {
  static const char hex[] = "0123456789abcdef";
  unsigned char digest[32];
  char name[32 + 2 * sizeof(digest)];
  const char *leaf = strrchr(paths->root, '/');
  unsigned int bytes, i;
  size_t length = strlen(prefix);
  leaf = leaf ? leaf + 1 : paths->root;
  if (!EVP_Digest(leaf, strlen(leaf), digest, &bytes, EVP_sha256(), NULL) ||
      bytes != sizeof(digest))
    return failure(error, LC_ERR_TRANSPORT, NULL,
                   "cannot identify pouch staging path", paths->root);
  memcpy(name, prefix, length);
  for (i = 0; i < bytes; ++i) {
    name[length + 2 * i] = hex[digest[i] >> 4];
    name[length + 2 * i + 1] = hex[digest[i] & 15U];
  }
  name[length + 2 * bytes] = 0;
  *out = lc_pouch_path_join(paths->allocator, paths->parent, name);
  return *out ? LC_OK
              : failure(error, LC_ERR_NOMEM, NULL,
                        "cannot allocate pouch staging path", paths->root);
}

static int staging_lock_access(const char *path, lc_error *error) {
  return failure(error, LC_ERR_TRANSPORT, "pouch_staging_lock_access",
                 "stop all Pouch clients, then set the existing staging "
                 "lock's owner to the service account and its mode to 0600 "
                 "without replacing the file",
                 path);
}

/* Keep the regular lock inode at its pathname after close. A waiter can still
 * hold it while another opener starts, and the destination itself may be
 * absent or replaced. The byte-range lock is visible to other NFS clients. */
static int lock_destination(const migration_path *paths, int *locked,
                            lc_error *error) {
  char *path;
  struct flock request = {0};
  struct stat held, current;
  int fd, rc, result;
  *locked = -1;
  rc = staging_sibling(paths, ".pouch-lock-", &path, error);
  if (rc != LC_OK)
    return rc;
  fd = open(path, O_RDWR | O_CREAT | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK, 0600);
  if (fd < 0) {
    int reason = errno;
    if ((reason == EACCES || reason == EPERM) && lstat(path, &held) == 0 &&
        S_ISREG(held.st_mode) && held.st_nlink == 1 && held.st_size == 0)
      rc = staging_lock_access(path, error);
    else
      rc = failure(error, LC_ERR_TRANSPORT, NULL,
                   "cannot open pouch staging lock", strerror(reason));
  } else if (fstat(fd, &held) != 0)
    rc = failure(error, LC_ERR_TRANSPORT, NULL,
                 "cannot open pouch staging lock", strerror(errno));
  else if (!S_ISREG(held.st_mode) || (held.st_mode & 0077) ||
           held.st_nlink != 1 || held.st_size != 0)
    rc = failure(error, LC_ERR_INVALID, "pouch_staging_lock_layout",
                 "pouch staging lock must be a private empty regular file",
                 path);
  else if (held.st_uid != geteuid() || (held.st_mode & 0600) != 0600)
    rc = staging_lock_access(path, error);
  if (rc == LC_OK) {
    request.l_type = F_WRLCK;
    request.l_whence = SEEK_SET;
    request.l_len = 1;
    boundary("staging-waiting");
    do {
      result = fcntl(fd, F_OFD_SETLKW, &request);
    } while (result != 0 && errno == EINTR);
    if (result != 0)
      rc = failure(error, LC_ERR_TRANSPORT, NULL,
                   "cannot acquire pouch staging lock", strerror(errno));
    else if (lstat(path, &current) != 0 || held.st_dev != current.st_dev ||
             held.st_ino != current.st_ino)
      rc = failure(error, LC_ERR_PENDING, "pouch_staging_lock_changed",
                   "pouch staging lock pathname changed", path);
  }
  if (rc == LC_OK) {
    *locked = fd;
    boundary("staging-locked");
  } else if (fd >= 0) {
    close(fd);
  }
  lc_free_with_allocator(paths->allocator, path);
  return rc;
}

static int open_creation_directory(const char *directory, int create,
                                   int *opened, lc_error *error) {
  struct stat info;
  int fd;
  *opened = -1;
  if (create && mkdir(directory, 0700) != 0 && errno != EEXIST)
    return failure(error, LC_ERR_TRANSPORT, NULL,
                   "cannot create pouch staging directory", directory);
  fd = open(directory, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  if (fd < 0)
    return !create && errno == ENOENT
               ? LC_OK
               : failure(error, LC_ERR_TRANSPORT, NULL,
                         "cannot open pouch staging directory", directory);
  if (fstat(fd, &info) != 0) {
    close(fd);
    return failure(error, LC_ERR_TRANSPORT, NULL,
                   "cannot identify pouch staging directory", directory);
  }
  if (info.st_uid != geteuid() || (info.st_mode & 0077)) {
    close(fd);
    return failure(error, LC_ERR_INVALID, "pouch_creation_layout",
                   "pouch staging directory has unexpected owner or mode",
                   directory);
  }
  *opened = fd;
  return LC_OK;
}

static const char creation_marker[] = ".pouch-creation-v1";

static int ensure_creation_marker(int fd, const char *directory, int *marked,
                                  lc_error *e) {
  int marker;
  if (*marked)
    return LC_OK;
  marker = openat(fd, creation_marker,
                  O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
  if (marker < 0)
    return failure(e, LC_ERR_TRANSPORT, NULL,
                   "cannot mark pouch staging ownership", directory);
  *marked = 1;
  close(marker);
  if (fsync(fd) != 0)
    return failure(e, LC_ERR_TRANSPORT, NULL,
                   "cannot sync pouch staging ownership", directory);
  return LC_OK;
}

static int clear_creation_store(int fd, const char *directory, const char *leaf,
                                const char *published, int *marked,
                                lc_error *error) {
  struct stat info, target;
  *marked = fstatat(fd, creation_marker, &info, AT_SYMLINK_NOFOLLOW) == 0;
  if ((!*marked && errno != ENOENT) ||
      (*marked && (!S_ISREG(info.st_mode) || info.st_uid != geteuid() ||
                   info.st_nlink != 1 || info.st_size != 0)))
    return failure(error, LC_ERR_INVALID, "pouch_creation_layout",
                   "pouch staging directory has an invalid creation marker",
                   directory);
  if (fstatat(fd, leaf, &info, AT_SYMLINK_NOFOLLOW) != 0)
    return errno == ENOENT
               ? LC_OK
               : failure(error, LC_ERR_TRANSPORT, NULL,
                         "cannot inspect staged pouch store", directory);
  /* The marked private directory still controls a replacement inode after
   * it receives the original file's owner and permissions. */
  if (!*marked || !S_ISREG(info.st_mode) ||
      (strcmp(leaf, "upgrade") &&
       (info.st_uid != geteuid() || (info.st_mode & 0077))) ||
      (info.st_nlink != 1 &&
       (info.st_nlink != 2 || !published || lstat(published, &target) != 0 ||
        target.st_dev != info.st_dev || target.st_ino != info.st_ino)))
    return failure(error, LC_ERR_INVALID, "pouch_creation_layout",
                   "cannot prove ownership of staged pouch store", directory);
  return unlinkat(fd, leaf, 0) == 0
             ? LC_OK
             : failure(error, LC_ERR_TRANSPORT, NULL,
                       "cannot reclaim staged pouch store", directory);
}

static int remove_creation_directory(int fd, const char *directory, int marked,
                                     lc_error *error) {
  if ((marked && unlinkat(fd, creation_marker, 0) != 0) ||
      rmdir(directory) != 0)
    return failure(error, LC_ERR_TRANSPORT, NULL,
                   "cannot remove pouch staging directory", directory);
  return LC_OK;
}

static int create_root(const migration_path *paths, const char *directory,
                       ps_pouch_state_options *options, int fd, int *marked,
                       int *competed, char **default_key_file, lc_pouch **out,
                       lc_error *error) {
  const lc_allocator *a = paths->allocator;
  ps_pouch_state_options private_options;
  lc_pouch *pouch = NULL;
  char *stage;
  published_root_name root = {0};
  struct stat info;
  int linked = 0, rc;
  if (lstat(paths->root, &info) == 0) {
    *competed = 1;
    return LC_OK;
  }
  if (errno != ENOENT)
    return failure(error, LC_ERR_TRANSPORT, NULL, "cannot inspect pouch root",
                   paths->root);
  rc = resolve_key(&options->logical, a, 1, default_key_file, error);
  if (rc == LC_OK)
    rc = ensure_creation_marker(fd, directory, marked, error);
  if (rc != LC_OK)
    return rc;
  stage = lc_pouch_path_join(a, directory, "store");
  if (!stage)
    return failure(error, LC_ERR_NOMEM, NULL, "cannot allocate new pouch path",
                   paths->root);
  private_options = *options;
  private_options.defer_workers = 1;
  rc = ps_pouch_state_open(stage, 1, a, &private_options, &pouch, error);
  if (rc == LC_OK)
    rc = prepare_root_name(pouch, paths->root, &root, error);
  /* Commit the physical store and its root control before exposing the inode.
   * The creator holds lifetime ownership across publication. */
  if (rc == LC_OK)
    rc = ps_flush(ps_root_space(ps_pouch_state_root(pouch)), error);
  if (rc == LC_OK)
    boundary("creation-ready");
  if (rc == LC_OK)
    rc = publish_new_root(stage, paths->root, competed, &linked, error);
  if (rc == LC_OK && !linked) {
    publish_root_name(pouch, &root);
    *out = pouch;
  } else {
    discard_root_name(pouch, &root);
    lc_pouch_close(pouch);
    /* Close the staged file before unlinking its alias. NFS can otherwise
     * retain a private .nfs name until the open file is closed. */
    if (linked)
      *competed = 1;
  }
  lc_free_with_allocator(a, stage);
  return rc;
}

static int prepare_creation(const migration_path *paths,
                            ps_pouch_state_options *options, int create,
                            int *competed, char **default_key_file,
                            lc_pouch **out, lc_error *error) {
  char *directory;
  struct stat info;
  int lock = -1, fd = -1, marked, rc;
  rc = staging_sibling(paths, creation_stage_prefix, &directory, error);
  if (rc != LC_OK)
    return rc;
  /* First creation and metadata upgrades share this private destination. */
  if (!create && lstat(directory, &info) != 0) {
    rc = errno == ENOENT
             ? LC_OK
             : failure(error, LC_ERR_TRANSPORT, NULL,
                       "cannot inspect pouch staging directory", directory);
    lc_free_with_allocator(paths->allocator, directory);
    return rc;
  }
  rc = lock_destination(paths, &lock, error);
  if (rc == LC_OK)
    rc = open_creation_directory(directory, create, &fd, error);
  if (rc == LC_OK && fd >= 0) {
    rc = clear_creation_store(fd, directory, "store", paths->root, &marked,
                              error);
    if (rc == LC_OK)
      rc = clear_creation_store(fd, directory, "work", NULL, &marked, error);
    if (rc == LC_OK)
      rc = clear_creation_store(fd, directory, "upgrade", NULL, &marked, error);
    if (rc == LC_OK) {
      lc_error *cleanup_error;
      int cleaned;
      if (create)
        rc = create_root(paths, directory, options, fd, &marked, competed,
                         default_key_file, out, error);
      if (rc != LC_OK && *competed) {
        lc_error_cleanup(error);
        rc = LC_OK;
      }
      cleanup_error = rc == LC_OK ? error : NULL;
      cleaned = create
                    ? clear_creation_store(fd, directory, "store", paths->root,
                                           &marked, cleanup_error)
                    : LC_OK;
      if (cleaned == LC_OK)
        cleaned =
            remove_creation_directory(fd, directory, marked, cleanup_error);
      if (rc == LC_OK)
        rc = cleaned;
    }
    if (rc == LC_OK)
      rc = lc_pouch_path_fsync_directory(paths->parent,
                                         "cannot sync pouch creation", error);
#ifdef __APPLE__
    if (rc == LC_OK && *out)
      rc = ps_internal_sync_published_root(
          ps_root_space(ps_pouch_state_root(*out)), error);
#endif
    close(fd);
  }
  if (lock >= 0)
    close(lock);
  lc_free_with_allocator(paths->allocator, directory);
  return rc;
}

struct ps_backup_stage {
  migration_path paths;
  char *directory, *candidate, *workspace;
  const char *leaf;
  int lock, fd, marked, owned, force, preserve_access;
};

static int stage_open(const char *path, const lc_allocator *allocator,
                      const char *prefix, int destination_locked,
                      int preserve_access, ps_backup_stage **out, lc_error *e) {
  ps_backup_stage *stage;
  int rc;
  *out = NULL;
  stage = lc_calloc_with_allocator(allocator, 1, sizeof(*stage));
  if (!stage)
    return failure(e, LC_ERR_NOMEM, NULL, "cannot allocate Pouch backup stage",
                   path);
  stage->lock = stage->fd = -1;
  stage->preserve_access = preserve_access;
  stage->leaf = preserve_access ? "upgrade" : "store";
  rc = paths_open(&stage->paths, allocator, path, e);
  if (rc == LC_OK)
    rc = staging_sibling(&stage->paths, prefix, &stage->directory, e);
  if (rc == LC_OK && !destination_locked)
    rc = lock_destination(&stage->paths, &stage->lock, e);
  if (rc == LC_OK)
    rc = open_creation_directory(stage->directory, 1, &stage->fd, e);
  if (rc == LC_OK) {
    rc = clear_creation_store(stage->fd, stage->directory, stage->leaf,
                              stage->paths.root, &stage->marked, e);
    if (rc == LC_OK)
      rc = clear_creation_store(stage->fd, stage->directory, "work", NULL,
                                &stage->marked, e);
    stage->owned = rc == LC_OK;
  }
  if (rc == LC_OK)
    rc = ensure_creation_marker(stage->fd, stage->directory, &stage->marked, e);
  if (rc == LC_OK) {
    stage->candidate =
        lc_pouch_path_join(allocator, stage->directory, stage->leaf);
    stage->workspace = lc_pouch_path_join(allocator, stage->directory, "work");
    if (!stage->candidate || !stage->workspace)
      rc = failure(e, LC_ERR_NOMEM, NULL, "cannot allocate backup candidate",
                   path);
  }
  if (rc == LC_OK)
    *out = stage;
  else
    (void)ps_backup_stage_close(stage, NULL);
  return rc;
}

int ps_backup_stage_open(const char *path, const lc_allocator *allocator,
                         ps_backup_stage **out, lc_error *e) {
  return stage_open(path, allocator, ".pouch-backup-", 0, 0, out, e);
}

const char *ps_backup_stage_candidate(const ps_backup_stage *stage) {
  return stage->candidate;
}

const char *ps_backup_stage_workspace(const ps_backup_stage *stage) {
  return stage->workspace;
}

static int sync_backup_publication(const ps_backup_stage *stage, lc_error *e) {
  int rc = lc_pouch_path_fsync_directory(
      stage->paths.parent, "cannot sync Pouch publication directory", e);
#ifdef __APPLE__
  /* Flush the parent entry to media after its directory barrier. */
  if (rc == LC_OK) {
    int fd = open(stage->paths.root, O_RDWR | O_NOFOLLOW | O_CLOEXEC);
    int synced;
    if (fd < 0)
      return failure(e, LC_ERR_TRANSPORT, NULL,
                     "cannot open published Pouch file for sync",
                     strerror(errno));
    do {
      synced = fcntl(fd, F_FULLFSYNC);
    } while (synced != 0 && errno == EINTR);
    if (synced != 0)
      rc = failure(e, LC_ERR_TRANSPORT, NULL,
                   "cannot sync published Pouch file", strerror(errno));
    close(fd);
  }
#endif
  return rc;
}

int ps_backup_stage_publish(ps_backup_stage *stage, lc_error *e) {
  int competed = 0, linked, rc;
  boundary("backup-ready");
  rc = publish_new_root(stage->candidate, stage->paths.root, &competed, &linked,
                        e);
  if (competed) {
    lc_error_cleanup(e);
    return failure(e, LC_ERR_INVALID, "pouch_backup_exists",
                   "Pouch backup path already exists", stage->paths.root);
  }
  return rc == LC_OK ? sync_backup_publication(stage, e) : rc;
}

static int access_failure(lc_error *e) {
  return failure(e, LC_ERR_TRANSPORT, "pouch_upgrade_access",
                 "cannot preserve Pouch store access policy", strerror(errno));
}

#ifdef __linux__
static int read_access_attribute(int fd, const char *name,
                                 unsigned char **bytes, size_t *length,
                                 lc_error *e) {
  ssize_t actual, size = fgetxattr(fd, name, NULL, 0);
  *length = 0;
  *bytes = NULL;
  if (size < 0)
    return errno == ENODATA || errno == ENOTSUP ? LC_OK : access_failure(e);
  if (!size)
    return LC_OK;
  *bytes = lc_alloc_with_allocator(NULL, (size_t)size);
  if (!*bytes)
    return failure(e, LC_ERR_NOMEM, "pouch_upgrade_access",
                   "cannot allocate Pouch store access policy", NULL);
  actual = fgetxattr(fd, name, *bytes, (size_t)size);
  if (actual != size) {
    if (actual >= 0)
      errno = EIO;
    return access_failure(e);
  }
  *length = (size_t)size;
  return LC_OK;
}

static int copy_access_attribute(int source, int target, const char *name,
                                 lc_error *e) {
  unsigned char *original = NULL, *actual = NULL;
  size_t bytes = 0, current = 0;
  int rc = read_access_attribute(source, name, &original, &bytes, e);
  if (rc == LC_OK)
    rc = read_access_attribute(target, name, &actual, &current, e);
  if (rc == LC_OK &&
      (bytes != current || (bytes && memcmp(original, actual, bytes)))) {
    if ((bytes ? fsetxattr(target, name, original, bytes, 0)
               : fremovexattr(target, name)) != 0)
      rc = access_failure(e);
    lc_free_with_allocator(NULL, actual);
    actual = NULL;
    if (rc == LC_OK)
      rc = read_access_attribute(target, name, &actual, &current, e);
    if (rc == LC_OK &&
        (bytes != current || (bytes && memcmp(original, actual, bytes)))) {
      errno = EIO;
      rc = access_failure(e);
    }
  }
  lc_free_with_allocator(NULL, original);
  lc_free_with_allocator(NULL, actual);
  return rc;
}
#elif defined(__APPLE__)
static int copy_extended_acl(int source, int target, lc_error *e) {
  acl_t acl = acl_get_fd_np(source, ACL_TYPE_EXTENDED);
  int rc = LC_OK;
  if (!acl && errno != ENOENT && errno != ENOTSUP)
    return access_failure(e);
  if (!acl) {
    acl_t inherited = acl_get_fd_np(target, ACL_TYPE_EXTENDED);
    if (!inherited)
      return errno == ENOENT || errno == ENOTSUP ? LC_OK : access_failure(e);
    acl_free(inherited);
    acl = acl_init(0);
  }
  if (!acl || acl_set_fd_np(target, acl, ACL_TYPE_EXTENDED) != 0)
    rc = access_failure(e);
  if (acl)
    acl_free(acl);
  return rc;
}
#endif

static int preserve_access(int source, const struct stat *original,
                           const ps_backup_stage *stage, lc_error *e) {
  struct stat actual;
  mode_t mode = original->st_mode & 07777;
  int rc = LC_OK;
  int target = openat(stage->fd, stage->leaf, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
  if (target < 0)
    return access_failure(e);
  if (fstat(target, &actual) != 0 ||
      ((actual.st_uid != original->st_uid ||
        actual.st_gid != original->st_gid) &&
       fchown(target, original->st_uid, original->st_gid) != 0) ||
      fchmod(target, mode) != 0)
    rc = access_failure(e);
#ifdef __linux__
  if (rc == LC_OK)
    rc = copy_access_attribute(source, target, "system.posix_acl_access", e);
  if (rc == LC_OK)
    rc = copy_access_attribute(source, target, "system.nfs4_acl", e);
  if (rc == LC_OK)
    rc = copy_access_attribute(source, target, "security.selinux", e);
#elif defined(__APPLE__)
  if (rc == LC_OK)
    rc = copy_extended_acl(source, target, e);
#endif
  if (rc == LC_OK && fstat(target, &actual) != 0)
    rc = access_failure(e);
  if (rc == LC_OK &&
      ((actual.st_mode & 07777) != mode || actual.st_uid != original->st_uid ||
       actual.st_gid != original->st_gid)) {
    errno = EIO;
    rc = access_failure(e);
  }
  if (rc == LC_OK && fsync(target) != 0)
    rc = access_failure(e);
  close(target);
  return rc;
}

static int install_candidate(int fd, void *arg, lc_error *e) {
  ps_backup_stage *stage = arg;
  struct stat original, current;
  const char *path = stage->paths.root;
  if (fstat(fd, &original) != 0 || lstat(path, &current) != 0 ||
      original.st_ino != current.st_ino || original.st_dev != current.st_dev)
    return failure(e, LC_ERR_PENDING, "pouch_restore_target_changed",
                   "Pouch restore target pathname changed", path);
  if (original.st_nlink != 1)
    return failure(e, LC_ERR_INVALID, "pouch_restore_target_links",
                   "Pouch restore requires a destination with one link", path);
  if (stage->preserve_access) {
    int rc = preserve_access(fd, &original, stage, e);
    if (rc != LC_OK)
      return rc;
    boundary("metadata-access-ready");
  }
  return ps_application_guard_replace(fd, stage->candidate, path, stage->force,
                                      e);
}

int ps_backup_stage_replace(ps_backup_stage *stage, ps_space *space,
                            const ps_backup_cut *cut, int force, lc_error *e) {
  int rc;
  stage->force = force;
  boundary("restore-ready");
  rc = ps_backup_cut_apply(space, cut, install_candidate, stage, e);
  return rc == LC_OK ? sync_backup_publication(stage, e) : rc;
}

int ps_backup_stage_close(ps_backup_stage *stage, lc_error *e) {
  const lc_allocator *a;
  int rc = LC_OK;
  if (!stage)
    return LC_OK;
  a = stage->paths.allocator;
  if (stage->owned) {
    rc = clear_creation_store(stage->fd, stage->directory, stage->leaf,
                              stage->paths.root, &stage->marked, e);
    if (rc == LC_OK)
      rc = clear_creation_store(stage->fd, stage->directory, "work", NULL,
                                &stage->marked, e);
    if (rc == LC_OK)
      rc = remove_creation_directory(stage->fd, stage->directory, stage->marked,
                                     e);
  }
  if (stage->fd >= 0)
    close(stage->fd);
  if (stage->lock >= 0)
    close(stage->lock);
  lc_free_with_allocator(a, stage->candidate);
  lc_free_with_allocator(a, stage->workspace);
  lc_free_with_allocator(a, stage->directory);
  lc_free_with_allocator(a, stage->paths.parent);
  lc_free_with_allocator(a, stage->paths.root);
  lc_free_with_allocator(a, stage);
  return rc;
}

static int rewrite_metadata(lc_pouch *source, const char *path,
                            const char *workspace,
                            const lc_allocator *allocator,
                            const ps_pouch_state_options *requested,
                            ps_backup_view **view, ps_backup_history_gap **gaps,
                            lc_pouch **out, lc_error *e) {
  ps_pouch_state_options target_options = {0};
  lc_pouch *target = NULL;
  int rc;
  target_options.logical.single_writer_set = 1;
  target_options.logical.single_writer = 1;
  target_options.logical.query_indexing_enabled_set = 1;
  target_options.logical.background_compaction_enabled_set = 1;
  target_options.logical.compression =
      requested->logical.compression
          ? lc_pouch_compression_option(&requested->logical)
          : source->compression;
  target_options.logical.segment_target_bytes = source->segment_target_bytes;
  target_options.crypto_source = source->crypto;
  target_options.grow_on_write = 1;
  target_options.defer_workers = 1;
  target_options.seal_metadata = 1;
  rc = ps_backup_view_upgrade(
      source,
      strcmp(target_options.logical.compression, source->compression) != 0,
      view, e);
  if (rc == LC_OK)
    rc = ps_pouch_state_open(path, 1, allocator, &target_options, &target, e);
  if (rc == LC_OK)
    rc = ps_backup_root_seed(source, *view, target, workspace, gaps, e);
  if (rc == LC_OK)
    rc = ps_checkpoint(ps_root_space(ps_pouch_state_root(target)), e);
  lc_pouch_close(target);
  if (rc == LC_OK)
    rc = ps_pouch_state_open(path, 0, allocator, &target_options, out, e);
  if (rc == LC_OK &&
      !ps_space_metadata_sealed(ps_root_space(ps_pouch_state_root(*out))))
    rc = failure(e, LC_ERR_PROTOCOL, NULL,
                 "metadata rewrite did not seal the candidate", path);
  return rc;
}

int ps_pouch_metadata_upgrade(const char *path, const lc_allocator *allocator,
                              const ps_pouch_state_options *requested,
                              lc_error *e) {
  ps_pouch_state_options source_options = *requested;
  ps_backup_stage *stage = NULL;
  ps_backup_view *view = NULL;
  ps_backup_history_gap *gaps = NULL;
  lc_pouch *source = NULL, *target = NULL;
  ps_space *space;
  int rc, cleanup;
  source_options.logical.single_writer_set = 1;
  source_options.logical.single_writer = 1;
  source_options.logical.compression = NULL;
  source_options.defer_workers = 1;
  rc = stage_open(path, allocator, creation_stage_prefix, 0, 1, &stage, e);
  if (rc == LC_OK)
    rc = ps_pouch_state_open(path, 0, allocator, &source_options, &source, e);
  if (rc != LC_OK)
    goto done;
  space = ps_root_space(ps_pouch_state_root(source));
  if (ps_space_metadata_sealed(space))
    goto done;
  if (!lc_pouch_crypto_enabled(source->crypto)) {
    rc = failure(e, LC_ERR_INVALID, "pouch_root_crypto_mismatch",
                 "metadata upgrade requires an encrypted Pouch store", path);
    goto done;
  }
  boundary("metadata-source-locked");
  rc = rewrite_metadata(source, ps_backup_stage_candidate(stage),
                        ps_backup_stage_workspace(stage), allocator, requested,
                        &view, &gaps, &target, e);
  lc_pouch_close(target);
  if (rc == LC_OK) {
    boundary("metadata-candidate-ready");
    rc = ps_backup_stage_replace(stage, space, ps_backup_view_cut(view), 0, e);
  }
  if (rc == LC_OK)
    boundary("metadata-published");
done:
  ps_backup_history_gaps_close(gaps, rc == LC_OK ? source : NULL);
  ps_backup_view_close(view);
  lc_pouch_close(source);
  cleanup = ps_backup_stage_close(stage, rc == LC_OK ? e : NULL);
  return rc == LC_OK ? cleanup : rc;
}

int ps_pouch_open_managed(const char *path, const lc_allocator *allocator,
                          const lc_pouch_open_options *logical,
                          int disable_migration, lc_pouch **out,
                          lc_error *error) {
  migration_path paths = {0};
  ps_pouch_state_options options = {0};
  ps_pouch_state_options discover;
  struct stat info;
  lc_error local = {0};
  char *default_key_file = NULL;
  int create = 0, directory = 0, competed = 0, rc;
  if (!out)
    return failure(error, LC_ERR_INVALID, NULL, "pouch open requires output",
                   path);
  if (!error)
    error = &local;
  *out = NULL;
  if (logical)
    options.logical = *logical;
  options.grow_on_write = 1;
  options.seal_metadata = 1;
  options.defer_workers = 1;
  options.disable_migration = disable_migration;
  rc = ps_pouch_validate_open_options(logical, error);
  if (rc == LC_OK)
    rc = paths_open(&paths, allocator, path, error);
  if (rc == LC_OK && lstat(paths.root, &info) != 0) {
    if (errno == ENOENT)
      create = 1;
    else
      rc = failure(error, LC_ERR_TRANSPORT, NULL, "cannot inspect pouch root",
                   paths.root);
  }
  if (rc == LC_OK && create)
    rc = lc_pouch_path_ensure_directory(
        paths.parent, "cannot create pouch parent directory", error);
  if (rc == LC_OK)
    rc = prepare_creation(&paths, &options, create, &competed,
                          &default_key_file, out, error);
  if (rc == LC_OK && competed) {
    create = 0;
    rc = lstat(paths.root, &info) == 0
             ? LC_OK
             : failure(error, LC_ERR_TRANSPORT, NULL,
                       "cannot inspect competing pouch root", paths.root);
  }
  directory = rc == LC_OK && !create && S_ISDIR(info.st_mode);
  if (directory) {
    int lock;
    rc = lock_destination(&paths, &lock, error);
    if (rc == LC_OK) {
      if (lstat(paths.root, &info) != 0)
        rc = failure(error, LC_ERR_TRANSPORT, NULL,
                     "cannot recheck the pouch root before migration",
                     paths.root);
      else {
        directory = S_ISDIR(info.st_mode);
        if (directory)
          rc = migrate(&paths, &options, disable_migration, &info,
                       &default_key_file, out, error);
      }
      close(lock);
    }
  }
  if (rc == LC_OK && !create && !directory && !S_ISREG(info.st_mode))
    rc = failure(error, LC_ERR_INVALID, "pouch_migration_layout",
                 "pouch root must be a regular file or legacy directory",
                 paths.root);
  if (rc == LC_OK && !create && !directory) {
    rc = resolve_key(&options.logical, allocator, 0, &default_key_file, error);
    discover = options;
    discover.logical.compression = NULL;
    if (rc == LC_OK)
      rc = existing_root(paths.root, allocator, &discover, out, error);
    if (rc == LC_OK)
      rc = finish_migration(&paths, *out, 0, error);
  }
  if (rc == LC_OK && lc_pouch_crypto_enabled((*out)->crypto) &&
      !ps_space_metadata_sealed(ps_root_space(ps_pouch_state_root(*out)))) {
    lc_pouch_close(*out);
    *out = NULL;
    rc = ps_pouch_metadata_upgrade(paths.root, allocator, &options, error);
    if (rc == LC_OK)
      rc = existing_root(paths.root, allocator, &options, out, error);
  } else if (rc == LC_OK && !create && !directory &&
             options.logical.compression &&
             strcmp(lc_pouch_compression_option(&options.logical),
                    (*out)->compression)) {
    lc_pouch_close(*out);
    *out = NULL;
    rc = existing_root(paths.root, allocator, &options, out, error);
  }
  if (rc == LC_OK) {
    rc = lc_pouch_runtime_start_maintenance(*out, error);
    if (rc == LC_OK)
      rc = lc_pouch_runtime_start_indexing(*out, error);
  }
  if (rc != LC_OK && *out) {
    lc_pouch_close(*out);
    *out = NULL;
  }
  lc_free_with_allocator(allocator, paths.parent);
  lc_free_with_allocator(allocator, paths.root);
  lc_pouch_crypto_key_string_free(default_key_file);
  lc_error_cleanup(&local);
  return rc;
}
