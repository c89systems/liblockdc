#include "../support/lc_test_pouch_locks.h"
#include "../support/lc_test_tmp.h"
#include "backup_stage.h"
#include "lc_api_internal.h"
#include "lc_pouch_recode.h"
#include "migration.h"
#include "pouch_internal.h"
#include "root.h"
#include "root_internal.h"
#include <dirent.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/xattr.h>
#endif

#define REQUIRE(test)                                                          \
  do {                                                                         \
    if (!(test)) {                                                             \
      fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #test);               \
      abort();                                                                 \
    }                                                                          \
  } while (0)

static const char *cut;

static void crash_at(const char *phase) {
  if (!strcmp(phase, cut))
    _exit(88);
}

static void ok(int rc, lc_error *error) {
  if (rc != LC_OK)
    fprintf(stderr, "pouch error %d %s (%s)\n", rc,
            error->message ? error->message : "",
            error->detail ? error->detail : "");
  REQUIRE(rc == LC_OK);
}

static void replace(lc_pouch *pouch, const char *value, lc_error *error) {
  lc_source *body = NULL;
  lc_pouch_state_write_result result = {0};
  ok(lc_source_from_memory(value, strlen(value), &body, error), error);
  ok(lc_pouch_state_write(pouch, "default", "key", body, NULL, &result, error),
     error);
  lc_source_close(body);
  lc_pouch_state_write_result_cleanup(NULL, &result);
}

static void read_value(lc_pouch *pouch, const char *value, lc_error *error) {
  lc_pouch_state_read_result result = {0};
  char bytes[64];
  size_t length;
  ok(lc_pouch_state_read(pouch, "default", "key", &result, error), error);
  REQUIRE(result.found);
  length = result.body->read(result.body, bytes, sizeof(bytes), error);
  REQUIRE(error->code == LC_OK && length == strlen(value) &&
          !memcmp(bytes, value, length));
  lc_pouch_state_read_result_cleanup(NULL, &result);
}

static void find_sibling(const char *directory, const char *prefix, char *path,
                         size_t capacity) {
  DIR *dir = opendir(directory);
  struct dirent *entry;
  size_t count = 0;
  REQUIRE(dir != NULL);
  while ((entry = readdir(dir)) != NULL) {
    if (!strncmp(entry->d_name, prefix, strlen(prefix))) {
      int n = snprintf(path, capacity, "%s/%s", directory, entry->d_name);
      REQUIRE(n > 0 && (size_t)n < capacity);
      ++count;
    }
  }
  REQUIRE(count == 1 && closedir(dir) == 0);
}

static void require_same_entry(const char *path, const struct stat *before) {
  struct stat after;
  REQUIRE(lstat(path, &after) == 0 && after.st_mode == before->st_mode &&
          after.st_dev == before->st_dev && after.st_ino == before->st_ino);
}

#ifdef __linux__
static const char selinux_name[] = "security.selinux";
static const char original_label[] = "system_u:object_r:pouch_custom_t:s0";
static const char staging_label[] = "system_u:object_r:var_lib_t:s0";
static struct {
  int active, deny, copied;
  unsigned int writes;
  struct stat original, labelled;
} selinux_fixture;

ssize_t __real_fgetxattr(int, const char *, void *, size_t);
int __real_fsetxattr(int, const char *, const void *, size_t, int);
ssize_t __wrap_fgetxattr(int fd, const char *name, void *value, size_t size) {
  struct stat info;
  const char *label;
  size_t bytes;
  if (!selinux_fixture.active || strcmp(name, selinux_name))
    return __real_fgetxattr(fd, name, value, size);
  REQUIRE(fstat(fd, &info) == 0);
  label = (info.st_ino == selinux_fixture.original.st_ino &&
           info.st_dev == selinux_fixture.original.st_dev) ||
                  (selinux_fixture.copied &&
                   info.st_ino == selinux_fixture.labelled.st_ino &&
                   info.st_dev == selinux_fixture.labelled.st_dev)
              ? original_label
              : staging_label;
  bytes = strlen(label) + 1;
  if (value) {
    REQUIRE(size >= bytes);
    memcpy(value, label, bytes);
  }
  return (ssize_t)bytes;
}

int __wrap_fsetxattr(int fd, const char *name, const void *value, size_t size,
                     int flags) {
  struct stat info;
  if (!selinux_fixture.active || strcmp(name, selinux_name))
    return __real_fsetxattr(fd, name, value, size, flags);
  REQUIRE(fstat(fd, &info) == 0);
  REQUIRE(info.st_ino != selinux_fixture.original.st_ino ||
          info.st_dev != selinux_fixture.original.st_dev);
  REQUIRE(size == sizeof(original_label) &&
          !memcmp(value, original_label, size));
  ++selinux_fixture.writes;
  if (selinux_fixture.deny) {
    errno = EACCES;
    return -1;
  }
  selinux_fixture.labelled = info;
  selinux_fixture.copied = 1;
  return 0;
}

static void metadata_selinux(const char *base, lc_error *e) {
  char prefix[1024], pattern[1100], directory[1100], root[1200];
  ps_pouch_state_options old = {.grow_on_write = 1, .defer_workers = 1};
  lc_pouch *pouch = NULL;
  char *secret = NULL;
  REQUIRE(snprintf(prefix, sizeof(prefix), "%s/metadata-selinux-", base) <
          (int)sizeof(prefix));
  REQUIRE(snprintf(pattern, sizeof(pattern), "%sXXXXXX", prefix) <
          (int)sizeof(pattern));
  REQUIRE(lc_test_tmp_mkdtemp(pattern, directory, sizeof(directory), prefix));
  REQUIRE(snprintf(root, sizeof(root), "%s/store", directory) <
          (int)sizeof(root));
  ok(lc_pouch_crypto_generate_key_string(&secret, e), e);
  old.logical.crypto_key = secret;
  old.logical.background_compaction_enabled_set = 1;
  old.logical.query_indexing_enabled_set = 1;
  ok(ps_pouch_state_open(root, 1, NULL, &old, &pouch, e), e);
  replace(pouch, "labelled data", e);
  lc_pouch_close(pouch);
  pouch = NULL;
  REQUIRE(lstat(root, &selinux_fixture.original) == 0);
  selinux_fixture.active = 1;
  selinux_fixture.deny = 1;
  REQUIRE(ps_pouch_open_managed(root, NULL, &old.logical, 0, &pouch, e) ==
              LC_ERR_TRANSPORT &&
          !pouch && e->server_code &&
          !strcmp(e->server_code, "pouch_upgrade_access"));
  lc_error_cleanup(e);
  REQUIRE(selinux_fixture.writes == 1 && !selinux_fixture.copied);
  require_same_entry(root, &selinux_fixture.original);

  selinux_fixture.deny = 0;
  ok(ps_pouch_open_managed(root, NULL, &old.logical, 0, &pouch, e), e);
  REQUIRE(selinux_fixture.writes == 2 && selinux_fixture.copied);
  require_same_entry(root, &selinux_fixture.labelled);
  read_value(pouch, "labelled data", e);
  lc_pouch_close(pouch);
  selinux_fixture.active = 0;
  REQUIRE(lc_test_pouch_inventory(directory, 0));
  lc_test_tmp_cleanup_path(directory, prefix);
  lc_pouch_crypto_key_string_free(secret);
}
#endif

static void verify_staging_lock(const char *directory, const char *root,
                                const lc_pouch_open_options *options,
                                lc_error *e) {
  char path[1200];
  struct stat original, changed;
  lc_pouch *pouch = NULL;
  ps_backup_stage *stage = NULL;
  find_sibling(directory, LC_TEST_POUCH_LOCK_PREFIX, path, sizeof(path));
  REQUIRE(lstat(path, &original) == 0);
  REQUIRE(chmod(path, 0644) == 0 && lstat(path, &changed) == 0);
  REQUIRE(ps_backup_stage_open(root, NULL, &stage, e) == LC_ERR_INVALID &&
          !stage && e->server_code &&
          !strcmp(e->server_code, "pouch_staging_lock_layout"));
  lc_error_cleanup(e);
  require_same_entry(path, &changed);
  ok(ps_pouch_open_managed(root, NULL, options, 0, &pouch, e), e);
  read_value(pouch, "after linked creation", e);
  lc_pouch_close(pouch);
  REQUIRE(chmod(path, original.st_mode & 0777) == 0);
  require_same_entry(path, &original);

  REQUIRE(chmod(path, 0000) == 0 && lstat(path, &changed) == 0);
  REQUIRE(ps_backup_stage_open(root, NULL, &stage, e) == LC_ERR_TRANSPORT &&
          !stage && e->server_code &&
          !strcmp(e->server_code, "pouch_staging_lock_access") && e->detail &&
          !strcmp(e->detail, path));
  lc_error_cleanup(e);
  require_same_entry(path, &changed);
  REQUIRE(chmod(path, original.st_mode & 0777) == 0);
  require_same_entry(path, &original);
}

static void creation_link_recovery(const char *base, lc_error *e) {
  char prefix[1024], template[1100], directory[1100], root[1200];
  lc_pouch_open_options options = {0};
  lc_pouch *pouch = NULL;
  struct stat linked, recovered;
  pid_t child;
  int status;
  REQUIRE(snprintf(prefix, sizeof(prefix), "%s/creation-link-", base) <
          (int)sizeof(prefix));
  REQUIRE(snprintf(template, sizeof(template), "%sXXXXXX", prefix) <
          (int)sizeof(template));
  REQUIRE(lc_test_tmp_mkdtemp(template, directory, sizeof(directory), prefix));
  REQUIRE(snprintf(root, sizeof(root), "%s/store", directory) <
          (int)sizeof(root));
  options.background_compaction_enabled_set = 1;
  options.query_indexing_enabled_set = 1;
  child = fork();
  REQUIRE(child >= 0);
  if (!child) {
    ps_creation_test_link_fallback = 1;
    cut = "creation-linked";
    ps_migration_test_hook = crash_at;
    (void)ps_pouch_open_managed(root, NULL, &options, 0, &pouch, e);
    _exit(87);
  }
  REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
          WEXITSTATUS(status) == 88);
  REQUIRE(lstat(root, &linked) == 0 && linked.st_nlink == 2);
  ok(ps_pouch_open_managed(root, NULL, &options, 0, &pouch, e), e);
  REQUIRE(lstat(root, &recovered) == 0 && recovered.st_nlink == 1 &&
          recovered.st_ino == linked.st_ino);
  replace(pouch, "after linked creation", e);
  read_value(pouch, "after linked creation", e);
  lc_pouch_close(pouch);
  REQUIRE(lc_test_pouch_inventory(directory, 0));
  verify_staging_lock(directory, root, &options, e);
  lc_test_tmp_cleanup_path(directory, prefix);
}

static void require_refusal(const char *root, const lc_pouch_open_options *opts,
                            int code, const char *reason, lc_error *error) {
  lc_pouch *pouch = NULL;
  int rc = ps_pouch_open_managed(root, NULL, opts, 0, &pouch, error);
  if (rc != code)
    fprintf(stderr, "expected migration error %d, got %d (%s)\n", code, rc,
            error->message ? error->message : "");
  REQUIRE(rc == code && !pouch);
  REQUIRE(!reason ||
          (error->server_code && !strcmp(error->server_code, reason)));
  lc_error_cleanup(error);
}

static int stop_conversion(void *arg, const char *phase, lc_error *e) {
  (void)arg;
  (void)e;
  if (!strcmp(phase, "setup"))
    _exit(88);
  return LC_OK;
}

static int reject_conversion(void *arg, const char *phase, lc_error *e) {
  (void)phase;
  ++*(int *)arg;
  return lc_error_set(e, LC_ERR_PROTOCOL, 0, "unexpected conversion", NULL,
                      NULL, "pouch");
}

static void metadata_optout(const char *base, lc_error *e) {
  char prefix[1024], pattern[1100], directory[1100], root[1200];
  ps_pouch_state_options old = {0};
  lc_pouch *pouch = NULL;
  struct stat before;
  char *secret = NULL;
  pid_t child;
  int status, attempts = 0;
  REQUIRE(snprintf(prefix, sizeof(prefix), "%s/metadata-optout-", base) <
          (int)sizeof(prefix));
  REQUIRE(snprintf(pattern, sizeof(pattern), "%sXXXXXX", prefix) <
          (int)sizeof(pattern));
  REQUIRE(lc_test_tmp_mkdtemp(pattern, directory, sizeof(directory), prefix));
  REQUIRE(snprintf(root, sizeof(root), "%s/store", directory) <
          (int)sizeof(root));
  ok(lc_pouch_crypto_generate_key_string(&secret, e), e);
  old.logical.crypto_key = secret;
  old.logical.compression = "none";
  old.logical.durable_sync = 1;
  old.grow_on_write = old.defer_workers = 1;
  ok(ps_pouch_state_open(root, 1, NULL, &old, &pouch, e), e);
  replace(pouch, "before codec conversion", e);
  lc_pouch_close(pouch);
  pouch = NULL;
  child = fork();
  REQUIRE(child >= 0);
  if (!child) {
    old.logical.compression = "zlib";
    ps_root_conversion_test_hook = stop_conversion;
    ok(ps_pouch_state_open(root, 0, NULL, &old, &pouch, e), e);
    _exit(89);
  }
  REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
          WEXITSTATUS(status) == 88);
  REQUIRE(lstat(root, &before) == 0);
  old.logical.compression = NULL;
  ps_root_conversion_test_context = &attempts;
  ps_root_conversion_test_hook = reject_conversion;
  REQUIRE(ps_pouch_open_managed(root, NULL, &old.logical, 1, &pouch, e) ==
              LC_ERR_UNSUPPORTED &&
          !pouch && e->server_code &&
          !strcmp(e->server_code, "pouch_migration_disabled") && !attempts);
  ps_root_conversion_test_hook = NULL;
  ps_root_conversion_test_context = NULL;
  lc_error_cleanup(e);
  require_same_entry(root, &before);
  ok(ps_pouch_open_managed(root, NULL, &old.logical, 0, &pouch, e), e);
  read_value(pouch, "before codec conversion", e);
  lc_pouch_close(pouch);
  lc_pouch_crypto_key_string_free(secret);
  lc_test_tmp_cleanup_path(directory, prefix);
}

static void metadata_restart(const char *base, lc_error *e) {
  static const char *const cuts[] = {"metadata-candidate-ready",
                                     "metadata-access-ready",
                                     "metadata-published"};
  lc_pouch_open_options logical = {0};
  ps_pouch_state_options old = {0};
  char *secret = NULL;
  size_t i;
  ok(lc_pouch_crypto_generate_key_string(&secret, e), e);
  logical.crypto_key = secret;
  logical.background_compaction_enabled_set = 1;
  logical.query_indexing_enabled_set = 1;
  logical.durable_sync = 1;
  old.logical = logical;
  old.grow_on_write = 1;
  old.defer_workers = 1;
  for (i = 0; i < sizeof(cuts) / sizeof(cuts[0]); ++i) {
    char prefix[1024], pattern[1100], directory[1100], root[1200];
    lc_pouch *pouch = NULL;
    struct stat initial, interrupted, recovered;
    int status;
    int published = i == sizeof(cuts) / sizeof(cuts[0]) - 1;
    pid_t child;
    REQUIRE(snprintf(prefix, sizeof(prefix), "%s/metadata-restart-", base) <
            (int)sizeof(prefix));
    REQUIRE(snprintf(pattern, sizeof(pattern), "%sXXXXXX", prefix) <
            (int)sizeof(pattern));
    REQUIRE(lc_test_tmp_mkdtemp(pattern, directory, sizeof(directory), prefix));
    REQUIRE(snprintf(root, sizeof(root), "%s/store", directory) <
            (int)sizeof(root));
    ok(ps_pouch_state_open(root, 1, NULL, &old, &pouch, e), e);
    replace(pouch, "before metadata upgrade", e);
    REQUIRE(chmod(root, 0660) == 0);
#ifdef __linux__
    /* A named user with read access under a read/write ACL mask. */
    static const unsigned char access_acl[] = {
        2, 0,  0,   0,   1,   0,   6,  0, 255, 255, 255, 255, 2,   0,  4,
        0, 88, 27,  0,   0,   4,   0,  6, 0,   255, 255, 255, 255, 16, 0,
        6, 0,  255, 255, 255, 255, 32, 0, 0,   0,   255, 255, 255, 255};
    int acl_supported = setxattr(root, "system.posix_acl_access", access_acl,
                                 sizeof(access_acl), 0) == 0;
    REQUIRE(acl_supported || errno == ENOTSUP);
#endif
    REQUIRE(lstat(root, &initial) == 0);
    REQUIRE(ps_pouch_metadata_upgrade(root, NULL, &old, e) != LC_OK);
    lc_error_cleanup(e);
    require_same_entry(root, &initial);
    read_value(pouch, "before metadata upgrade", e);
    lc_pouch_close(pouch);
    pouch = NULL;
    REQUIRE(ps_pouch_open_managed(root, NULL, &logical, 1, &pouch, e) ==
                LC_ERR_UNSUPPORTED &&
            !pouch && e->server_code &&
            !strcmp(e->server_code, "pouch_migration_disabled"));
    lc_error_cleanup(e);
    require_same_entry(root, &initial);
    child = fork();
    REQUIRE(child >= 0);
    if (!child) {
      cut = cuts[i];
      ps_migration_test_hook = crash_at;
      ok(ps_pouch_open_managed(root, NULL, &logical, 0, &pouch, e), e);
      _exit(89);
    }
    REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
            WEXITSTATUS(status) == 88);
    REQUIRE(lstat(root, &interrupted) == 0);
    REQUIRE((initial.st_ino != interrupted.st_ino) == published);
    if (!published) {
      ok(ps_pouch_state_open(root, 0, NULL, &old, &pouch, e), e);
      read_value(pouch, "before metadata upgrade", e);
      replace(pouch, "old store still writable", e);
      lc_pouch_close(pouch);
    }
    ok(ps_pouch_open_managed(root, NULL, &logical, 0, &pouch, e), e);
    read_value(
        pouch,
        published ? "before metadata upgrade" : "old store still writable", e);
    lc_pouch_close(pouch);
    REQUIRE(lstat(root, &recovered) == 0 && recovered.st_ino != initial.st_ino);
    REQUIRE((recovered.st_mode & 0777) == 0660 &&
            recovered.st_uid == initial.st_uid &&
            recovered.st_gid == initial.st_gid);
#ifdef __linux__
    if (acl_supported) {
      unsigned char restored[sizeof(access_acl)];
      REQUIRE(getxattr(root, "system.posix_acl_access", restored,
                       sizeof(restored)) == (ssize_t)sizeof(restored) &&
              !memcmp(access_acl, restored, sizeof(restored)));
    }
#endif
    if (published)
      require_same_entry(root, &interrupted);
    REQUIRE(lc_test_pouch_inventory(directory, 0));
    lc_test_tmp_cleanup_path(directory, prefix);
  }
  lc_pouch_crypto_key_string_free(secret);
}

static void encrypted_exchange(const char *base, lc_error *e) {
  char prefix[1024], pattern[1100], directory[1100], root[1200];
  char *secret = NULL;
  lc_pouch_open_options logical = {0};
  ps_pouch_state_options physical = {0};
  lc_pouch *pouch = NULL;
  pid_t child;
  int status;
  REQUIRE(snprintf(prefix, sizeof(prefix), "%s/encrypted-exchange-", base) <
          (int)sizeof(prefix));
  REQUIRE(snprintf(pattern, sizeof(pattern), "%sXXXXXX", prefix) <
          (int)sizeof(pattern));
  REQUIRE(lc_test_tmp_mkdtemp(pattern, directory, sizeof(directory), prefix));
  REQUIRE(snprintf(root, sizeof(root), "%s/store", directory) <
          (int)sizeof(root));
  ok(lc_pouch_crypto_generate_key_string(&secret, e), e);
  logical.crypto_key = secret;
  logical.background_compaction_enabled_set = 1;
  logical.query_indexing_enabled_set = 1;
  logical.durable_sync = 1;
  physical.logical = logical;
  physical.defer_workers = 1;
  ok(lc_pouch_open(root, NULL, &logical, &pouch, e), e);
  replace(pouch, "encrypted import", e);
  lc_pouch_close(pouch);
  pouch = NULL;
  child = fork();
  REQUIRE(child >= 0);
  if (!child) {
    cut = "root-exchanged";
    ps_migration_test_hook = crash_at;
    ok(ps_pouch_open_managed(root, NULL, &logical, 0, &pouch, e), e);
    _exit(89);
  }
  REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
          WEXITSTATUS(status) == 88);
  /* Open exactly the file published by the interrupted exchange. */
  ok(ps_pouch_state_open(root, 0, NULL, &physical, &pouch, e), e);
  REQUIRE(ps_space_metadata_sealed(ps_root_space(ps_pouch_state_root(pouch))));
  read_value(pouch, "encrypted import", e);
  lc_pouch_close(pouch);
  ok(ps_pouch_open_managed(root, NULL, &logical, 0, &pouch, e), e);
  read_value(pouch, "encrypted import", e);
  lc_pouch_close(pouch);
  REQUIRE(lc_test_pouch_inventory(directory, 0));
  lc_pouch_crypto_key_string_free(secret);
  lc_test_tmp_cleanup_path(directory, prefix);
}

static void refuse_stage_directory(const char *root, const char *stage,
                                   const lc_pouch_open_options *opts,
                                   lc_error *error) {
  struct stat original, candidate, obstruction;
  char backup[1280];
  REQUIRE(lstat(root, &original) == 0 && S_ISDIR(original.st_mode));
  REQUIRE(lstat(stage, &candidate) == 0 && S_ISREG(candidate.st_mode));
  REQUIRE(snprintf(backup, sizeof(backup), "%s.saved", stage) <
          (int)sizeof(backup));
  REQUIRE(rename(stage, backup) == 0 && mkdir(stage, 0700) == 0);
  REQUIRE(lstat(stage, &obstruction) == 0);
  require_refusal(root, opts, LC_ERR_INVALID, "pouch_migration_layout", error);
  require_same_entry(root, &original);
  require_same_entry(stage, &obstruction);
  REQUIRE(rmdir(stage) == 0 && rename(backup, stage) == 0);
  require_same_entry(stage, &candidate);
}

static void write_receipt(const char *path, const char *value) {
  FILE *file = fopen(path, "wb");
  REQUIRE(file != NULL);
  REQUIRE(fwrite(value, 1, LC_XID_STRING_SIZE, file) == LC_XID_STRING_SIZE &&
          fclose(file) == 0);
}

static void read_receipt(const char *path, char value[LC_XID_STRING_SIZE]) {
  FILE *file = fopen(path, "rb");
  REQUIRE(file != NULL);
  REQUIRE(fread(value, 1, LC_XID_STRING_SIZE, file) == LC_XID_STRING_SIZE &&
          fgetc(file) == EOF && !ferror(file) && fclose(file) == 0);
}

static void refuse_wrong_receipt(const char *root, const char *stage,
                                 const lc_pouch_open_options *opts,
                                 lc_error *error) {
  struct stat published, retired, manifest;
  char path[1280], manifest_path[1280];
  char original[LC_XID_STRING_SIZE], wrong[LC_XID_STRING_SIZE];
  char actual[LC_XID_STRING_SIZE];
  REQUIRE(lstat(root, &published) == 0 && S_ISREG(published.st_mode));
  REQUIRE(lstat(stage, &retired) == 0 && S_ISDIR(retired.st_mode));
  REQUIRE(snprintf(manifest_path, sizeof(manifest_path), "%s/manifest", stage) <
          (int)sizeof(manifest_path));
  REQUIRE(lstat(manifest_path, &manifest) == 0);
  REQUIRE(snprintf(path, sizeof(path), "%s/%s", stage, PS_MIGRATION_RECEIPT) <
          (int)sizeof(path));
  read_receipt(path, original);
  ok(lc_xid_new(wrong, error), error);
  REQUIRE(strcmp(wrong, original));
  write_receipt(path, wrong);
  require_refusal(root, opts, LC_ERR_PROTOCOL, "pouch_migration_receipt",
                  error);
  require_same_entry(root, &published);
  require_same_entry(stage, &retired);
  require_same_entry(manifest_path, &manifest);
  read_receipt(path, actual);
  REQUIRE(!memcmp(actual, wrong, sizeof(actual)));
  write_receipt(path, original);
}

static int interrupt_recode(void *unused, int phase, lc_error *e) {
  (void)unused;
  return phase == LC_POUCH_RECODE_SEGMENT_READY
             ? lc_error_set(e, LC_ERR_PENDING, 0, "interrupted legacy recode",
                            NULL, NULL, "pouch")
             : LC_OK;
}

static void resume_legacy_recode(const char *root,
                                 const lc_pouch_open_options *options,
                                 lc_error *e) {
  lc_pouch_open_options recode = *options;
  lc_pouch *pouch = NULL;
  struct stat identity;
  recode.compression = "zlib";
  lc_pouch_recode_test_hook = interrupt_recode;
  REQUIRE(lc_pouch_open(root, NULL, &recode, &pouch, e) == LC_ERR_PENDING &&
          !pouch);
  lc_pouch_recode_test_hook = NULL;
  lc_error_cleanup(e);
  ok(ps_pouch_open_managed(root, NULL, options, 0, &pouch, e), e);
  REQUIRE(lstat(root, &identity) == 0 && S_ISREG(identity.st_mode));
  REQUIRE(!strcmp(lc_pouch_compression_mode(pouch), "zlib"));
  read_value(pouch, "before crash", e);
  lc_pouch_close(pouch);
}

int main(int argc, char **argv) {
  enum {
    CANDIDATE_READY,
    ROOT_EXCHANGED,
    LEGACY_RECEIPT_REMOVED,
    LEGACY_RETIRED
  };
  static const char *const phases[] = {
      [CANDIDATE_READY] = "candidate-ready",
      [ROOT_EXCHANGED] = "root-exchanged",
      [LEGACY_RECEIPT_REMOVED] = "legacy-receipt-removed",
      [LEGACY_RETIRED] = "legacy-retired",
  };
  const size_t phase_count = sizeof(phases) / sizeof(phases[0]);
  lc_pouch_open_options options = {0};
  lc_error error;
  lc_error_init(&error);
  options.background_compaction_enabled_set = 1;
  options.query_indexing_enabled_set = 1;
  options.durable_sync = 1;
  REQUIRE(argc == 2 || argc == 3);
  if (argc == 3) {
    if (!strcmp(argv[2], "encrypted-exchange"))
      encrypted_exchange(argv[1], &error);
    else if (!strcmp(argv[2], "metadata-optout"))
      metadata_optout(argv[1], &error);
#ifdef __linux__
    else if (!strcmp(argv[2], "metadata-selinux"))
      metadata_selinux(argv[1], &error);
#endif
    else {
      REQUIRE(!strcmp(argv[2], "metadata-access"));
      metadata_restart(argv[1], &error);
    }
    lc_error_cleanup(&error);
    return 0;
  }
  creation_link_recovery(argv[1], &error);
  for (size_t i = 0; i <= phase_count; ++i) {
    char prefix[1024], template[1100], directory[1100], root[1200];
    char stage[1200];
    lc_pouch *pouch = NULL;
    struct stat identity;
    pid_t child;
    int status;

    REQUIRE(snprintf(prefix, sizeof(prefix), "%s/migration-restart-", argv[1]) <
            (int)sizeof(prefix));
    REQUIRE(snprintf(template, sizeof(template), "%sXXXXXX", prefix) <
            (int)sizeof(template));
    REQUIRE(
        lc_test_tmp_mkdtemp(template, directory, sizeof(directory), prefix));
    REQUIRE(snprintf(root, sizeof(root), "%s/store", directory) <
            (int)sizeof(root));
    ok(lc_pouch_open(root, NULL, &options, &pouch, &error), &error);
    if (i == CANDIDATE_READY) {
      REQUIRE(lstat(root, &identity) == 0 && S_ISDIR(identity.st_mode));
      require_refusal(root, &options, LC_ERR_INVALID, NULL, &error);
      require_same_entry(root, &identity);
      REQUIRE(lc_test_pouch_inventory(directory, 0));
    }
    replace(pouch, "before crash", &error);
    lc_pouch_close(pouch);
    if (i == phase_count) {
      resume_legacy_recode(root, &options, &error);
      REQUIRE(lc_test_pouch_inventory(directory, 0));
      lc_test_tmp_cleanup_path(directory, prefix);
      continue;
    }
    child = fork();
    REQUIRE(child >= 0);
    if (!child) {
      cut = phases[i];
      ps_migration_test_hook = crash_at;
      ok(ps_pouch_open_managed(root, NULL, &options, 0, &pouch, &error),
         &error);
      _exit(89);
    }
    REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
            WEXITSTATUS(status) == 88);
    REQUIRE(lstat(root, &identity) == 0);
    if (i == CANDIDATE_READY) {
      REQUIRE(S_ISDIR(identity.st_mode));
      /* The old writer's presence lease survives its process and can remain
       * valid for three seconds after the kernel lock is released. */
      sleep(4);
      ok(lc_pouch_open(root, NULL, &options, &pouch, &error), &error);
      replace(pouch, "newer legacy write", &error);
      lc_pouch_close(pouch);
      find_sibling(directory, ".pouch-import-", stage, sizeof(stage));
      refuse_stage_directory(root, stage, &options, &error);
    } else {
      REQUIRE(S_ISREG(identity.st_mode));
      if (i == ROOT_EXCHANGED) {
        find_sibling(directory, ".pouch-import-", stage, sizeof(stage));
        refuse_wrong_receipt(root, stage, &options, &error);
      } else if (i == LEGACY_RECEIPT_REMOVED) {
        char receipt[1280];
        find_sibling(directory, ".pouch-import-", stage, sizeof(stage));
        REQUIRE(lstat(stage, &identity) == 0 && S_ISDIR(identity.st_mode));
        REQUIRE(snprintf(receipt, sizeof(receipt), "%s/%s", stage,
                         PS_MIGRATION_RECEIPT) < (int)sizeof(receipt));
        REQUIRE(lstat(receipt, &identity) != 0 && errno == ENOENT);
      } else if (i == LEGACY_RETIRED) {
        REQUIRE(lc_test_pouch_inventory(directory, 0));
      }
    }
    ok(ps_pouch_open_managed(root, NULL, &options, 0, &pouch, &error), &error);
    read_value(pouch,
               i == CANDIDATE_READY ? "newer legacy write" : "before crash",
               &error);
    lc_pouch_close(pouch);
    REQUIRE(lc_test_pouch_inventory(directory, 0));
    lc_test_tmp_cleanup_path(directory, prefix);
  }
  lc_error_cleanup(&error);
  return 0;
}
