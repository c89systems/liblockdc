#define _GNU_SOURCE
#define _FILE_OFFSET_BITS 64
#include "../support/lc_test_pouch_locks.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <lc/lc.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/resource.h>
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

static void check_status(int rc, lc_error *e, int line) {
  if (rc != LC_OK)
    fprintf(stderr, "guard operation on line %d failed: %d %s (%s)\n", line, rc,
            e->message ? e->message : "", e->server_code ? e->server_code : "");
  REQUIRE(rc == LC_OK);
}

#define CHECK_OK(rc, error) check_status((rc), (error), __LINE__)

static void expect(int rc, int status, const char *reason, lc_error *e) {
  if (rc != status)
    fprintf(stderr, "expected %d, got %d: %s (%s)\n", status, rc,
            e->message ? e->message : "", e->server_code ? e->server_code : "");
  REQUIRE(rc == status);
  if (reason)
    REQUIRE(e->server_code && !strcmp(e->server_code, reason));
  lc_error_cleanup(e);
}

static lc_client *open_client(const char *path, int exclusive, lc_error *e) {
  lc_client_config config;
  lc_pouch_settings settings;
  lc_client *client = NULL;
  char endpoint[1024];
  const char *endpoints[] = {endpoint};
  REQUIRE(snprintf(endpoint, sizeof(endpoint), "pouch://%s", path) <
          (int)sizeof(endpoint));
  lc_client_config_init(&config);
  lc_pouch_settings_init(&settings);
  settings.set_mask = LC_POUCH_SETTING_SINGLE_WRITER |
                      LC_POUCH_SETTING_BACKGROUND_COMPACTION |
                      LC_POUCH_SETTING_QUERY_INDEXING;
  settings.single_writer = exclusive;
  config.endpoints = endpoints;
  config.endpoint_count = 1;
  config.pouch_settings = &settings;
  CHECK_OK(lc_client_open(&config, &client, e), e);
  return client;
}

static void expect_busy(lc_client *client,
                        const lc_pouch_guard_options *options, lc_error *e) {
  lc_pouch_guard *guard = NULL;
  expect(client->pouch_guard_open(client, options, &guard, e), LC_ERR_PENDING,
         "pouch_guard_busy", e);
  REQUIRE(!guard);
}

static void invalid_requests(lc_client *client, lc_error *e) {
  static const lc_pouch_guard_options invalid[] = {
      {NULL, NULL, LC_POUCH_GUARD_USE, 0},
      {NULL, "", LC_POUCH_GUARD_USE, 0},
      {"", "session", LC_POUCH_GUARD_USE, 0},
      {NULL, "session", (lc_pouch_guard_kind)99, 0},
      {NULL, "session", LC_POUCH_GUARD_USE, 2}};
  lc_pouch_guard *guard = NULL;
  size_t i;
  for (i = 0; i < sizeof(invalid) / sizeof(*invalid); ++i) {
    expect(lc_client_pouch_guard_open(client, &invalid[i], &guard, e),
           LC_ERR_INVALID, NULL, e);
    REQUIRE(!guard);
  }
}

static void nested_metadata_guards(lc_client *client, lc_client *peer,
                                   lc_error *e) {
  /* A workspace index and session ID that both mapped to slot 482. */
  const lc_pouch_guard_options index = {
      "cai.scopes",
      "lock-74912ebeaa8d59f5487568c088b95524333ba96c6291699ee05209b86369bc38",
      LC_POUCH_GUARD_METADATA, 1};
  const lc_pouch_guard_options session = {
      "cai.sessions", "d5g0m3u2000000000f6g", LC_POUCH_GUARD_METADATA, 1};
  lc_pouch_guard *workspace_guard = NULL, *session_guard = NULL;
  CHECK_OK(client->pouch_guard_open(client, &index, &workspace_guard, e), e);
  CHECK_OK(client->pouch_guard_open(client, &session, &session_guard, e), e);
  expect_busy(peer, &index, e);
  expect_busy(peer, &session, e);
  session_guard->close(session_guard);
  workspace_guard->close(workspace_guard);
}

static void descriptor_failure(lc_client *peer,
                               const lc_pouch_guard_options *options,
                               lc_pouch_guard *owner, lc_error *e) {
  struct rlimit original, limited;
  int held[64], count = 0, fd, attempt;
  lc_pouch_guard *result = owner;
  REQUIRE(getrlimit(RLIMIT_NOFILE, &original) == 0);
  limited = original;
  if (limited.rlim_cur > sizeof(held) / sizeof(*held))
    limited.rlim_cur = sizeof(held) / sizeof(*held);
  REQUIRE(setrlimit(RLIMIT_NOFILE, &limited) == 0);
  while ((fd = dup(STDERR_FILENO)) >= 0) {
    REQUIRE(count < (int)(sizeof(held) / sizeof(*held)));
    held[count++] = fd;
  }
  REQUIRE(errno == EMFILE && count > 0);
  REQUIRE(peer->pouch_guard_open(peer, options, &result, e) ==
              LC_ERR_TRANSPORT &&
          !result);
  REQUIRE(e->detail && !strcmp(e->detail, strerror(EMFILE)));
  lc_error_cleanup(e);

  /* Every busy attempt needs the spare descriptor and must release it. */
  REQUIRE(close(held[--count]) == 0);
  for (attempt = 0; attempt < 8; ++attempt)
    expect_busy(peer, options, e);
  while (count)
    REQUIRE(close(held[--count]) == 0);
  REQUIRE(setrlimit(RLIMIT_NOFILE, &original) == 0);
  CHECK_OK(owner->check(owner, e), e);
}

static void read_signal(int fd) {
  char ready;
  REQUIRE(read(fd, &ready, 1) == 1 && ready == '1');
}

static void crash_owner(const char *path, const char *descriptor) {
  lc_error e = {0};
  lc_pouch_guard_options options = {NULL, "crash", LC_POUCH_GUARD_WRITER, 1};
  lc_pouch_guard *guard = NULL;
  lc_client *client = open_client(path, 0, &e);
  CHECK_OK(client->pouch_guard_open(client, &options, &guard, &e), &e);
  REQUIRE(write(atoi(descriptor), "1", 1) == 1);
  for (;;)
    pause();
}

static void crash_recovery(const char *program, const char *path,
                           lc_client *peer, lc_error *e) {
  lc_pouch_guard_options options = {NULL, "crash", LC_POUCH_GUARD_WRITER, 1};
  lc_pouch_guard *guard = NULL;
  int ready[2], status;
  pid_t child;
  char descriptor[24];
  REQUIRE(pipe(ready) == 0);
  snprintf(descriptor, sizeof(descriptor), "%d", ready[1]);
  child = fork();
  REQUIRE(child >= 0);
  if (!child) {
    close(ready[0]);
    execl(program, program, "--crash-owner", path, descriptor, (char *)NULL);
    _exit(127);
  }
  close(ready[1]);
  read_signal(ready[0]);
  close(ready[0]);
  expect_busy(peer, &options, e);
  REQUIRE(kill(child, SIGKILL) == 0);
  REQUIRE(waitpid(child, &status, 0) == child && WIFSIGNALED(status) &&
          WTERMSIG(status) == SIGKILL);
  CHECK_OK(peer->pouch_guard_open(peer, &options, &guard, e), e);
  lc_pouch_guard_close(guard);
}

static void inherited_guard(lc_client *peer, lc_pouch_guard_options *options,
                            lc_pouch_guard *writer, lc_error *e) {
  int ready[2], keep_alive[2], status;
  pid_t child;
  lc_pouch_guard *next = NULL;
  REQUIRE(pipe(ready) == 0 && pipe(keep_alive) == 0);
  child = fork();
  REQUIRE(child >= 0);
  if (!child) {
    close(ready[0]);
    close(keep_alive[1]);
    expect(writer->check(writer, e), LC_ERR_INVALID, "pouch_guard_inherited",
           e);
    REQUIRE(write(ready[1], "1", 1) == 1);
    read_signal(keep_alive[0]);
    _exit(0);
  }
  close(ready[1]);
  close(keep_alive[0]);
  read_signal(ready[0]);
  close(ready[0]);
  expect_busy(peer, options, e);
  writer->close(writer);
  CHECK_OK(peer->pouch_guard_open(peer, options, &next, e), e);
  next->close(next);
  REQUIRE(write(keep_alive[1], "1", 1) == 1);
  close(keep_alive[1]);
  REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
          WEXITSTATUS(status) == 0);
}

#ifdef __linux__
static void probe_directory_flock(const char *primary, const char *secondary) {
  enum { ACQUIRED = 0, CONTENDED = 2 };
  struct stat first, second;
  int fd, status;
  pid_t child;
  REQUIRE(stat(primary, &first) == 0 && stat(secondary, &second) == 0);
  REQUIRE(S_ISDIR(first.st_mode) && S_ISDIR(second.st_mode));
  puts(first.st_dev == second.st_dev && first.st_ino == second.st_ino
           ? "Both paths resolve to the same local directory inode"
           : "The paths have distinct local directory inode identities");

  fd = open(primary, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  REQUIRE(fd >= 0 && flock(fd, LOCK_EX | LOCK_NB) == 0);
  child = fork();
  REQUIRE(child >= 0);
  if (!child) {
    int other, rc, reason;
    REQUIRE(close(fd) == 0);
    other = open(secondary, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    REQUIRE(other >= 0);
    rc = flock(other, LOCK_EX | LOCK_NB);
    reason = errno;
    REQUIRE(close(other) == 0);
    if (rc == 0)
      _exit(ACQUIRED);
    REQUIRE(reason == EWOULDBLOCK || reason == EAGAIN);
    _exit(CONTENDED);
  }
  REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status));
  REQUIRE(WEXITSTATUS(status) == ACQUIRED || WEXITSTATUS(status) == CONTENDED);
  puts(WEXITSTATUS(status) == CONTENDED
           ? "Secondary directory flock was blocked"
           : "Both directory flock requests acquired ownership");
  REQUIRE(close(fd) == 0);
}

static int nfs_mounts(const char *program) {
  const char *primary = getenv("LOCKDC_NFS_ROOT");
  const char *secondary = getenv("LOCKDC_NFS_SECONDARY_ROOT");
  char directory[512], secondary_directory[512], store[600], other_store[600];
  struct stat other;
  lc_error e = {0};
  lc_client *client;
  if (!primary || !*primary || !secondary || !*secondary) {
    puts("Both NFS mount variables are required");
    return 77;
  }
  REQUIRE(strcmp(primary, secondary));
  REQUIRE(snprintf(directory, sizeof(directory), "%s/pouch-mounts-XXXXXX",
                   primary) < (int)sizeof(directory));
  REQUIRE(mkdtemp(directory));
  REQUIRE(snprintf(secondary_directory, sizeof(secondary_directory), "%s%s",
                   secondary,
                   strrchr(directory, '/')) < (int)sizeof(secondary_directory));
  probe_directory_flock(directory, secondary_directory);
  snprintf(store, sizeof(store), "%s/store", directory);
  snprintf(other_store, sizeof(other_store), "%s/store", secondary_directory);
  client = open_client(store, 0, &e);
  /* Require visibility of the existing store before the second client opens. */
  REQUIRE(stat(other_store, &other) == 0 && S_ISREG(other.st_mode));
  crash_recovery(program, other_store, client, &e);
  client->close(client);
  REQUIRE(lc_test_pouch_inventory(directory, 0));
  REQUIRE(lc_test_pouch_locks(directory, 1) == 1);
  REQUIRE(unlink(store) == 0 && rmdir(directory) == 0);
  lc_error_cleanup(&e);
  puts("Pouch guard exclusion and crash release verified across mount paths");
  return 0;
}

static void verify_nfs_lifetime(const char *path) {
  /* A separate descriptor must see a one-byte shared admission lock. */
  struct flock conflict = {0};
  int fd = open(path, O_RDWR | O_CLOEXEC);
  REQUIRE(fd >= 0);
  conflict.l_type = F_WRLCK;
  conflict.l_whence = SEEK_SET;
  conflict.l_start = 9;
  conflict.l_len = 1;
  REQUIRE(fcntl(fd, F_OFD_GETLK, &conflict) == 0);
  REQUIRE(conflict.l_type == F_RDLCK && conflict.l_start == 9 &&
          conflict.l_len == 1);
  REQUIRE(close(fd) == 0);
}
#endif

int main(int argc, char **argv) {
  lc_error e = {0};
  lc_pouch_guard_options use = {NULL, "session", LC_POUCH_GUARD_USE, 0};
  lc_pouch_guard_options deletion = {"default", "session", LC_POUCH_GUARD_USE,
                                     1};
  lc_pouch_guard_options write = {NULL, "session", LC_POUCH_GUARD_WRITER, 1};
  lc_pouch_guard_options metadata = {NULL, "session", LC_POUCH_GUARD_METADATA,
                                     1};
  lc_pouch_restore_options restore = {0};
  lc_pouch_guard *runtime, *exported, *writer, *lock;
  lc_client *client, *peer;
  const char *base;
  char directory[512], path[600], archive[600];
#ifdef __linux__
  if (argc == 2 && !strcmp(argv[1], "--nfs-mounts"))
    return nfs_mounts(argv[0]);
#endif
  if (argc == 4 && !strcmp(argv[1], "--crash-owner"))
    crash_owner(argv[2], argv[3]);
  REQUIRE(argc == 2);
  base = argv[1];
  if (!strcmp(base, "--nfs")) {
    base = getenv("LOCKDC_NFS_ROOT");
    if (!base || !*base) {
      puts("LOCKDC_NFS_ROOT is unset");
      return 77;
    }
  }
  REQUIRE(snprintf(directory, sizeof(directory), "%s/pouch-guards-XXXXXX",
                   base) < (int)sizeof(directory));
  REQUIRE(mkdtemp(directory));
  snprintf(path, sizeof(path), "%s/store", directory);
  snprintf(archive, sizeof(archive), "%s/backup", directory);
  client = open_client(path, 0, &e);
  peer = open_client(path, 0, &e);
#ifdef __linux__
  if (!strcmp(argv[1], "--nfs"))
    verify_nfs_lifetime(path);
#endif
  invalid_requests(client, &e);
  nested_metadata_guards(client, peer, &e);
  CHECK_OK(client->pouch_guard_open(client, &use, &runtime, &e), &e);
  CHECK_OK(lc_client_pouch_guard_open(peer, &use, &exported, &e), &e);
  CHECK_OK(client->pouch_guard_open(client, &write, &writer, &e), &e);
  CHECK_OK(client->pouch_guard_open(client, &metadata, &lock, &e), &e);
  expect_busy(client, &metadata, &e);
  expect_busy(client, &deletion, &e);
  expect_busy(peer, &write, &e);
  descriptor_failure(peer, &write, writer, &e);
  CHECK_OK(lock->check(lock, &e), &e);
  lc_pouch_guard_close(lock);
  runtime->close(runtime);
  expect_busy(client, &deletion, &e);
  lc_pouch_guard_close(exported);
  CHECK_OK(peer->pouch_guard_open(peer, &deletion, &lock, &e), &e);
  expect_busy(client, &use, &e);
  lock->close(lock);
  inherited_guard(peer, &write, writer, &e);
  crash_recovery(argv[0], path, peer, &e);
  REQUIRE(lc_test_pouch_inventory(directory, 0));

  CHECK_OK(client->pouch_backup(client, archive, NULL, &e), &e);
  expect(client->pouch_backup(client, archive, NULL, &e), LC_ERR_INVALID,
         "pouch_backup_exists", &e);
  CHECK_OK(client->pouch_restore(client, archive, &restore, NULL, &e), &e);
  /* The restore barrier must cover the high end of the application range. */
  CHECK_OK(peer->pouch_guard_open(peer, &metadata, &runtime, &e), &e);
  peer->close(peer);
  CHECK_OK(lc_pouch_guard_check(runtime, &e), &e);
  expect(client->pouch_restore(client, archive, &restore, NULL, &e),
         LC_ERR_PENDING, "pouch_restore_guard_busy", &e);
  CHECK_OK(lc_pouch_guard_check(runtime, &e), &e);
  restore.force = 1;
  CHECK_OK(client->pouch_restore(client, archive, &restore, NULL, &e), &e);
  expect(runtime->check(runtime, &e), LC_ERR_INVALID, "pouch_root_replaced",
         &e);
  CHECK_OK(client->pouch_guard_open(client, &deletion, &lock, &e), &e);
  lock->close(lock);
  runtime->close(runtime);
  client->close(client);

  client = open_client(path, 1, &e);
  CHECK_OK(client->pouch_guard_open(client, &write, &writer, &e), &e);
  expect_busy(client, &write, &e);
  writer->close(writer);
  client->close(client);
  REQUIRE(lc_test_pouch_inventory(directory, 1));
  REQUIRE(lc_test_pouch_locks(directory, 1) == 2);
  REQUIRE(unlink(archive) == 0 && unlink(path) == 0 && rmdir(directory) == 0);
  lc_error_cleanup(&e);
  puts("Pouch guard independence, contention, crash release and restore "
       "verified");
  return 0;
}
