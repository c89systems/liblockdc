#include "../support/lc_test_pouch_locks.h"
#include "../support/lc_test_tmp.h"
#include <errno.h>
#include <lc/lc.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#define REQUIRE(test)                                                          \
  do {                                                                         \
    if (!(test)) {                                                             \
      fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #test);               \
      abort();                                                                 \
    }                                                                          \
  } while (0)

static const char *cut;
static const char archived[] = "\"archived\"";
static const char before_restore[] = "\"before restore\"";
static const char recovered[] = "\"recovered\"";

/* The test library exposes a pause point for synchronizing the processes. */
extern void (*ps_migration_test_hook)(const char *phase);

static void ok(int rc, lc_error *error) {
  if (rc != LC_OK)
    fprintf(stderr, "pouch error %d %s (%s)\n", rc,
            error->message ? error->message : "",
            error->server_code ? error->server_code : "");
  REQUIRE(rc == LC_OK);
}

static lc_client *open_client(const char *root, lc_error *error) {
  char endpoint[1240];
  const char *endpoints[] = {endpoint};
  lc_client_config config;
  lc_pouch_settings settings;
  lc_client *client = NULL;
  REQUIRE(snprintf(endpoint, sizeof(endpoint), "pouch://%s", root) <
          (int)sizeof(endpoint));
  lc_client_config_init(&config);
  lc_pouch_settings_init(&settings);
  settings.set_mask =
      LC_POUCH_SETTING_SINGLE_WRITER | LC_POUCH_SETTING_BACKGROUND_COMPACTION |
      LC_POUCH_SETTING_QUERY_INDEXING | LC_POUCH_SETTING_DURABLE_SYNC;
  settings.durable_sync = 1;
  config.endpoints = endpoints;
  config.endpoint_count = 1;
  config.pouch_settings = &settings;
  ok(lc_client_open(&config, &client, error), error);
  return client;
}

static void replace(lc_client *client, const char *value, lc_error *error) {
  lc_acquire_req request;
  lc_lease *lease = NULL;
  lc_source *body = NULL;
  lc_acquire_req_init(&request);
  request.key = "key";
  request.owner = "nfs-staging";
  request.ttl_seconds = 30;
  ok(lc_acquire(client, &request, &lease, error), error);
  ok(lc_source_from_memory(value, strlen(value), &body, error), error);
  ok(lc_lease_update(lease, body, NULL, error), error);
  lc_source_close(body);
  ok(lc_lease_release(lease, NULL, error), error);
}

static void read_value(lc_client *client, const char *value, lc_error *error) {
  lc_get_opts options;
  lc_get_res result = {0};
  lc_sink *sink = NULL;
  const void *bytes;
  size_t length;
  lc_get_opts_init(&options);
  options.public_read = 1;
  ok(lc_sink_to_memory(&sink, error), error);
  ok(lc_get(client, "key", &options, sink, &result, error), error);
  ok(lc_sink_memory_bytes(sink, &bytes, &length, error), error);
  REQUIRE(!result.no_content && length == strlen(value) &&
          !memcmp(bytes, value, length));
  lc_get_res_cleanup(&result);
  lc_sink_close(sink);
}

typedef enum nfs_operation {
  CREATE_ROOT,
  WRITE_BACKUP,
  RESTORE_ROOT
} nfs_operation;

typedef struct nfs_paths {
  char root[1200], archive[1200];
} nfs_paths;

static int staging_signal;

static void stop_at(const char *phase) {
  if (strcmp(phase, cut))
    return;
  REQUIRE(write(staging_signal, "s", 1) == 1);
  for (;;)
    pause();
}

static void signal_entry(const char *phase) {
  if (!strcmp(phase, "staging-waiting"))
    REQUIRE(write(staging_signal, "w", 1) == 1);
  if (!strcmp(phase, "staging-locked"))
    REQUIRE(write(staging_signal, "l", 1) == 1);
}

static pid_t stage_on(nfs_operation operation, const nfs_paths *paths,
                      int owner, int *notify_fd) {
  static const char *const cuts[] = {
      [CREATE_ROOT] = "creation-ready",
      [WRITE_BACKUP] = "backup-ready",
      [RESTORE_ROOT] = "restore-ready",
  };
  int pipefd[2];
  pid_t child;
  REQUIRE(pipe(pipefd) == 0);
  child = fork();
  REQUIRE(child >= 0);
  if (!child) {
    lc_client *client;
    lc_pouch_restore_options restore = {0};
    lc_error error = {0};
    close(pipefd[0]);
    staging_signal = pipefd[1];
    cut = cuts[operation];
    ps_migration_test_hook = owner ? stop_at : signal_entry;
    client = open_client(paths->root, &error);
    if (operation == WRITE_BACKUP)
      ok(client->pouch_backup(client, paths->archive, NULL, &error), &error);
    if (operation == RESTORE_ROOT) {
      restore.replace_existing = 1;
      ok(client->pouch_restore(client, paths->archive, &restore, NULL, &error),
         &error);
    }
    lc_client_close(client);
    lc_error_cleanup(&error);
    _exit(0);
  }
  close(pipefd[1]);
  *notify_fd = pipefd[0];
  return child;
}

static int receive_signal(int fd, int timeout) {
  struct pollfd pending = {fd, POLLIN, 0};
  unsigned char ch;
  int ready;
  do {
    ready = poll(&pending, 1, timeout);
  } while (ready < 0 && errno == EINTR);
  REQUIRE(ready >= 0);
  return ready > 0 && read(fd, &ch, 1) == 1 ? ch : -1;
}

static void stage_paths(nfs_paths *paths, const char *directory) {
  REQUIRE(snprintf(paths->root, sizeof(paths->root), "%s/store", directory) <
          (int)sizeof(paths->root));
  REQUIRE(snprintf(paths->archive, sizeof(paths->archive), "%s/backup",
                   directory) < (int)sizeof(paths->archive));
}

static int nfs_staging(const char *name) {
  const char *primary = getenv("LOCKDC_NFS_ROOT");
  const char *secondary = getenv("LOCKDC_NFS_SECONDARY_ROOT");
  char prefix[1024], template[1100], directory[1100], peer[1100];
  nfs_paths first, second;
  struct stat local, remote;
  lc_client *client;
  lc_pouch_restore_options restore = {0};
  lc_error e = {0};
  pid_t holder, waiter;
  int held, waited, status, early;
  nfs_operation operation;
  if (!primary || !*primary || !secondary || !*secondary) {
    puts("Both NFS mount variables are required");
    return 77;
  }
  REQUIRE(stat(primary, &local) == 0 && stat(secondary, &remote) == 0);
  if (local.st_dev == remote.st_dev) {
    puts("This test requires separate NFS client mounts");
    return 77;
  }
  REQUIRE(snprintf(prefix, sizeof(prefix), "%s/pouch-stage-", primary) <
          (int)sizeof(prefix));
  REQUIRE(snprintf(template, sizeof(template), "%sXXXXXX", prefix) <
          (int)sizeof(template));
  REQUIRE(lc_test_tmp_mkdtemp(template, directory, sizeof(directory), prefix));
  REQUIRE(snprintf(peer, sizeof(peer), "%s%s", secondary,
                   strrchr(directory, '/')) < (int)sizeof(peer));
  stage_paths(&first, directory);
  stage_paths(&second, peer);
  if (!strcmp(name, "create"))
    operation = CREATE_ROOT;
  else if (!strcmp(name, "backup"))
    operation = WRITE_BACKUP;
  else {
    REQUIRE(!strcmp(name, "restore"));
    operation = RESTORE_ROOT;
  }
  if (operation != CREATE_ROOT) {
    client = open_client(first.root, &e);
    replace(client, archived, &e);
    if (operation == RESTORE_ROOT) {
      ok(client->pouch_backup(client, first.archive, NULL, &e), &e);
      replace(client, before_restore, &e);
    }
    lc_client_close(client);
  }

  holder = stage_on(operation, &first, 1, &held);
  REQUIRE(receive_signal(held, 10000) == 's');
  close(held);
  if (operation == RESTORE_ROOT) {
    client = open_client(second.root, &e);
    read_value(client, before_restore, &e);
    lc_client_close(client);
  }
  waiter = stage_on(operation, &second, 0, &waited);
  REQUIRE(receive_signal(waited, 10000) == 'w');
  early = receive_signal(waited, 1000);
  REQUIRE(kill(holder, SIGKILL) == 0);
  REQUIRE(waitpid(holder, &status, 0) == holder && WIFSIGNALED(status));
  if (early == 'l') {
    close(waited);
    REQUIRE(waitpid(waiter, &status, 0) == waiter);
    lc_test_tmp_cleanup_path(directory, prefix);
    fprintf(stderr, "%s entered staging while the other client owned it\n",
            name);
    return 1;
  }
  REQUIRE(early == -1 && receive_signal(waited, 10000) == 'l');
  close(waited);
  REQUIRE(waitpid(waiter, &status, 0) == waiter && WIFEXITED(status) &&
          WEXITSTATUS(status) == 0);
  client = open_client(first.root, &e);
  if (operation == CREATE_ROOT)
    replace(client, recovered, &e);
  if (operation == WRITE_BACKUP) {
    replace(client, before_restore, &e);
    restore.replace_existing = 1;
    ok(client->pouch_restore(client, first.archive, &restore, NULL, &e), &e);
  }
  read_value(client, operation == CREATE_ROOT ? recovered : archived, &e);
  lc_client_close(client);
  lc_error_cleanup(&e);
  REQUIRE(lc_test_pouch_inventory(directory, operation != CREATE_ROOT));
  lc_test_tmp_cleanup_path(directory, prefix);
  printf("%s staging excluded its peer and recovered after SIGKILL\n", name);
  return 0;
}

int main(int argc, char **argv) {
  REQUIRE(argc == 2);
  return nfs_staging(argv[1]);
}
