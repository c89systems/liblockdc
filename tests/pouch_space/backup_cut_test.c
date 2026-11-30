#define _GNU_SOURCE
#include "../support/lc_test_pouch_locks.h"
#include "backup_cut.h"
#include "backup_stage.h"
#include "root.h"
#include <errno.h>
#include <fcntl.h>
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
    fprintf(stderr, "cut error %d: %s\n", rc, e->message);
  REQUIRE(rc == LC_OK);
}

typedef struct paths {
  char root[4096], candidate[4096];
} paths;

static int switch_path(int fd, void *arg, lc_error *e) {
  struct stat held, current;
  paths *p = arg;
  (void)e;
  REQUIRE(fstat(fd, &held) == 0 && lstat(p->root, &current) == 0);
  REQUIRE(held.st_ino == current.st_ino && held.st_dev == current.st_dev);
  REQUIRE(held.st_nlink == 1);
  REQUIRE(rename(p->candidate, p->root) == 0);
  return LC_OK;
}

static int unexpected(int fd, void *arg, lc_error *e) {
  (void)fd;
  (void)arg;
  (void)e;
  REQUIRE(0);
  return LC_ERR_INVALID;
}

static void write_value(ps_space *space, ps_key key, char value, lc_error *e) {
  ps_writer *writer = NULL;
  ps_ref ref;
  check(ps_begin(space, NULL, key, &writer, e), e);
  check(ps_write(writer, &value, 1, e), e);
  check(ps_publish(writer, &ref, e), e);
  ps_writer_close(writer);
}

static void peer(const paths *p, int input, int output) {
  ps_root_options options = {0};
  ps_root *root = NULL;
  ps_writer *inflight = NULL;
  ps_key staged = {0, 10, PS_STATE}, committed = {0, 11, PS_STATE};
  ps_ref ref;
  ps_space *space;
  lc_error e;
  char gate;
  lc_error_init(&e);
  options.storage.shared = 1;
  options.storage.durable_sync = 1;
  check(ps_root_open(p->root, 0, &options, &root, &e), &e);
  space = ps_root_space(root);
  check(ps_begin(space, NULL, staged, &inflight, &e), &e);
  check(ps_write(inflight, "s", 1, &e), &e);
  write_value(space, committed, 'b', &e);
  REQUIRE(write(output, "r", 1) == 1);
  REQUIRE(read(input, &gate, 1) == 1);
  REQUIRE(ps_publish(inflight, &ref, &e) != LC_OK);
  REQUIRE(e.server_code && strcmp(e.server_code, "pouch_root_replaced") == 0);
  lc_error_cleanup(&e);
  REQUIRE(ps_check(space, &e) != LC_OK);
  REQUIRE(e.server_code && strcmp(e.server_code, "pouch_root_replaced") == 0);
  lc_error_cleanup(&e);
  ps_writer_close(inflight);
  check(ps_root_close(root, &e), &e);
  lc_error_cleanup(&e);
}

static void interrupted_stage(const char *path, lc_error *e) {
  ps_backup_stage *stage = NULL;
  pid_t pid = fork();
  int status, fd;
  REQUIRE(pid >= 0);
  if (pid == 0) {
    check(ps_backup_stage_open(path, NULL, &stage, e), e);
    fd = open(ps_backup_stage_candidate(stage), O_WRONLY | O_CREAT | O_EXCL,
              0600);
    REQUIRE(fd >= 0 && write(fd, "incomplete", 10) == 10);
    close(fd);
    fd = open(ps_backup_stage_workspace(stage), O_WRONLY | O_CREAT | O_EXCL,
              0600);
    REQUIRE(fd >= 0 && write(fd, "workspace", 9) == 9);
    close(fd);
    _exit(0);
  }
  REQUIRE(waitpid(pid, &status, 0) == pid && WIFEXITED(status) &&
          WEXITSTATUS(status) == 0);
  check(ps_backup_stage_open(path, NULL, &stage, e), e);
  REQUIRE(access(ps_backup_stage_candidate(stage), F_OK) != 0 &&
          errno == ENOENT);
  REQUIRE(access(ps_backup_stage_workspace(stage), F_OK) != 0 &&
          errno == ENOENT);
  check(ps_backup_stage_close(stage, e), e);
}

int main(int argc, char **argv) {
  char directory[4096], gate, value;
  ps_root_options options = {0};
  ps_root *root = NULL, *candidate = NULL;
  ps_backup_cut before, after;
  ps_key key = {0, 9, PS_STATE};
  ps_reader *reader = NULL;
  lc_error e;
  paths p;
  pid_t pid;
  int n, status, to_peer[2], from_peer[2];
  REQUIRE(argc == 2);
  n = snprintf(directory, sizeof(directory), "%s/backup-cut.XXXXXX", argv[1]);
  REQUIRE(n > 0 && (size_t)n < sizeof(directory) && mkdtemp(directory));
  n = snprintf(p.root, sizeof(p.root), "%s/store", directory);
  REQUIRE(n > 0 && (size_t)n < sizeof(p.root));
  n = snprintf(p.candidate, sizeof(p.candidate), "%s/candidate", directory);
  REQUIRE(n > 0 && (size_t)n < sizeof(p.candidate));
  REQUIRE(pipe(to_peer) == 0 && pipe(from_peer) == 0);
  pid = fork();
  REQUIRE(pid >= 0);
  if (pid == 0) {
    close(to_peer[1]);
    close(from_peer[0]);
    REQUIRE(read(to_peer[0], &gate, 1) == 1);
    peer(&p, to_peer[0], from_peer[1]);
    _exit(0);
  }
  close(to_peer[0]);
  close(from_peer[1]);
  lc_error_init(&e);
  options.storage.shared = 1;
  options.storage.durable_sync = 1;
  check(ps_root_open(p.root, 1, &options, &root, &e), &e);
  check(ps_root_open(p.candidate, 1, &options, &candidate, &e), &e);
  write_value(ps_root_space(candidate), key, 'c', &e);
  check(ps_root_close(candidate, &e), &e);
  candidate = NULL;

  check(ps_backup_cut_capture(ps_root_space(root), &before, &e), &e);
  REQUIRE(write(to_peer[1], "o", 1) == 1);
  REQUIRE(read(from_peer[0], &gate, 1) == 1);
  REQUIRE(ps_backup_cut_apply(ps_root_space(root), &before, unexpected, NULL,
                              &e) == LC_ERR_PENDING);
  lc_error_cleanup(&e);
  check(ps_backup_cut_capture(ps_root_space(root), &after, &e), &e);
  check(ps_backup_cut_apply(ps_root_space(root), &after, switch_path, &p, &e),
        &e);
  REQUIRE(write(to_peer[1], "x", 1) == 1);
  REQUIRE(waitpid(pid, &status, 0) == pid && WIFEXITED(status) &&
          WEXITSTATUS(status) == 0);
  check(ps_root_close(root, &e), &e);
  check(ps_root_open(p.root, 0, &options, &candidate, &e), &e);
  check(ps_read_open(ps_root_space(candidate), key, NULL, &reader, &e), &e);
  check(ps_read_at(reader, 0, &value, 1, &e), &e);
  REQUIRE(value == 'c');
  ps_reader_close(reader);
  check(ps_root_close(candidate, &e), &e);
  interrupted_stage(p.root, &e);
  close(to_peer[1]);
  close(from_peer[0]);
  REQUIRE(lc_test_pouch_locks(directory, 1) == 1);
  REQUIRE(unlink(p.root) == 0 && rmdir(directory) == 0);
  lc_error_cleanup(&e);
  return 0;
}
