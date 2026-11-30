#define _GNU_SOURCE
#define _FILE_OFFSET_BITS 64
#include "application_guard.h"
#include "lc_api_internal.h"
#include "lc_intcompat.h"
#include "root_internal.h"
#include "space_internal.h"
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

/* Use the gap above the last complete stream incarnation grant. A single
 * exclusive lock over this band fences all application guards at cutover. */
#define APPLICATION_GUARD_KIND_SLOTS ((uint64_t)1 << 30)
#define APPLICATION_GUARD_SLOTS                                                \
  ((LC_POUCH_GUARD_METADATA + 1) * APPLICATION_GUARD_KIND_SLOTS)
#define APPLICATION_GUARD_BASE                                                 \
  (PS_NAMESPACE_WAITER_BASE - APPLICATION_GUARD_SLOTS)

typedef char application_guards_fit_above_stream_locks
    [APPLICATION_GUARD_BASE >= PS_MAX_CAPACITY + PS_MAX_INCARNATION ? 1 : -1];

typedef struct application_guard {
  lc_pouch_guard public;
  int fd;
  char *path;
  struct application_guard *next;
} application_guard;

/* A separate open file description per handle gives same-process and peer
 * callers identical contention. Close inherited copies before returning from
 * fork, so a child cannot prolong the parent's application ownership. */
static pthread_once_t initialize = PTHREAD_ONCE_INIT;
static pthread_mutex_t registry = PTHREAD_MUTEX_INITIALIZER;
static application_guard *active;
static int fork_error;

static void before_fork(void) { pthread_mutex_lock(&registry); }
static void after_fork(void) { pthread_mutex_unlock(&registry); }

static void child_after_fork(void) {
  application_guard *guard;
  for (guard = active; guard; guard = guard->next) {
    close(guard->fd);
    guard->fd = -1;
  }
  active = NULL;
  after_fork();
}

static void initialize_registry(void) {
  fork_error = pthread_atfork(before_fork, after_fork, child_after_fork);
}

static int failure(lc_error *e, int code, const char *reason,
                   const char *message, int system_error) {
  return lc_error_set(e, code, 0, message,
                      system_error ? strerror(system_error) : NULL, reason,
                      "pouch");
}

static int open_description(application_guard *guard, const char *path,
                            lc_error *e) {
  int rc = pthread_once(&initialize, initialize_registry);
  if (rc || fork_error)
    return failure(e, LC_ERR_TRANSPORT, NULL,
                   "cannot initialize Pouch application guard lifetime",
                   rc ? rc : fork_error);
  pthread_mutex_lock(&registry);
  guard->fd = open(path, O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
  rc = guard->fd < 0 ? errno : 0;
  if (!rc) {
    guard->next = active;
    active = guard;
  }
  pthread_mutex_unlock(&registry);
  if (rc == ENOENT)
    return failure(e, LC_ERR_INVALID, "pouch_root_replaced",
                   "Pouch guard root pathname changed", 0);
  return rc ? failure(e, LC_ERR_TRANSPORT, NULL,
                      "cannot open Pouch application guard descriptor", rc)
            : LC_OK;
}

static void close_description(application_guard *guard) {
  application_guard **link;
  if (guard->fd < 0)
    return;
  pthread_mutex_lock(&registry);
  for (link = &active; *link != guard; link = &(*link)->next)
    ;
  *link = guard->next;
  close(guard->fd);
  guard->fd = -1;
  pthread_mutex_unlock(&registry);
}

static int lock_range(int fd, uint64_t offset, uint64_t length, int exclusive,
                      const char *reason, const char *busy, lc_error *e) {
  struct flock request = {0};
  int rc;
  request.l_type = exclusive ? F_WRLCK : F_RDLCK;
  request.l_whence = SEEK_SET;
  request.l_start = (off_t)offset;
  request.l_len = (off_t)length;
  do {
    rc = fcntl(fd, F_OFD_SETLK, &request);
  } while (rc < 0 && errno == EINTR);
  if (rc == 0)
    return LC_OK;
  if (errno == EAGAIN || errno == EACCES)
    return failure(e, LC_ERR_PENDING, reason, busy, 0);
  return failure(e, LC_ERR_TRANSPORT, NULL,
                 "cannot lock Pouch application guard range", errno);
}

static int same_file(const struct stat *a, const struct stat *b) {
  return a->st_dev == b->st_dev && a->st_ino == b->st_ino;
}

static int verify_path(int fd, const char *path, lc_error *e) {
  struct stat opened, named;
  if (fd < 0)
    return failure(e, LC_ERR_INVALID, "pouch_guard_inherited",
                   "an inherited Pouch guard cannot be used", 0);
  if (fstat(fd, &opened) != 0)
    return failure(e, LC_ERR_TRANSPORT, NULL,
                   "cannot inspect Pouch guard descriptor", errno);
  if (lstat(path, &named) == 0) {
    if (same_file(&opened, &named))
      return LC_OK;
  } else if (errno != ENOENT)
    return failure(e, LC_ERR_TRANSPORT, NULL,
                   "cannot inspect Pouch guard root pathname", errno);
  return failure(e, LC_ERR_INVALID, "pouch_root_replaced",
                 "Pouch guard root was replaced; reacquire the guard", 0);
}

int lc_pouch_guard_check(lc_pouch_guard *self, lc_error *e) {
  application_guard *guard = (application_guard *)self;
  return guard ? verify_path(guard->fd, guard->path, e)
               : failure(e, LC_ERR_INVALID, NULL,
                         "a Pouch application guard is required", 0);
}

void lc_pouch_guard_close(lc_pouch_guard *self) {
  application_guard *guard = (application_guard *)self;
  if (!guard)
    return;
  close_description(guard);
  lc_free_with_allocator(NULL, guard->path);
  lc_free_with_allocator(NULL, guard);
}

int ps_application_guard_open(ps_space *space, const char *path, const char *ns,
                              const lc_pouch_guard_options *options,
                              lc_pouch_guard **out, lc_error *e) {
  application_guard *guard;
  uint64_t hash, offset;
  int rc;
  guard = lc_calloc_with_allocator(NULL, 1, sizeof(*guard));
  if (!guard)
    return failure(e, LC_ERR_NOMEM, NULL,
                   "cannot allocate Pouch application guard", 0);
  guard->fd = -1;
  guard->public.check = lc_pouch_guard_check;
  guard->public.close = lc_pouch_guard_close;
  guard->path = lc_strdup_with_allocator(NULL, path);
  if (!guard->path) {
    lc_pouch_guard_close(&guard->public);
    return failure(e, LC_ERR_NOMEM, NULL,
                   "cannot retain Pouch guard root pathname", 0);
  }
  hash = ps_namespace_name_hash(ns);
  hash ^= ps_namespace_name_hash(options->key) +
          LC_U64_WORDS(0x9e3779b9UL, 0x7f4a7c15UL) + (hash << 6) + (hash >> 2);
  offset = APPLICATION_GUARD_BASE +
           (unsigned)options->kind * APPLICATION_GUARD_KIND_SLOTS +
           hash % APPLICATION_GUARD_KIND_SLOTS;
  rc = open_description(guard, path, e);
  if (rc == LC_OK)
    rc = lock_range(guard->fd, offset, 1, options->exclusive,
                    "pouch_guard_busy", "Pouch application guard is busy", e);
  if (rc == LC_OK)
    rc = verify_path(space->fd, path, e);
  if (rc == LC_OK)
    rc = lc_pouch_guard_check(&guard->public, e);
  if (rc == LC_OK)
    *out = &guard->public;
  else
    lc_pouch_guard_close(&guard->public);
  return rc;
}

int ps_application_guard_replace(int original, const char *candidate,
                                 const char *path, int force, lc_error *e) {
  application_guard barrier = {{0}, -1, NULL, NULL};
  int rc = LC_OK;
  if (!force) {
    rc = open_description(&barrier, path, e);
    if (rc == LC_OK)
      rc = lock_range(barrier.fd, APPLICATION_GUARD_BASE,
                      APPLICATION_GUARD_SLOTS, 1, "pouch_restore_guard_busy",
                      "Pouch restore would replace active application guards",
                      e);
    if (rc == LC_OK)
      rc = verify_path(barrier.fd, path, e);
  }
  if (rc == LC_OK)
    rc = verify_path(original, path, e);
  if (rc == LC_OK && rename(candidate, path) != 0)
    rc = failure(e, LC_ERR_TRANSPORT, NULL,
                 "cannot install restored Pouch root", errno);
  close_description(&barrier);
  return rc;
}
