#ifndef LC_TEST_POUCH_LOCKS_H
#define LC_TEST_POUCH_LOCKS_H

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define LC_TEST_POUCH_LOCK_PREFIX ".pouch-lock-"

/* Validate or remove the retained locks in a private test fixture. */
static inline int lc_test_pouch_locks(const char *path, int remove) {
  DIR *dir = opendir(path);
  struct dirent *entry;
  int count = 0;
  if (!dir)
    return -1;
  for (;;) {
    struct stat info;
    errno = 0;
    entry = readdir(dir);
    if (!entry) {
      if (errno)
        count = -1;
      break;
    }
    if (strncmp(entry->d_name, LC_TEST_POUCH_LOCK_PREFIX,
                sizeof(LC_TEST_POUCH_LOCK_PREFIX) - 1) != 0)
      continue;
    if (fstatat(dirfd(dir), entry->d_name, &info, AT_SYMLINK_NOFOLLOW) != 0 ||
        !S_ISREG(info.st_mode) || (info.st_mode & 0077) || info.st_size != 0 ||
        info.st_nlink != 1 ||
        (remove && unlinkat(dirfd(dir), entry->d_name, 0))) {
      count = -1;
      break;
    }
    ++count;
  }
  return closedir(dir) == 0 ? count : -1;
}

static inline int lc_test_pouch_inventory(const char *path, int has_archive) {
  DIR *dir = opendir(path);
  struct dirent *entry;
  int count = 0, expected = has_archive ? 2 : 1;
  if (!dir)
    return 0;
  while ((entry = readdir(dir)) != NULL) {
    if (!strcmp(entry->d_name, ".") || !strcmp(entry->d_name, "..") ||
        !strcmp(entry->d_name, ".liblockdc-test-tmp-owner") ||
        !strncmp(entry->d_name, LC_TEST_POUCH_LOCK_PREFIX,
                 sizeof(LC_TEST_POUCH_LOCK_PREFIX) - 1))
      continue;
    if (strcmp(entry->d_name, "store") &&
        (!has_archive || strcmp(entry->d_name, "backup"))) {
      count = -1;
      break;
    }
    ++count;
  }
  return closedir(dir) == 0 && count == expected &&
         lc_test_pouch_locks(path, 0) == expected;
}

#endif
