#define _GNU_SOURCE
#include "backup_archive.h"
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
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
    fprintf(stderr, "archive error %d: %s\n", rc, e->message);
  REQUIRE(rc == LC_OK);
}

static void clear(lc_error *e) {
  lc_error_cleanup(e);
  lc_error_init(e);
}

enum { CHUNK = 4913, CHUNKS = 131 };

static int produce(void *arg, lc_sink *sink, lc_error *e) {
  unsigned char bytes[CHUNK];
  int i;
  (void)arg;
  for (i = 0; i < CHUNKS; ++i) {
    memset(bytes, i, sizeof(bytes));
    if (!lc_sink_write(sink, bytes, sizeof(bytes), e))
      return e->code;
  }
  return LC_OK;
}

static int consume(int fd, lc_pouch_crypto *crypto, int prefix, lc_error *e) {
  unsigned char bytes[CHUNK + 1];
  ps_backup_archive *archive = NULL;
  int i, rc;
  size_t j, length;
  rc = ps_backup_archive_open(fd, crypto, &archive, e);
  for (i = 0; rc == LC_OK && i < CHUNKS - prefix; ++i) {
    length = sizeof(bytes) - 1;
    rc = ps_backup_archive_read(archive, bytes, length, e);
    for (j = 0; rc == LC_OK && j < length; ++j)
      if (bytes[j] != (unsigned char)i)
        rc = LC_ERR_PROTOCOL;
  }
  if (rc == LC_OK)
    rc = ps_backup_archive_finish(archive, e);
  ps_backup_archive_close(archive);
  return rc;
}

static void flip(int fd, off_t at) {
  unsigned char byte;
  REQUIRE(pread(fd, &byte, 1, at) == 1);
  byte ^= 1U;
  REQUIRE(pwrite(fd, &byte, 1, at) == 1);
}

static void round_trip(int fd, lc_pouch_crypto *crypto, lc_pouch_crypto *wrong,
                       lc_error *e) {
  struct stat s;
  REQUIRE(ftruncate(fd, 0) == 0);
  check(ps_backup_archive_write(fd, crypto, produce, NULL, e), e);
  REQUIRE(fstat(fd, &s) == 0 && s.st_size > 0);
  check(consume(fd, crypto, 0, e), e);
  REQUIRE(consume(fd, crypto, 1, e) != LC_OK);
  clear(e);
  if (wrong) {
    REQUIRE(s.st_size < CHUNK * CHUNKS / 4);
    REQUIRE(consume(fd, NULL, 0, e) != LC_OK);
    clear(e);
    REQUIRE(consume(fd, wrong, 0, e) != LC_OK);
    clear(e);
  }
  flip(fd, 0);
  REQUIRE(consume(fd, crypto, 0, e) != LC_OK);
  clear(e);
  flip(fd, 0);
  flip(fd, s.st_size - 1);
  REQUIRE(consume(fd, crypto, 0, e) != LC_OK);
  clear(e);
  flip(fd, s.st_size - 1);
  REQUIRE(ftruncate(fd, s.st_size + 1) == 0);
  REQUIRE(consume(fd, crypto, 0, e) != LC_OK);
  clear(e);
  REQUIRE(ftruncate(fd, s.st_size - 1) == 0);
  REQUIRE(consume(fd, crypto, 0, e) != LC_OK);
  clear(e);
}

int main(int argc, char **argv) {
  lc_error e;
  lc_pouch_crypto_open_options options = {0};
  lc_pouch_crypto *key = NULL, *wrong = NULL;
  char *key_string = NULL, *wrong_string = NULL;
  char path[4096];
  int fd, n;
  REQUIRE(argc == 2);
  n = snprintf(path, sizeof(path), "%s/archive.XXXXXX", argv[1]);
  REQUIRE(n > 0 && (size_t)n < sizeof(path));
  fd = mkstemp(path);
  REQUIRE(fd >= 0);
  REQUIRE(unlink(path) == 0);
  lc_error_init(&e);
  round_trip(fd, NULL, NULL, &e);
  check(lc_pouch_crypto_generate_key_string(&key_string, &e), &e);
  check(lc_pouch_crypto_generate_key_string(&wrong_string, &e), &e);
  options.key_string = key_string;
  options.compression_enabled = 1;
  check(lc_pouch_crypto_open(NULL, &options, &key, NULL, &e), &e);
  options.key_string = wrong_string;
  check(lc_pouch_crypto_open(NULL, &options, &wrong, NULL, &e), &e);
  round_trip(fd, key, wrong, &e);
  lc_pouch_crypto_close(wrong);
  lc_pouch_crypto_close(key);
  lc_pouch_crypto_key_string_free(wrong_string);
  lc_pouch_crypto_key_string_free(key_string);
  lc_error_cleanup(&e);
  REQUIRE(close(fd) == 0);
  return 0;
}
