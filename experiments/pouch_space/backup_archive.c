#define _POSIX_C_SOURCE 200809L
#include "backup_archive.h"
#include "crc.h"
#include "lc_api_internal.h"
#include "wire.h"
#include <errno.h>
#include <sys/stat.h>
#include <unistd.h>

enum {
  HEADER_BYTES = 256,
  DESCRIPTOR_OFFSET = 32,
  HEADER_CRC_OFFSET = 252,
  ARCHIVE_VERSION = 1
};
static const unsigned char magic[8] = "LCPBACK";
static const char context[] = "lockdc/pouch/backup/archive/v1";

struct ps_backup_archive {
  int fd;
  uint64_t stored_size, stored_read, plain_left;
  uint32_t stored_crc, expected_crc;
  lc_source *encoded, *decoded;
  lc_pouch_crypto_reader *reader;
};

static int archive_error(lc_error *e, int code, int system,
                         const char *message) {
  return lc_error_set(e, code, (long)system, message, NULL, NULL, "pouch");
}

static int header_io(int fd, unsigned char *header, int write, lc_error *e) {
  size_t at = 0;
  ssize_t n;
  while (at < HEADER_BYTES) {
    n = write ? pwrite(fd, header + at, HEADER_BYTES - at, (off_t)at)
              : pread(fd, header + at, HEADER_BYTES - at, (off_t)at);
    if (n < 0 && errno == EINTR)
      continue;
    if (n <= 0)
      return archive_error(e,
                           n < 0 || write ? LC_ERR_TRANSPORT : LC_ERR_PROTOCOL,
                           n < 0 ? errno : 0,
                           write ? "cannot write the Pouch backup header"
                                 : "cannot read the Pouch backup header");
    at += (size_t)n;
  }
  return LC_OK;
}

int ps_backup_archive_write(int fd, lc_pouch_crypto *crypto,
                            lc_pouch_crypto_producer_fn producer, void *arg,
                            lc_error *e) {
  unsigned char header[HEADER_BYTES] = {0};
  lc_pouch_crypto_writer *writer = NULL;
  const char *descriptor = NULL;
  unsigned long crc;
  uint64_t plain_size, stored_size;
  size_t descriptor_size;
  struct stat s;
  int rc;
  if (fd < 0 || !producer)
    return archive_error(e, LC_ERR_INVALID, 0, "invalid Pouch backup output");
  if (fstat(fd, &s) < 0)
    return archive_error(e, LC_ERR_TRANSPORT, errno,
                         "cannot inspect the Pouch backup output");
  if (!S_ISREG(s.st_mode) || s.st_size != 0)
    return archive_error(e, LC_ERR_INVALID, 0,
                         "Pouch backup output requires a new regular file");
  if (lseek(fd, HEADER_BYTES, SEEK_SET) < 0)
    return archive_error(e, LC_ERR_TRANSPORT, errno,
                         "cannot position the Pouch backup output");
  rc = lc_pouch_crypto_writer_open(crypto, context, fd, 1, &writer, e);
  if (rc == LC_OK)
    rc = producer(arg, lc_pouch_crypto_writer_sink(writer), e);
  if (rc == LC_OK && e && e->code != LC_OK)
    rc = e->code;
  if (rc == LC_OK)
    rc = lc_pouch_crypto_writer_finish_borrowed(
        writer, &plain_size, &stored_size, &crc, &descriptor, e);
  if (rc == LC_OK) {
    descriptor_size = descriptor ? strlen(descriptor) : 0;
    if (descriptor_size >= HEADER_CRC_OFFSET - DESCRIPTOR_OFFSET)
      rc = archive_error(e, LC_ERR_INVALID, 0,
                         "Pouch backup codec descriptor exceeds its header");
    else {
      memcpy(header, magic, sizeof(magic));
      ps_wire_put32(header + 8, ARCHIVE_VERSION);
      ps_wire_put64(header + 12, stored_size);
      ps_wire_put64(header + 20, plain_size);
      ps_wire_put32(header + 28, (uint32_t)crc);
      if (descriptor_size)
        memcpy(header + DESCRIPTOR_OFFSET, descriptor, descriptor_size);
      ps_wire_put32(header + HEADER_CRC_OFFSET,
                    ps_crc32(0, header, HEADER_CRC_OFFSET));
      rc = header_io(fd, header, 1, e);
    }
  }
  lc_pouch_crypto_writer_close(writer);
  return rc;
}

static size_t read_encoded(void *arg, void *bytes, size_t size, lc_error *e) {
  ps_backup_archive *a = arg;
  uint64_t available = a->stored_size - a->stored_read;
  ssize_t n;
  if (size > available)
    size = (size_t)available;
  if (size == 0)
    return 0;
  /* Limit platform I/O and make progress even for a large caller buffer. */
  if (size > 65536)
    size = 65536;
  do {
    n = pread(a->fd, bytes, size, (off_t)(HEADER_BYTES + a->stored_read));
  } while (n < 0 && errno == EINTR);
  if (n <= 0) {
    archive_error(e, n < 0 ? LC_ERR_TRANSPORT : LC_ERR_PROTOCOL,
                  n < 0 ? errno : 0, "cannot read the Pouch backup payload");
    return 0;
  }
  a->stored_read += (uint64_t)n;
  a->stored_crc = ps_crc32(a->stored_crc, bytes, (size_t)n);
  return (size_t)n;
}

static int rewind_encoded(void *arg, lc_error *e) {
  ps_backup_archive *a = arg;
  (void)e;
  a->stored_read = 0;
  a->stored_crc = 0;
  return LC_OK;
}

int ps_backup_archive_open(int fd, lc_pouch_crypto *crypto,
                           ps_backup_archive **out, lc_error *e) {
  unsigned char header[HEADER_BYTES];
  ps_backup_archive *a;
  const char *descriptor;
  struct stat s;
  int rc;
  if (out)
    *out = NULL;
  if (fd < 0 || !out)
    return archive_error(e, LC_ERR_INVALID, 0, "invalid Pouch backup input");
  if (fstat(fd, &s) < 0)
    return archive_error(e, LC_ERR_TRANSPORT, errno,
                         "cannot inspect the Pouch backup file");
  if (!S_ISREG(s.st_mode) || s.st_size < HEADER_BYTES)
    return archive_error(e, LC_ERR_PROTOCOL, 0,
                         "Pouch backup file is missing its complete header");
  rc = header_io(fd, header, 0, e);
  if (rc != LC_OK)
    return rc;
  if (memcmp(header, magic, sizeof(magic)) != 0 ||
      ps_wire_get32(header + HEADER_CRC_OFFSET) !=
          ps_crc32(0, header, HEADER_CRC_OFFSET) ||
      !memchr(header + DESCRIPTOR_OFFSET, 0,
              HEADER_CRC_OFFSET - DESCRIPTOR_OFFSET))
    return archive_error(e, LC_ERR_PROTOCOL, 0, "invalid Pouch backup header");
  if (ps_wire_get32(header + 8) != ARCHIVE_VERSION)
    return archive_error(e, LC_ERR_PROTOCOL, 0,
                         "unsupported Pouch backup format version");
  if (ps_wire_get64(header + 12) != (uint64_t)s.st_size - HEADER_BYTES)
    return archive_error(e, LC_ERR_PROTOCOL, 0,
                         "Pouch backup file and header lengths differ");
  a = lc_calloc_with_allocator(NULL, 1, sizeof(*a));
  if (!a)
    return archive_error(e, LC_ERR_NOMEM, 0, "cannot allocate backup reader");
  a->fd = fd;
  a->stored_size = ps_wire_get64(header + 12);
  a->plain_left = ps_wire_get64(header + 20);
  a->expected_crc = ps_wire_get32(header + 28);
  descriptor = (const char *)header + DESCRIPTOR_OFFSET;
  rc = lc_source_from_callbacks(read_encoded, rewind_encoded, NULL, a,
                                &a->encoded, e);
  if (rc == LC_OK)
    rc = lc_pouch_crypto_reader_open(crypto, &a->reader, e);
  if (rc == LC_OK)
    rc = lc_pouch_crypto_reader_verify(a->reader, descriptor, context, e);
  if (rc == LC_OK)
    rc = lc_pouch_crypto_reader_bind_source(a->reader, context, context,
                                            a->encoded, a->stored_size,
                                            descriptor, &a->decoded, e);
  if (rc != LC_OK)
    ps_backup_archive_close(a);
  else
    *out = a;
  return rc;
}

int ps_backup_archive_read(ps_backup_archive *a, void *bytes, size_t size,
                           lc_error *e) {
  unsigned char *next = bytes;
  size_t n;
  if (size > a->plain_left)
    return archive_error(e, LC_ERR_PROTOCOL, 0,
                         "Pouch backup record exceeds its payload boundary");
  while (size) {
    n = lc_source_read(a->decoded, next, size, e);
    if (e && e->code != LC_OK)
      return e->code;
    if (!n)
      return archive_error(e, LC_ERR_PROTOCOL, 0,
                           "Pouch backup payload ended within a record");
    next += n;
    size -= n;
    a->plain_left -= n;
  }
  return LC_OK;
}

int ps_backup_archive_finish(ps_backup_archive *a, lc_error *e) {
  unsigned char extra;
  size_t n;
  if (a->plain_left != 0)
    return archive_error(e, LC_ERR_PROTOCOL, 0,
                         "Pouch backup payload has unconsumed records");
  n = lc_source_read(a->decoded, &extra, 1, e);
  if (e && e->code != LC_OK)
    return e->code;
  if (n || a->stored_read != a->stored_size || a->stored_crc != a->expected_crc)
    return archive_error(e, LC_ERR_PROTOCOL, 0,
                         "Pouch backup payload failed its terminal check");
  return LC_OK;
}

void ps_backup_archive_close(ps_backup_archive *a) {
  if (!a)
    return;
  lc_pouch_crypto_reader_close(a->reader);
  lc_source_close(a->encoded);
  lc_free_with_allocator(NULL, a);
}
