#include "workspace_io.h"
#include "lc_api_internal.h"
#include "space_internal.h"
#include "wire.h"
#include <errno.h>
#include <openssl/crypto.h>
#include <openssl/rand.h>
#include <string.h>

enum {
  WORKSPACE_BLOCK = PS_PAGE + PS_METADATA_ENVELOPE_BYTES,
  WORKSPACE_DOMAIN = 7
};

typedef struct workspace_io {
  ps_metadata_codec *codec;
  unsigned char bytes[WORKSPACE_BLOCK];
} workspace_io;

static int physical_io(int fd, unsigned char *p, off_t offset, int write) {
  size_t left = WORKSPACE_BLOCK;
  while (left) {
    ssize_t n = write ? ps_native_io.write(NULL, fd, p, left, offset)
                      : ps_native_io.read(NULL, fd, p, left, offset);
    if (n < 0 && errno == EINTR)
      continue;
    if (n <= 0) {
      if (!n)
        errno = EIO;
      return -1;
    }
    offset += n;
    p += (size_t)n;
    left -= (size_t)n;
  }
  return 0;
}

static int block(workspace_io *io, int fd, uint64_t index, int write) {
  static const unsigned char zero[WORKSPACE_BLOCK] = {0};
  unsigned char identity[8];
  unsigned char *envelope = io->bytes + PS_PAGE;
  off_t physical = (off_t)(index * WORKSPACE_BLOCK);
  struct iovec part;
  int rc;
  part.iov_base = io->bytes;
  part.iov_len = PS_PAGE;
  ps_wire_put64(identity, index);
  if (!write) {
    if (physical_io(fd, io->bytes, physical, 0) != 0)
      return -1;
    /* Newly reserved blocks contain zeros until their first write. */
    if (!memcmp(io->bytes, zero, sizeof(zero)))
      return 0;
    rc = ps_metadata_unseal(io->codec, WORKSPACE_DOMAIN, identity,
                            sizeof(identity), &part, 1, envelope, NULL);
  } else
    rc = ps_metadata_seal(io->codec, WORKSPACE_DOMAIN, identity,
                          sizeof(identity), &part, 1, envelope, NULL);
  if (rc != LC_OK) {
    errno = EIO;
    return -1;
  }
  return write ? physical_io(fd, io->bytes, physical, 1) : 0;
}

static ssize_t workspace_transfer(workspace_io *io, int fd, void *bytes,
                                  size_t count, off_t offset, int write) {
  unsigned char *p = bytes;
  uint64_t at = (uint64_t)offset;
  size_t moved = 0;
  if (offset < 0 || at > PS_MAX_CAPACITY || count > PS_MAX_CAPACITY - at) {
    errno = EINVAL;
    return -1;
  }
  while (moved < count) {
    uint64_t index = at / PS_PAGE;
    size_t start = (size_t)(at % PS_PAGE);
    size_t take = PS_PAGE - start;
    if (take > count - moved)
      take = count - moved;
    if ((!write || take != PS_PAGE) && block(io, fd, index, 0) != 0)
      return -1;
    if (write) {
      memcpy(io->bytes + start, p + moved, take);
      if (block(io, fd, index, 1) != 0)
        return -1;
    } else
      memcpy(p + moved, io->bytes + start, take);
    at += take;
    moved += take;
  }
  return (ssize_t)moved;
}

static ssize_t workspace_read(void *context, int fd, void *bytes, size_t count,
                              off_t offset) {
  return workspace_transfer(context, fd, bytes, count, offset, 0);
}

static ssize_t workspace_write(void *context, int fd, const void *bytes,
                               size_t count, off_t offset) {
  return workspace_transfer(context, fd, (void *)bytes, count, offset, 1);
}

static int workspace_reserve(void *context, int fd, off_t offset, off_t bytes) {
  (void)context;
  if (offset < 0 || bytes < 0 || (uint64_t)offset > PS_MAX_CAPACITY ||
      (uint64_t)bytes > PS_MAX_CAPACITY - (uint64_t)offset ||
      offset % PS_PAGE || bytes % PS_PAGE) {
    errno = EINVAL;
    return -1;
  }
  return ps_native_io.reserve(NULL, fd, offset / PS_PAGE * WORKSPACE_BLOCK,
                              bytes / PS_PAGE * WORKSPACE_BLOCK);
}

int ps_workspace_io_open(const lc_pouch_crypto *key, ps_io *out, lc_error *e) {
  unsigned char identity[16];
  workspace_io *io;
  int rc;
  memset(out, 0, sizeof(*out));
  if (RAND_bytes(identity, sizeof(identity)) != 1)
    return lc_error_set(e, LC_ERR_TRANSPORT, 0,
                        "cannot generate Pouch workspace scope", NULL, NULL,
                        "pouch");
  io = lc_calloc_with_allocator(NULL, 1, sizeof(*io));
  if (!io)
    return lc_error_set(e, LC_ERR_NOMEM, 0,
                        "cannot allocate Pouch workspace IO", NULL, NULL,
                        "pouch");
  rc = ps_metadata_codec_open(key, identity, &io->codec, e);
  OPENSSL_cleanse(identity, sizeof(identity));
  if (rc != LC_OK) {
    lc_free_with_allocator(NULL, io);
    return rc;
  }
  out->context = io;
  out->read = workspace_read;
  out->write = workspace_write;
  out->sync = ps_native_io.sync;
  out->reserve = workspace_reserve;
  return LC_OK;
}

void ps_workspace_io_close(ps_io *ops) {
  workspace_io *io = ops->context;
  if (!io)
    return;
  ps_metadata_codec_close(io->codec);
  OPENSSL_cleanse(io->bytes, sizeof(io->bytes));
  lc_free_with_allocator(NULL, io);
  memset(ops, 0, sizeof(*ops));
}
