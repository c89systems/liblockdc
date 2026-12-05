#define _GNU_SOURCE
#define _FILE_OFFSET_BITS 64
#include "lc_pouch_record_io.h"
#include "lc_api_internal.h"
#include <errno.h>
#include <string.h>
#include <unistd.h>

#define RECORD_PARTS 15
static int io_error(lc_error *e, int rc, const char *message) {
  return lc_error_set(e, rc, 0, message, NULL, NULL, "pouch");
}
static int parts_valid(const struct iovec *parts, int count, uint64_t offset) {
  int i;
  if (!parts || count <= 0 || count > RECORD_PARTS ||
      offset > (uint64_t)LC_I64_MAX)
    return 0;
  for (i = 0; i < count; ++i) {
    if ((!parts[i].iov_base && parts[i].iov_len) ||
        parts[i].iov_len > (uint64_t)LC_I64_MAX - offset)
      return 0;
    offset += parts[i].iov_len;
  }
  return 1;
}
static int file_scalar(int fd, uint64_t offset, void *bytes, size_t count,
                       int reading, lc_error *e) {
  unsigned char *p = bytes;
  ssize_t n;
  while (count) {
    n = reading ? pread(fd, p, count, (off_t)offset) : write(fd, p, count);
    if (n < 0 && errno == EINTR)
      continue;
    if (n <= 0)
      return lc_error_set(e, reading && !n ? LC_ERR_PROTOCOL : LC_ERR_TRANSPORT,
                          0,
                          reading ? "failed to read pouch record bytes"
                                  : "failed to write pouch record bytes",
                          n < 0 ? strerror(errno) : NULL,
                          reading && !n ? "collection_corrupt" : NULL, "pouch");
    p += (size_t)n;
    count -= (size_t)n;
    offset += (size_t)n;
  }
  return LC_OK;
}
/* All parts were validated before any I/O. Keep the caller's vectors intact
 * on partial transfers, EINTR and failure. Fifteen stays within POSIX IOV_MAX.
 */
static int file_transfer(int fd, uint64_t offset, const struct iovec *parts,
                         int count, int reading, lc_error *e) {
  struct iovec pending[RECORD_PARTS];
  int first = 0;
  ssize_t n;
  size_t used;
  memcpy(pending, parts, (size_t)count * sizeof(*parts));
  while (first < count) {
    if (!pending[first].iov_len) {
      ++first;
      continue;
    }
    if (reading)
      n = preadv(fd, pending + first, count - first, (off_t)offset);
    else
      n = writev(fd, pending + first, count - first);
    if (n < 0 && errno == EINTR)
      continue;
    if (n <= 0)
      return lc_error_set(e, reading && !n ? LC_ERR_PROTOCOL : LC_ERR_TRANSPORT,
                          0,
                          reading ? "failed to read pouch record bytes"
                                  : "failed to write pouch record bytes",
                          n < 0 ? strerror(errno) : NULL,
                          reading && !n ? "collection_corrupt" : NULL, "pouch");
    offset += (size_t)n;
    used = (size_t)n;
    while (first < count && used >= pending[first].iov_len) {
      used -= pending[first].iov_len;
      ++first;
    }
    if (first < count) {
      pending[first].iov_base = (char *)pending[first].iov_base + used;
      pending[first].iov_len -= used;
    }
  }
  return LC_OK;
}
static int file_read(void *context, uint64_t offset, const struct iovec *parts,
                     int count, lc_error *e) {
  if (count == 1)
    return file_scalar((int)(intptr_t)context, offset, parts[0].iov_base,
                       parts[0].iov_len, 1, e);
  return file_transfer((int)(intptr_t)context, offset, parts, count, 1, e);
}
static int stdio_read(void *context, uint64_t offset, const struct iovec *parts,
                      int count, lc_error *e) {
  FILE *fp = context;
  off_t current = ftello(fp);
  int i;
  if (current < 0 ||
      ((uint64_t)current != offset && fseeko(fp, (off_t)offset, SEEK_SET) != 0))
    return lc_error_set(e, LC_ERR_TRANSPORT, 0,
                        "failed to seek pouch record input", strerror(errno),
                        NULL, "pouch");
  for (i = 0; i < count; ++i) {
    size_t remaining = parts[i].iov_len;
    unsigned char *p = parts[i].iov_base;
    while (remaining) {
      size_t got = fread(p, 1, remaining, fp);
      remaining -= got;
      p += got;
      if (ferror(fp)) {
        if (errno == EINTR) {
          clearerr(fp);
          continue;
        }
        return lc_error_set(e, LC_ERR_TRANSPORT, 0,
                            "failed to read pouch record input",
                            strerror(errno), NULL, "pouch");
      }
      if (!got)
        return io_error(e, LC_ERR_PROTOCOL, "pouch record input is truncated");
    }
  }
  return LC_OK;
}
lc_pouch_record_io lc_pouch_record_stdio_io(FILE *fp) {
  static const lc_pouch_record_io_ops ops = {stdio_read, NULL, NULL,
                                             NULL,       NULL, NULL};
  lc_pouch_record_io io;
  io.ops = fp != NULL ? &ops : NULL;
  io.context = fp;
  return io;
}
static int file_append(void *context, const struct iovec *parts, int count,
                       lc_error *e) {
  if (count == 1)
    return file_scalar((int)(intptr_t)context, 0, parts[0].iov_base,
                       parts[0].iov_len, 0, e);
  return file_transfer((int)(intptr_t)context, 0, parts, count, 0, e);
}
static int file_patch(void *context, uint64_t offset, const struct iovec *parts,
                      int count, lc_error *e) {
  int fd = (int)(intptr_t)context;
  if (lseek(fd, (off_t)offset, SEEK_SET) < 0)
    return lc_error_set(e, LC_ERR_TRANSPORT, 0,
                        "failed to seek pouch record patch", strerror(errno),
                        NULL, "pouch");
  if (count == 1)
    return file_scalar(fd, 0, parts[0].iov_base, parts[0].iov_len, 0, e);
  return file_transfer(fd, 0, parts, count, 0, e);
}
static int file_tail(void *context, uint64_t *out, lc_error *e) {
  off_t end = lseek((int)(intptr_t)context, 0, SEEK_END);
  if (end < 0)
    return lc_error_set(e, LC_ERR_TRANSPORT, 0,
                        "failed to seek pouch record tail", strerror(errno),
                        NULL, "pouch");
  *out = (uint64_t)end;
  return LC_OK;
}
static void file_discard(void *context, uint64_t offset) {
  int ignored, fd = (int)(intptr_t)context;
  if (offset > (uint64_t)LC_I64_MAX)
    return;
  ignored = ftruncate(fd, (off_t)offset);
  (void)ignored;
  (void)lseek(fd, (off_t)offset, SEEK_SET);
}
lc_pouch_record_io lc_pouch_record_file_io(int fd) {
  static const lc_pouch_record_io_ops ops = {
      file_read, file_append, file_patch, file_tail, file_discard, NULL};
  lc_pouch_record_io io;
  io.ops = fd == -1 ? NULL : &ops;
  io.context = (void *)(intptr_t)fd;
  return io;
}
int lc_pouch_record_io_protection(lc_pouch_record_io io,
                                  lc_pouch_record_protection *out) {
  memset(out, 0, sizeof(*out));
  if (io.ops && io.ops->protection)
    io.ops->protection(io.context, out);
  return out->transform != NULL;
}
int lc_pouch_record_check_protection(lc_pouch_record_io io,
                                     const lc_pouch_record_header *header,
                                     lc_pouch_record_protection *out,
                                     lc_error *error) {
  int sealed = (header->flags & LC_POUCH_RECORD_FLAG_SEALED_META) != 0;
  int required = (header->key_len || header->meta_len) &&
                 lc_pouch_record_io_protection(io, out);
  if (sealed == required)
    return LC_OK;
  return io_error(error, LC_ERR_PROTOCOL,
                  sealed ? "sealed record requires its Pouch metadata key"
                         : "protected Pouch record requires sealed metadata");
}
size_t lc_pouch_record_metadata_extra(lc_pouch_record_io io) {
  lc_pouch_record_protection protection;
  return lc_pouch_record_io_protection(io, &protection)
             ? LC_POUCH_METADATA_ENVELOPE_BYTES
             : 0;
}
static void metadata_put64(unsigned char *out, uint64_t value) {
  unsigned int i;
  for (i = 0; i < 8; ++i)
    out[i] = (unsigned char)(value >> (8 * i));
}
int lc_pouch_record_metadata_transform(
    const lc_pouch_record_protection *protection, int write, uint64_t offset,
    const unsigned char *header, const struct iovec *parts, size_t count,
    unsigned char *envelope, lc_error *e) {
  unsigned char aad[LC_POUCH_RECORD_HEADER_BYTES + 32];
  unsigned char *binding = aad + LC_POUCH_RECORD_HEADER_BYTES;
  memcpy(aad, header, LC_POUCH_RECORD_HEADER_BYTES);
  metadata_put64(binding, protection->owner);
  metadata_put64(binding + 8, protection->stream);
  metadata_put64(binding + 16, protection->incarnation);
  metadata_put64(binding + 24, offset);
  return protection->transform(protection->context, write, aad, sizeof(aad),
                               parts, count, envelope, e);
}
int lc_pouch_record_metadata_open(lc_pouch_record_io io, uint64_t offset,
                                  const unsigned char *header,
                                  const struct iovec *parts, size_t count,
                                  unsigned char *envelope, lc_error *e) {
  lc_pouch_record_protection protection;
  if (!lc_pouch_record_io_protection(io, &protection))
    return io_error(e, LC_ERR_PROTOCOL,
                    "sealed record requires its Pouch metadata key");
  return lc_pouch_record_metadata_transform(&protection, 0, offset, header,
                                            parts, count, envelope, e);
}
int lc_pouch_record_io_read(lc_pouch_record_io io, uint64_t offset,
                            const struct iovec *parts, int count, lc_error *e) {
  if (!io.ops || !io.ops->read || !parts_valid(parts, count, offset))
    return io_error(e, LC_ERR_INVALID, "invalid pouch record read");
  return io.ops->read(io.context, offset, parts, count, e);
}

static int read_ahead(void *context, uint64_t offset, const struct iovec *parts,
                      int count, lc_error *e) {
  lc_pouch_record_read_cache *cache = context;
  uint64_t end = offset;
  size_t start;
  int i, rc;
  for (i = 0; i < count; ++i)
    end += parts[i].iov_len;
  if (end > cache->end)
    return io_error(e, LC_ERR_PROTOCOL, "record read exceeds captured tail");
  if (end == offset)
    return LC_OK;
  if (end - offset > cache->capacity)
    return lc_pouch_record_io_read(cache->input, offset, parts, count, e);
  if (offset < cache->offset || end > cache->offset + cache->used) {
    struct iovec part;
    uint64_t remaining = cache->end - offset;
    part.iov_base = cache->bytes;
    part.iov_len =
        remaining < cache->capacity ? (size_t)remaining : cache->capacity;
    cache->used = 0;
    rc = lc_pouch_record_io_read(cache->input, offset, &part, 1, e);
    if (rc != LC_OK)
      return rc;
    cache->offset = offset;
    cache->used = part.iov_len;
  }
  start = (size_t)(offset - cache->offset);
  for (i = 0; i < count; ++i) {
    if (parts[i].iov_len)
      memcpy(parts[i].iov_base, cache->bytes + start, parts[i].iov_len);
    start += parts[i].iov_len;
  }
  return LC_OK;
}

static void cached_protection(void *context, lc_pouch_record_protection *out) {
  lc_pouch_record_read_cache *cache = context;
  (void)lc_pouch_record_io_protection(cache->input, out);
  out->admit = NULL;
  out->reserve_pending = NULL;
}

lc_pouch_record_io lc_pouch_record_read_ahead(lc_pouch_record_read_cache *cache,
                                              lc_pouch_record_io input,
                                              uint64_t end, void *bytes,
                                              size_t capacity) {
  static const lc_pouch_record_io_ops ops = {
      read_ahead, NULL, NULL, NULL, NULL, cached_protection};
  lc_pouch_record_io result;
  result.ops = &ops;
  result.context = cache;
  cache->input = input;
  cache->offset = cache->used = 0;
  cache->end = end;
  cache->bytes = bytes;
  cache->capacity = capacity;
  return result;
}

int lc_pouch_record_io_append(lc_pouch_record_io io, const struct iovec *parts,
                              int count, lc_error *e) {
  if (!io.ops || !io.ops->append || !parts_valid(parts, count, 0))
    return io_error(e, LC_ERR_INVALID, "invalid pouch record append");
  return io.ops->append(io.context, parts, count, e);
}
int lc_pouch_record_io_patch(lc_pouch_record_io io, uint64_t offset,
                             const struct iovec *parts, int count,
                             lc_error *e) {
  if (!io.ops || !io.ops->patch || !parts_valid(parts, count, offset))
    return io_error(e, LC_ERR_INVALID, "invalid pouch record patch");
  return io.ops->patch(io.context, offset, parts, count, e);
}
int lc_pouch_record_io_tail(lc_pouch_record_io io, uint64_t *out, lc_error *e) {
  if (!io.ops || !io.ops->tail || !out)
    return io_error(e, LC_ERR_INVALID, "invalid pouch record tail");
  return io.ops->tail(io.context, out, e);
}
static size_t span_read(lc_source *source, void *bytes, size_t capacity,
                        lc_error *e) {
  lc_pouch_record_span *span = source->impl;
  uint64_t remaining = span->length - (span->offset - span->start);
  size_t take = span->prefix_size - span->prefix_used;
  struct iovec part;
  if (capacity > remaining)
    capacity = (size_t)remaining;
  if (take > capacity)
    take = capacity;
  if (take) {
    memmove(bytes, span->prefix + span->prefix_used, take);
    span->prefix_used += take;
    span->offset += take;
    return take;
  }
  if (!capacity)
    return 0U;
  part.iov_base = bytes;
  part.iov_len = capacity;
  if (lc_pouch_record_io_read(span->input, span->offset, &part, 1, e) != LC_OK)
    return 0U;
  span->offset += capacity;
  return capacity;
}
static int span_reset(lc_source *source, lc_error *e) {
  lc_pouch_record_span *span = source->impl;
  (void)e;
  if (span->prefix_used) {
    span->prefix = NULL;
    span->prefix_size = span->prefix_used = 0U;
  }
  span->offset = span->start;
  return LC_OK;
}
int lc_pouch_record_span_bind(lc_pouch_record_span *span,
                              lc_pouch_record_io input, uint64_t start,
                              uint64_t length, const void *prefix,
                              size_t prefix_size, lc_error *e) {
  if (!span || !input.ops || !input.ops->read || start > (uint64_t)LC_I64_MAX ||
      length > (uint64_t)LC_I64_MAX - start || prefix_size > length ||
      (!prefix && prefix_size))
    return io_error(e, LC_ERR_INVALID, "invalid pouch encoded range");
  memset(span, 0, sizeof(*span));
  span->source.impl = span;
  span->source.read = span_read;
  span->source.reset = span_reset;
  span->input = input;
  span->prefix = prefix;
  span->prefix_size = prefix_size;
  span->start = span->offset = start;
  span->length = length;
  return LC_OK;
}
static int encode(unsigned char type, const void *key, size_t key_bytes,
                  const void *meta, size_t meta_bytes, uint64_t payload,
                  unsigned long crc, unsigned long flags, unsigned char *wire,
                  lc_error *e) {
  lc_pouch_record_header h;
  if ((!key && key_bytes) || (!meta && meta_bytes) ||
      key_bytes > 0xffffffffUL || meta_bytes > 0xffffffffUL)
    return io_error(e, LC_ERR_INVALID, "invalid pouch record prefix");
  memset(&h, 0, sizeof(h));
  h.type = type;
  h.flags = flags;
  h.key_len = (unsigned long)key_bytes;
  h.meta_len = (unsigned long)meta_bytes;
  h.payload_len = payload;
  h.payload_crc = crc;
  lc_pouch_record_header_encode(&h, wire);
  return LC_OK;
}
typedef struct record_prefix {
  struct iovec parts[3];
  unsigned char header[LC_POUCH_RECORD_HEADER_BYTES];
  unsigned char envelope[LC_POUCH_METADATA_ENVELOPE_BYTES];
  unsigned char local[768];
  unsigned char *heap;
  int reserved;
} record_prefix;

static int prepare_prefix(lc_pouch_record_io io, record_prefix *prefix,
                          unsigned char type, const void *key, size_t keys,
                          const void *meta, size_t metadata, uint64_t payload,
                          unsigned long crc, unsigned long flags, int admit,
                          uint64_t offset, lc_error *e) {
  lc_pouch_record_protection protection;
  struct iovec body;
  unsigned char *bytes;
  int sealed =
      (keys || metadata) && lc_pouch_record_io_protection(io, &protection);
  int rc;
  prefix->heap = NULL;
  prefix->reserved = 0;
  if (sealed)
    flags |= LC_POUCH_RECORD_FLAG_SEALED_META;
  rc = encode(type, key, keys, meta, metadata, payload, crc, flags,
              prefix->header, e);
  if (rc != LC_OK)
    return rc;
  prefix->parts[0].iov_base = prefix->header;
  prefix->parts[0].iov_len = sizeof(prefix->header);
  if (!sealed) {
    prefix->parts[1].iov_base = (void *)key;
    prefix->parts[1].iov_len = keys;
    prefix->parts[2].iov_base = (void *)meta;
    prefix->parts[2].iov_len = metadata;
    return LC_OK;
  }
  if (metadata > (size_t)-1 - keys)
    return io_error(e, LC_ERR_INVALID, "sealed record prefix exceeds bounds");
  if (admit && !(flags & LC_POUCH_RECORD_FLAG_PENDING)) {
    rc = lc_pouch_record_io_tail(io, &offset, e);
    if (rc != LC_OK)
      return rc;
  }
  if (admit && protection.admit) {
    rc = protection.admit(io.context, prefix->header, key, meta, e);
    if (rc != LC_OK)
      return rc;
  }
  body.iov_len = keys + metadata;
  if (admit && (flags & LC_POUCH_RECORD_FLAG_PENDING) &&
      protection.reserve_pending &&
      body.iov_len <=
          (size_t)-1 - sizeof(prefix->header) - sizeof(prefix->envelope)) {
    prefix->reserved = 1;
    return protection.reserve_pending(
        io.context,
        sizeof(prefix->header) + body.iov_len + sizeof(prefix->envelope), e);
  }
  bytes = prefix->local;
  if (body.iov_len > sizeof(prefix->local)) {
    prefix->heap = lc_alloc_with_allocator(NULL, body.iov_len);
    bytes = prefix->heap;
    if (!bytes)
      return io_error(e, LC_ERR_NOMEM, "cannot allocate sealed record prefix");
  }
  body.iov_base = bytes;
  prefix->parts[1] = body;
  prefix->parts[2].iov_base = prefix->envelope;
  prefix->parts[2].iov_len = sizeof(prefix->envelope);
  if (flags & LC_POUCH_RECORD_FLAG_PENDING) {
    /* Pending records cannot be read. Reserve the wire span with zeros and
     * seal it once, immediately before publishing the final header. */
    memset(bytes, 0, body.iov_len);
    memset(prefix->envelope, 0, sizeof(prefix->envelope));
    return LC_OK;
  }
  if (keys)
    memcpy(bytes, key, keys);
  if (metadata)
    memcpy(bytes + keys, meta, metadata);
  return lc_pouch_record_metadata_transform(
      &protection, 1, offset, prefix->header, &body, 1, prefix->envelope, e);
}
int lc_pouch_record_write_prefix(lc_pouch_record_io io, unsigned char type,
                                 const void *key, size_t key_bytes,
                                 const void *meta, size_t meta_bytes,
                                 uint64_t payload, unsigned long crc,
                                 unsigned long flags, lc_error *e) {
  record_prefix prefix;
  int rc = prepare_prefix(io, &prefix, type, key, key_bytes, meta, meta_bytes,
                          payload, crc, flags, 1, 0, e);
  if (rc == LC_OK && !prefix.reserved)
    rc = lc_pouch_record_io_append(io, prefix.parts, 3, e);
  lc_free_with_allocator(NULL, prefix.heap);
  return rc;
}
int lc_pouch_record_finalize(lc_pouch_record_io io, uint64_t offset,
                             unsigned char type, const void *key,
                             size_t key_bytes, const void *meta,
                             size_t meta_bytes, uint64_t payload,
                             unsigned long crc, lc_error *e) {
  record_prefix prefix;
  size_t fixed = LC_POUCH_RECORD_HEADER_BYTES;
  int rc;
  if (key_bytes || meta_bytes)
    fixed += lc_pouch_record_metadata_extra(io);
  if (offset > (uint64_t)LC_I64_MAX - fixed ||
      key_bytes > (uint64_t)LC_I64_MAX - offset - fixed ||
      meta_bytes > (uint64_t)LC_I64_MAX - offset - fixed - key_bytes)
    return io_error(e, LC_ERR_INVALID,
                    "pouch record finalization exceeds range");
  rc = prepare_prefix(io, &prefix, type, key, key_bytes, meta, meta_bytes,
                      payload, crc, 0, 0, offset, e);
  if (rc == LC_OK && (key_bytes || meta_bytes))
    rc = lc_pouch_record_io_patch(io, offset + sizeof(prefix.header),
                                  prefix.parts + 1, 2, e);
  if (rc == LC_OK)
    rc = lc_pouch_record_io_patch(io, offset, prefix.parts, 1, e);
  lc_free_with_allocator(NULL, prefix.heap);
  return rc;
}
