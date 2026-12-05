#include "metadata_value.h"
#include "lc_api_internal.h"
#include "revision.h"
#include "space_internal.h"
#include "wire.h"
#include <openssl/crypto.h>
#include <string.h>

enum {
  VALUE_DOMAIN = 4,
  FRAME_PAYLOAD = PS_CHUNK - PS_METADATA_ENVELOPE_BYTES
};

typedef struct metadata_writer {
  ps_writer *writer;
  ps_metadata_codec *codec;
  unsigned char *frame;
  unsigned char binding[44];
  uint64_t bound, index;
  size_t pending;
  int failed;
} metadata_writer;

static int failure(lc_error *e, int code, const char *message) {
  return lc_error_set(e, code, 0, message, NULL, NULL, "pouch-metadata");
}

static size_t frame_capacity(uint64_t bytes) {
  return bytes < FRAME_PAYLOAD ? (size_t)bytes + PS_METADATA_ENVELOPE_BYTES
                               : PS_CHUNK;
}

static void bind_value(unsigned char binding[44], ps_key key,
                       const ps_ref *ref) {
  ps_wire_put64(binding, key.owner);
  ps_wire_put64(binding + 8, key.key);
  ps_wire_put32(binding + 16, key.kind);
  ps_wire_put64(binding + 20, ref->incarnation);
}

static void bind_frame(unsigned char binding[44], uint64_t index,
                       size_t bytes) {
  ps_wire_put64(binding + 28, index);
  ps_wire_put64(binding + 36, (uint64_t)bytes);
}

int ps_metadata_value_bound(ps_space *space, uint64_t bound, uint64_t *stored,
                            lc_error *e) {
  uint64_t frames;
  if (ps_space_metadata_sealed(space)) {
    frames = bound / FRAME_PAYLOAD + (bound % FRAME_PAYLOAD != 0);
    if (frames > (LC_U64_MAX - bound) / PS_METADATA_ENVELOPE_BYTES)
      return failure(e, LC_ERR_INVALID, "Pouch metadata value exceeds bounds");
    bound += frames * PS_METADATA_ENVELOPE_BYTES;
  }
  *stored = bound;
  return LC_OK;
}
int ps_metadata_value_plan(ps_space *space, ps_budget_plan *plan,
                           uint64_t bound, lc_error *e) {
  int rc = ps_metadata_value_bound(space, bound, &bound, e);
  return rc == LC_OK ? ps_budget_plan_value_bound(plan, bound, e) : rc;
}

int ps_metadata_value_size(ps_space *space, uint64_t stored, uint64_t *plain,
                           lc_error *e) {
  uint64_t tail;
  *plain = stored;
  if (!ps_space_metadata_sealed(space))
    return LC_OK;
  tail = stored % PS_CHUNK;
  if (tail && tail <= PS_METADATA_ENVELOPE_BYTES)
    return failure(e, LC_ERR_PROTOCOL,
                   "Pouch metadata value has a short frame");
  *plain = stored / PS_CHUNK * FRAME_PAYLOAD +
           (tail ? tail - PS_METADATA_ENVELOPE_BYTES : 0);
  return LC_OK;
}

static int flush_frame(metadata_writer *writer, lc_error *e) {
  struct iovec payload;
  int rc;
  if (!writer->pending)
    return LC_OK;
  bind_frame(writer->binding, writer->index, writer->pending);
  payload.iov_base = writer->frame;
  payload.iov_len = writer->pending;
  rc = ps_metadata_seal(writer->codec, VALUE_DOMAIN, writer->binding,
                        sizeof(writer->binding), &payload, 1,
                        writer->frame + writer->pending, e);
  if (rc == LC_OK)
    rc = ps_write(writer->writer, writer->frame,
                  writer->pending + PS_METADATA_ENVELOPE_BYTES, e);
  if (rc == LC_OK) {
    writer->pending = 0;
    ++writer->index;
  }
  return rc;
}

static int value_write(lc_sink *sink, const void *bytes, size_t length,
                       lc_error *e) {
  metadata_writer *writer = sink->impl;
  const unsigned char *input = bytes;
  size_t take;
  int rc = LC_OK;
  if (writer->failed)
    return 0;
  if (length > writer->bound) {
    writer->failed =
        failure(e, LC_ERR_INVALID, "metadata producer exceeds admitted bound");
    return 0;
  }
  writer->bound -= length;
  if (!writer->codec)
    rc = ps_write(writer->writer, bytes, length, e);
  else {
    while (length && rc == LC_OK) {
      take = FRAME_PAYLOAD - writer->pending;
      if (take > length)
        take = length;
      memcpy(writer->frame + writer->pending, input, take);
      writer->pending += take;
      input += take;
      length -= take;
      if (writer->pending == FRAME_PAYLOAD)
        rc = flush_frame(writer, e);
    }
  }
  writer->failed = rc;
  return rc == LC_OK;
}

int ps_metadata_value_produce(ps_space *space, ps_key key, ps_writer *physical,
                              uint64_t bound,
                              lc_pouch_crypto_producer_fn produce, void *arg,
                              lc_error *e) {
  metadata_writer writer = {0};
  lc_sink sink = {0};
  ps_ref ref;
  uint64_t current;
  int rc = LC_OK;
  writer.writer = physical;
  writer.bound = bound;
  sink.impl = &writer;
  sink.write = value_write;
  if (ps_space_metadata_sealed(space)) {
    rc = ps_revision_writer_info(physical, &ref, &current, e);
    if (rc == LC_OK && current)
      rc = failure(e, LC_ERR_INVALID, "metadata value requires a new writer");
    if (rc == LC_OK)
      rc = ps_internal_metadata_borrow(space, &writer.codec, e);
    if (rc == LC_OK) {
      writer.frame = lc_alloc_with_allocator(NULL, frame_capacity(bound));
      if (!writer.frame)
        rc = failure(e, LC_ERR_NOMEM, "cannot allocate metadata write frame");
      bind_value(writer.binding, key, &ref);
    }
  }
  if (rc == LC_OK)
    rc = produce(arg, &sink, e);
  if (rc == LC_OK)
    rc = writer.failed;
  if (rc == LC_OK && writer.codec)
    rc = flush_frame(&writer, e);
  if (writer.frame) {
    OPENSSL_cleanse(writer.frame, frame_capacity(bound));
    lc_free_with_allocator(NULL, writer.frame);
  }
  ps_internal_metadata_return(space, writer.codec);
  return rc;
}

typedef struct metadata_parts {
  const struct iovec *parts;
  size_t count;
} metadata_parts;

static int produce_parts(void *context, lc_sink *sink, lc_error *e) {
  const metadata_parts *value = context;
  size_t i;
  for (i = 0; i < value->count; ++i) {
    const struct iovec *part = &value->parts[i];
    if (!lc_sink_write(sink, part->iov_base, part->iov_len, e))
      return e && e->code != LC_OK ? e->code : LC_ERR_TRANSPORT;
  }
  return LC_OK;
}

int ps_metadata_value_write(ps_space *space, ps_key key, ps_writer *writer,
                            const struct iovec *parts, size_t count,
                            lc_error *e) {
  metadata_parts value;
  uint64_t bytes = 0;
  size_t i;
  for (i = 0; i < count; ++i) {
    if (parts[i].iov_len > LC_U64_MAX - bytes)
      return failure(e, LC_ERR_INVALID, "Pouch metadata value exceeds bounds");
    bytes += parts[i].iov_len;
  }
  value.parts = parts;
  value.count = count;
  return ps_metadata_value_produce(space, key, writer, bytes, produce_parts,
                                   &value, e);
}

int ps_metadata_value_reader_init(ps_metadata_value_reader *value,
                                  ps_space *space, ps_key key,
                                  ps_reader *reader, lc_error *e) {
  ps_ref ref;
  memset(value, 0, sizeof(*value));
  value->reader = reader;
  if (ps_space_metadata_sealed(space)) {
    value->sealed_space = space;
    value->cached = LC_U64_MAX;
    ps_read_reference(reader, &ref);
    bind_value(value->binding, key, &ref);
  }
  return ps_metadata_value_size(space, ps_read_size(reader), &value->bytes, e);
}

static int load_frame(ps_metadata_value_reader *value, uint64_t index,
                      lc_error *e) {
  uint64_t remaining = value->bytes - index * FRAME_PAYLOAD;
  struct iovec payload;
  int rc = LC_OK;
  if (index == value->cached)
    return LC_OK;
  value->cached = LC_U64_MAX;
  if (!value->frame) {
    value->frame = lc_alloc_with_allocator(NULL, frame_capacity(value->bytes));
    if (!value->frame)
      return failure(e, LC_ERR_NOMEM, "cannot allocate metadata read frame");
  }
  if (!value->codec)
    rc = ps_internal_metadata_borrow(value->sealed_space, &value->codec, e);
  payload.iov_base = value->frame;
  payload.iov_len =
      remaining < FRAME_PAYLOAD ? (size_t)remaining : FRAME_PAYLOAD;
  if (rc == LC_OK)
    rc = ps_read_at(value->reader, index * PS_CHUNK, value->frame,
                    payload.iov_len + PS_METADATA_ENVELOPE_BYTES, e);
  if (rc == LC_OK) {
    bind_frame(value->binding, index, payload.iov_len);
    rc = ps_metadata_unseal(value->codec, VALUE_DOMAIN, value->binding,
                            sizeof(value->binding), &payload, 1,
                            value->frame + payload.iov_len, e);
  }
  if (rc == LC_OK)
    value->cached = index;
  return rc;
}

int ps_metadata_value_read_at(ps_metadata_value_reader *value, uint64_t offset,
                              void *bytes, size_t length, lc_error *e) {
  unsigned char *out = bytes;
  uint64_t index;
  size_t skip, take;
  int rc;
  if (!value->sealed_space)
    return ps_read_at(value->reader, offset, bytes, length, e);
  if (offset > value->bytes || length > value->bytes - offset)
    return failure(e, LC_ERR_PROTOCOL, "metadata read exceeds its value");
  while (length) {
    index = offset / FRAME_PAYLOAD;
    skip = (size_t)(offset % FRAME_PAYLOAD);
    take = FRAME_PAYLOAD - skip;
    if (take > length)
      take = length;
    rc = load_frame(value, index, e);
    if (rc != LC_OK)
      return rc;
    memcpy(out, value->frame + skip, take);
    out += take;
    offset += take;
    length -= take;
  }
  return LC_OK;
}

void ps_metadata_value_reader_cleanup(ps_metadata_value_reader *value) {
  ps_internal_metadata_return(value->sealed_space, value->codec);
  if (value->frame) {
    OPENSSL_cleanse(value->frame, frame_capacity(value->bytes));
    lc_free_with_allocator(NULL, value->frame);
  }
}

static int value_parts(void *context, uint64_t offset,
                       const struct iovec *parts, int count, lc_error *e) {
  ps_metadata_value_reader *value = context;
  int i, rc = LC_OK;
  for (i = 0; rc == LC_OK && i < count; ++i) {
    rc = ps_metadata_value_read_at(value, offset, parts[i].iov_base,
                                   parts[i].iov_len, e);
    offset += parts[i].iov_len;
  }
  return rc;
}
lc_pouch_record_io ps_metadata_value_input(ps_metadata_value_reader *value) {
  static const lc_pouch_record_io_ops ops = {value_parts, NULL, NULL,
                                             NULL,        NULL, NULL};
  lc_pouch_record_io io;
  io.ops = &ops;
  io.context = value;
  return io;
}
