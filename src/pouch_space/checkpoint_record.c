#include "checkpoint_record.h"
#include "lc_api_internal.h"
#include "record_io.h"
#include "space_internal.h"
#include <string.h>

static int invalid(lc_error *e, int code, const char *message) {
  return lc_error_set(e, code, 0, message, NULL, NULL, "pouch");
}
static int metadata_append(void *context, const struct iovec *parts, int count,
                           lc_error *e) {
  ps_checkpoint_record *record = context;
  size_t length = record->length;
  unsigned char *bytes;
  int i;
  for (i = 0; i < count; ++i) {
    if (parts[i].iov_len > (size_t)-1 - length)
      return invalid(e, LC_ERR_INVALID,
                     "canonical metadata exceeds local memory bounds");
    length += parts[i].iov_len;
  }
  if (length == record->length)
    return LC_OK;
  bytes = record->bytes ? lc_realloc_with_allocator(&record->allocator,
                                                    record->bytes, length)
                        : lc_alloc_with_allocator(&record->allocator, length);
  if (!bytes)
    return invalid(e, LC_ERR_NOMEM, "cannot allocate canonical metadata");
  record->bytes = bytes;
  for (i = 0; i < count; ++i) {
    if (parts[i].iov_len)
      memcpy(record->bytes + record->length, parts[i].iov_base,
             parts[i].iov_len);
    record->length += parts[i].iov_len;
  }
  return LC_OK;
}
static int metadata_tail(void *context, uint64_t *tail, lc_error *e) {
  ps_checkpoint_record *record = context;
  (void)e;
  *tail = record->length;
  return LC_OK;
}
static void metadata_discard(void *context, uint64_t offset) {
  ps_checkpoint_record *record = context;
  record->length = (size_t)offset;
}
void ps_checkpoint_record_close(ps_checkpoint_record *record) {
  if (!record)
    return;
  lc_free_with_allocator(&record->allocator, record->bytes);
  memset(record, 0, sizeof(*record));
}
int ps_checkpoint_record_encode(const lc_allocator *allocator,
                                const lc_pouch_state_entry *entry,
                                ps_checkpoint_record *out, lc_error *e) {
  lc_allocator fallback = {0};
  lc_pouch_record_io io;
  int rc;
  static const lc_pouch_record_io_ops ops = {
      NULL, metadata_append, NULL, metadata_tail, metadata_discard, NULL};
  if (!entry || !out)
    return invalid(e, LC_ERR_INVALID,
                   "canonical metadata encoding requires entry and output");
  memset(out, 0, sizeof(*out));
  if (!allocator)
    allocator = &fallback;
  out->allocator = *allocator;
  io.ops = &ops;
  io.context = out;
  rc = lc_pouch_state_record_write_snapshot(allocator, io, NULL, entry, NULL,
                                            NULL, 0, e);
  if (rc != LC_OK)
    ps_checkpoint_record_close(out);
  else
    out->deletion_bytes = lc_pouch_state_entry_delete_bytes(entry);
  return rc;
}
int ps_checkpoint_record_plan(ps_space *space, ps_budget_plan *plan,
                              unsigned int kind, uint64_t bytes, int bound,
                              size_t inline_limit, lc_error *e) {
  int rc = LC_OK;
  if (bytes > inline_limit)
    rc = ps_metadata_value_bound(space, bytes, &bytes, e);
  return rc == LC_OK ? ps_budget_plan_key_slot(plan, kind, bytes, bound,
                                               inline_limit, e)
                     : rc;
}
static int produce_record(void *context, lc_sink *sink, lc_error *e) {
  const ps_checkpoint_record *record = context;
  if (lc_sink_write(sink, record->bytes, record->length, e))
    return LC_OK;
  return e && e->code != LC_OK ? e->code : LC_ERR_TRANSPORT;
}
int ps_checkpoint_record_write(ps_space *space, ps_budget *budget, ps_key key,
                               const ps_checkpoint_record *record,
                               size_t inline_limit, ps_writer **out,
                               lc_error *e) {
  ps_writer *writer = NULL;
  int rc;
  if (out)
    *out = NULL;
  if (!record || !record->bytes || !record->length || !out ||
      (key.kind != PS_KEY_METADATA && key.kind != PS_KEY_DECISION))
    return invalid(e, LC_ERR_INVALID,
                   "checkpoint output requires canonical slot and bytes");
  if (record->length <= inline_limit)
    rc = ps_internal_stage_key_record(space, budget, key, record->bytes,
                                      record->length, &writer, e);
  else {
    rc = ps_begin(space, budget, key, &writer, e);
    if (rc == LC_OK)
      rc = ps_metadata_value_produce(space, key, writer, record->length,
                                     produce_record, (void *)record, e);
  }
  if (rc == LC_OK && key.kind == PS_KEY_METADATA)
    rc = ps_writer_key_deletion(writer, record->deletion_bytes, e);
  if (rc == LC_OK)
    *out = writer;
  else
    ps_writer_close(writer);
  return rc;
}
int ps_checkpoint_record_reader(ps_metadata_value_reader *value,
                                ps_reader *reader, lc_error *e) {
  ps_space *scope;
  ps_key key;
  ps_internal_checkpoint_binding(reader, &scope, &key);
  return ps_metadata_value_reader_init(value, scope, key, reader, e);
}
int ps_checkpoint_record_read(ps_reader *reader, const lc_allocator *allocator,
                              const char *leaf, lc_pouch_state_entry *out,
                              lc_error *e) {
  lc_allocator fallback = {0};
  ps_metadata_value_reader value;
  const unsigned char *span;
  uint64_t next = 0;
  int found = 0, truncated = 0, rc;
  if (!reader || !leaf || !out)
    return invalid(e, LC_ERR_INVALID,
                   "checkpoint input requires captured value and output");
  if (!allocator)
    allocator = &fallback;
  rc = ps_checkpoint_record_reader(&value, reader, e);
  if (rc != LC_OK)
    return rc;
  span = NULL;
  if (!value.sealed_space)
    rc = ps_internal_checkpoint_span(reader, &span, e);
  if (rc != LC_OK)
    return rc;
  if (span)
    return lc_pouch_state_record_decode_span(span, (size_t)ps_read_size(reader),
                                             allocator, leaf, out, e);
  rc = lc_pouch_state_record_read(ps_metadata_value_input(&value), allocator,
                                  leaf, 0, value.bytes, 0, 0, NULL, out, &next,
                                  &found, &truncated, e);
  if (rc == LC_OK && (!found || truncated || next != value.bytes))
    rc = invalid(e, LC_ERR_PROTOCOL,
                 "checkpoint metadata is not one complete canonical record");
  ps_metadata_value_reader_cleanup(&value);
  return rc;
}
