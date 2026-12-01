#include "backup_state.h"
#include "checkpoint_record.h"
#include "lc_api_internal.h"
#include "lc_pouch_internal.h"
#include "pouch_internal.h"
#include "wire.h"

static const char archive_leaf[] = "seg-00000000000000000001.log";

static int failure(lc_error *e, int code, const char *message) {
  return lc_error_set(e, code, 0, message, NULL, NULL, "pouch");
}

int ps_backup_state_write(lc_pouch *pouch, const char *ns,
                          const lc_pouch_state_entry *entry,
                          lc_pouch_record_io input, lc_sink *sink,
                          lc_error *e) {
  ps_checkpoint_record metadata = {0};
  unsigned char header[8];
  int rc = ps_checkpoint_record_encode(&pouch->allocator, entry, &metadata, e);
  if (rc == LC_OK) {
    ps_wire_put32(header, (uint32_t)metadata.length);
    ps_wire_put32(header + 4, entry->record_type);
    if (!lc_sink_write(sink, header, sizeof(header), e) ||
        !lc_sink_write(sink, metadata.bytes, metadata.length, e))
      rc = e && e->code != LC_OK ? e->code : LC_ERR_TRANSPORT;
  }
  if (rc == LC_OK && entry->found && entry->payload_span.present)
    rc = lc_pouch_state_record_backup_body(&pouch->allocator, pouch->crypto, ns,
                                           input, entry, sink, e);
  ps_checkpoint_record_close(&metadata);
  return rc;
}

static int same_state_kind(const lc_pouch_state_entry *entry, uint32_t type) {
  if (entry->control || !entry->found || !entry->payload_span.present)
    return entry->record_type == type;
  return type == LC_POUCH_STATE_RECORD_STATE_PUT ||
         type == LC_POUCH_STATE_RECORD_OBJECT_PUT ||
         type == LC_POUCH_STATE_RECORD_STATE_LINK ||
         type == LC_POUCH_STATE_RECORD_STATE_META;
}

int ps_backup_state_read(ps_backup_archive *archive,
                         const lc_allocator *allocator,
                         lc_pouch_state_entry *entry, lc_error *e) {
  unsigned char header[8], *metadata;
  uint32_t size, type;
  int rc = ps_backup_archive_read(archive, header, sizeof(header), e);
  if (rc != LC_OK)
    return rc;
  size = ps_wire_get32(header);
  type = ps_wire_get32(header + 4);
  if (size < LC_POUCH_RECORD_HEADER_BYTES ||
      size > LC_POUCH_RECORD_HEADER_BYTES +
                 LC_POUCH_STATE_RECORD_KEY_MAX_BYTES +
                 LC_POUCH_STATE_RECORD_META_MAX_BYTES)
    return failure(e, LC_ERR_PROTOCOL, "Pouch backup metadata exceeds bounds");
  metadata = lc_alloc_with_allocator(allocator, size);
  if (!metadata)
    return failure(e, LC_ERR_NOMEM, "cannot allocate Pouch backup metadata");
  rc = ps_backup_archive_read(archive, metadata, size, e);
  if (rc == LC_OK)
    rc = lc_pouch_state_record_decode_span(metadata, size, allocator,
                                           archive_leaf, entry, e);
  if (rc == LC_OK && !same_state_kind(entry, type))
    rc = failure(e, LC_ERR_PROTOCOL, "Pouch backup state record type differs");
  if (rc == LC_OK)
    entry->record_type = (unsigned char)type;
  lc_free_with_allocator(allocator, metadata);
  return rc;
}

typedef struct backup_body {
  ps_backup_archive *archive;
  uint64_t remaining;
} backup_body;

static size_t backup_body_read(void *arg, void *buffer, size_t size,
                               lc_error *e) {
  backup_body *body = arg;
  if (size > body->remaining)
    size = (size_t)body->remaining;
  if (ps_backup_archive_read(body->archive, buffer, size, e) != LC_OK)
    return 0;
  body->remaining -= size;
  return size;
}

static uint64_t body_size(const lc_pouch_state_entry *entry) {
  return entry->found && entry->payload_span.present ? entry->bytes : 0;
}

int ps_backup_state_skip(ps_backup_archive *archive,
                         const lc_pouch_state_entry *entry, lc_error *e) {
  unsigned char buffer[8192];
  uint64_t remaining = body_size(entry);
  size_t size;
  int rc = LC_OK;
  while (rc == LC_OK && remaining) {
    size = remaining < sizeof(buffer) ? (size_t)remaining : sizeof(buffer);
    rc = ps_backup_archive_read(archive, buffer, size, e);
    remaining -= size;
  }
  return rc;
}

static int append_record(ps_backup_archive *archive,
                         lc_pouch_crypto *source_key, lc_pouch_record_io input,
                         lc_pouch *target, ps_namespace *ns, const char *name,
                         const lc_pouch_state_entry *original,
                         int preserve_lease, lc_error *e) {
  const lc_allocator *allocator = &target->allocator;
  lc_pouch_state_entry staged = *original;
  const lc_pouch_state_entry *entry = &staged;
  ps_namespace_append *append = NULL;
  lc_pouch_state_entry converted = {0};
  lc_source *source = NULL;
  backup_body body;
  uint64_t bytes = 0;
  unsigned char *lease = NULL;
  size_t lease_length = 0;
  int rc = LC_OK, has_body = entry->found && entry->payload_span.present;
  if (entry->found && !preserve_lease)
    rc = lc_pouch_restore_lease_metadata(name, entry->key, entry->metadata,
                                         entry->metadata_length, &lease,
                                         &lease_length, e);
  if (rc != LC_OK)
    return rc;
  if (lease) {
    staged.metadata = lease;
    staged.metadata_length = lease_length;
  }
  if (has_body) {
    lc_pouch_state_recode_bounds bounds;
    rc = lc_pouch_state_record_recode_bound(allocator, target->crypto,
                                            archive_leaf, entry, &bounds, e);
    if (rc == LC_OK)
      bytes = bounds.record_bytes;
  } else {
    rc = lc_pouch_state_record_measure_snapshot(allocator, archive_leaf, entry,
                                                0, &bytes, e);
  }
  if (rc == LC_OK)
    rc =
        ps_migration_fund(ps_root_space(ps_pouch_state_root(target)), bytes, e);
  if (rc == LC_OK && entry->found && entry->retention)
    rc = ps_namespace_retention_hint_ensure(ns, e);
  if (rc == LC_OK)
    rc = ps_namespace_append_begin(ns, target->segment_target_bytes, bytes,
                                   PS_APPEND_IMPORT_PREFIX, NULL, &append, e);
  if (rc == LC_OK && has_body && archive) {
    body.archive = archive;
    body.remaining = entry->bytes;
    rc = lc_source_from_callbacks(backup_body_read, NULL, NULL, &body, &source,
                                  e);
  }
  if (rc == LC_OK) {
    lc_pouch_record_io io = ps_namespace_append_output(append);
    const char *leaf = ps_namespace_append_leaf(append);
    if (has_body && archive)
      rc = lc_pouch_state_record_restore_body(allocator, target->crypto, name,
                                              io, leaf, entry, source,
                                              &converted, e);
    else if (has_body)
      rc = lc_pouch_state_record_copy_body(allocator, source_key,
                                           target->crypto, name, input, io,
                                           leaf, entry, &converted, e);
    else
      rc = lc_pouch_state_record_write_snapshot(allocator, io, leaf, entry,
                                                NULL, NULL, 0, e);
  }
  if (rc == LC_OK)
    rc = ps_namespace_append_commit(append, PS_COMMIT_DEFER_SYNC, e);
  lc_source_close(source);
  lc_pouch_state_entry_cleanup(allocator, &converted);
  ps_namespace_append_close(append);
  lc_free_with_allocator(NULL, lease);
  return rc;
}

int ps_backup_state_import(ps_backup_archive *archive, lc_pouch *target,
                           ps_namespace *ns, const char *name,
                           const lc_pouch_state_entry *entry, lc_error *e) {
  lc_pouch_record_io unused = {0};
  return append_record(archive, NULL, unused, target, ns, name, entry, 0, e);
}

int ps_backup_state_copy(lc_pouch_crypto *source_key, lc_pouch_record_io input,
                         lc_pouch *target, ps_namespace *ns, const char *name,
                         const lc_pouch_state_entry *entry, int preserve_lease,
                         lc_error *e) {
  return append_record(NULL, source_key, input, target, ns, name, entry,
                       preserve_lease, e);
}
