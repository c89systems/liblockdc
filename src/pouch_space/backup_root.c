#define _POSIX_C_SOURCE 200809L
#include "backup_root.h"
#include "backup_state.h"
#include "lc_api_internal.h"
#include "lc_log.h"
#include "lc_pouch_internal.h"
#include "lc_pouch_outbox_store.h"
#include "lc_pouch_retention_record.h"
#include "namespace_work.h"
#include "pouch_internal.h"
#include "root_internal.h"
#include "wire.h"

enum archive_section {
  ARCHIVE_END = 0,
  ARCHIVE_NAMESPACE = 1,
  ARCHIVE_STATE = 2,
  ARCHIVE_MARKER = 3,
  ARCHIVE_RETENTION = 4,
  ARCHIVE_NAMESPACE_END = 5,
  ARCHIVE_COLLECTION = 6,
  ARCHIVE_HISTORY = 7,
  ARCHIVE_TERMINAL = 8
};

typedef struct archive_output {
  lc_pouch *pouch;
  const ps_backup_view *view;
  const ps_backup_namespace *ns;
  lc_sink *sink;
  lc_pouch_crypto *key;
  const char *workspace;
} archive_output;

static int failure(lc_error *e, int code, const char *message) {
  return lc_error_set(e, code, 0, message, NULL, NULL, "pouch");
}

static int write_bytes(lc_sink *sink, const void *bytes, size_t count,
                       lc_error *e) {
  if (count == 0 || lc_sink_write(sink, bytes, count, e))
    return LC_OK;
  return e && e->code != LC_OK ? e->code : LC_ERR_TRANSPORT;
}

static int write_u32(lc_sink *sink, uint32_t value, lc_error *e) {
  unsigned char field[4];
  ps_wire_put32(field, value);
  return write_bytes(sink, field, sizeof(field), e);
}

static int write_u64(lc_sink *sink, uint64_t value, lc_error *e) {
  unsigned char field[8];
  ps_wire_put64(field, value);
  return write_bytes(sink, field, sizeof(field), e);
}

static int write_field(lc_sink *sink, const void *bytes, size_t size,
                       lc_error *e) {
  int rc = write_u32(sink, (uint32_t)size, e);
  return rc == LC_OK ? write_bytes(sink, bytes, size, e) : rc;
}

static int open_body(const ps_backup_namespace *ns,
                     const lc_pouch_state_entry *entry,
                     ps_namespace_window **window, lc_pouch_record_io *io,
                     lc_error *e) {
  unsigned int kind;
  uint64_t segment;
  int rc = LC_OK;
  if (entry->found && entry->payload_span.present) {
    if (!ps_namespace_parse_source_leaf(entry->payload_span.container_leaf,
                                        &kind, &segment))
      return failure(e, LC_ERR_PROTOCOL, "invalid backup state body source");
    rc = ps_namespace_read_open(ps_backup_namespace_owner(ns), kind, segment,
                                entry->payload_span.payload_offset,
                                entry->cipher_bytes, window, e);
    if (rc == LC_OK)
      *io = ps_namespace_read_input(*window);
  }
  return rc;
}

static int save_entry(archive_output *out, uint32_t section,
                      const lc_pouch_state_entry *entry, lc_error *e) {
  ps_namespace_window *window = NULL;
  lc_pouch_record_io io = {0};
  int rc = open_body(out->ns, entry, &window, &io, e);
  if (rc == LC_OK)
    rc = write_u32(out->sink, section, e);
  if (rc == LC_OK)
    rc = ps_backup_state_write(out->pouch, ps_backup_namespace_name(out->ns),
                               entry, io, out->sink, e);
  ps_namespace_read_close(window);
  return rc;
}

static int save_record(void *arg, uint64_t id,
                       const lc_pouch_state_entry *entry, lc_error *e) {
  (void)id;
  return save_entry(arg, ARCHIVE_STATE, entry, e);
}

static int save_history(void *arg, uint64_t id,
                        const lc_pouch_state_entry *entry, lc_error *e) {
  (void)id;
  return save_entry(arg, ARCHIVE_HISTORY, entry, e);
}

static int save_marker(void *arg, const void *name, size_t name_length,
                       const void *value, size_t length, lc_error *e) {
  archive_output *out = arg;
  int rc = write_u32(out->sink, ARCHIVE_MARKER, e);
  if (rc == LC_OK)
    rc = write_field(out->sink, name, name_length, e);
  if (rc == LC_OK)
    rc = write_field(out->sink, value, length, e);
  return rc;
}

static int save_retention(archive_output *out,
                          const lc_pouch_retention_work *work, lc_error *e) {
  const lc_allocator *a = &out->pouch->allocator;
  char *encoded = NULL;
  size_t length = 0;
  int rc;
  if (!work->present)
    return LC_OK;
  rc = lc_pouch_retention_record_encode(
      a, work->phase, work->txn_id, work->key, work->fencing_token,
      work->state_version, &encoded, &length, e);
  if (rc == LC_OK)
    rc = write_u32(out->sink, ARCHIVE_RETENTION, e);
  if (rc == LC_OK)
    rc = write_field(out->sink, encoded, length, e);
  lc_free_with_allocator(a, encoded);
  return rc;
}

static void reset_collection_lease(lc_collection_disk_head *head) {
  uint64_t token = head->lease.fencing_token;
  memset(&head->lease, 0, sizeof(head->lease));
  head->lease.fencing_token = token;
}

static int save_part(void *arg, lc_u64 id, lc_pouch_record_io input,
                     uint64_t end, lc_error *e) {
  lc_sink *sink = arg;
  unsigned char bytes[8192];
  uint64_t offset = 0;
  struct iovec part;
  int rc = write_u64(sink, id, e);
  if (rc == LC_OK)
    rc = write_u64(sink, end, e);
  part.iov_base = bytes;
  while (rc == LC_OK && offset < end) {
    part.iov_len =
        end - offset < sizeof(bytes) ? (size_t)(end - offset) : sizeof(bytes);
    rc = lc_pouch_record_io_read(input, offset, &part, 1, e);
    if (rc == LC_OK)
      rc = write_bytes(sink, bytes, part.iov_len, e);
    offset += part.iov_len;
  }
  return rc;
}

static int save_collection(archive_output *out, ps_backup_collection *source,
                           lc_error *e) {
  lc_pouch *workspace = NULL;
  ps_namespace *ns = NULL;
  ps_backup_collection *converted = NULL;
  ps_io io = {0};
  unsigned char head[LC_COLLECTION_HEAD_BYTES];
  ps_space *source_space = ps_root_space(ps_pouch_state_root(out->pouch));
  int sealed = ps_space_metadata_sealed(source_space);
  int rc;
  if (!out->workspace)
    return failure(e, LC_ERR_INVALID,
                   "Pouch backup collection requires a private workspace");
  rc = ps_backup_collection_workspace(out->workspace, &out->pouch->allocator,
                                      out->pouch->crypto, out->key, &io,
                                      &workspace, &ns, e);
  if (rc == LC_OK)
    rc = ps_collection_import_workspace(
        workspace, ns, source->name, source->id, &source->head,
        sealed ? NULL : ps_backup_collection_parts, source, e);
  if (rc == LC_OK)
    rc = ps_backup_collection_rebuild(workspace, ns, source->name, out->key,
                                      sealed ? source : NULL, NULL, &converted,
                                      e);
  if (rc == LC_OK) {
    reset_collection_lease(&converted->head);
    rc = lc_collection_head_encode(&converted->head, head, e);
  }
  if (rc == LC_OK)
    rc = write_u32(out->sink, ARCHIVE_COLLECTION, e);
  if (rc == LC_OK)
    rc = write_field(out->sink, converted->name, strlen(converted->name), e);
  if (rc == LC_OK)
    rc = write_bytes(out->sink, converted->id, LC_XID_STRING_SIZE, e);
  if (rc == LC_OK)
    rc = write_bytes(out->sink, head, sizeof(head), e);
  if (rc == LC_OK)
    rc = write_u64(out->sink, converted->count, e);
  if (rc == LC_OK)
    rc = ps_backup_collection_parts(converted, save_part, out->sink, e);
  ps_backup_collections_close(converted);
  return ps_backup_collection_workspace_close(out->workspace, workspace, ns,
                                              &io, rc, e);
}

static int save_namespace(void *arg, const ps_backup_namespace *ns,
                          lc_error *e) {
  archive_output *out = arg;
  const char *name = ps_backup_namespace_name(ns);
  const ps_backup_collection *collection;
  int rc;
  out->ns = ns;
  rc = write_u32(out->sink, ARCHIVE_NAMESPACE, e);
  if (rc == LC_OK)
    rc = write_field(out->sink, name, strlen(name), e);
  if (rc == LC_OK)
    rc = ps_backup_namespace_history(ns, save_history, out, e);
  if (rc == LC_OK)
    rc = ps_backup_namespace_records(out->pouch, ns, save_record, out, e);
  if (rc == LC_OK)
    rc = ps_backup_namespace_markers(ns, save_marker, out, e);
  if (rc == LC_OK)
    rc = save_retention(out, ps_backup_namespace_retention(ns), e);
  if (rc == LC_OK && ps_backup_namespace_terminal(ns))
    rc = write_u32(out->sink, ARCHIVE_TERMINAL, e);
  for (collection = ps_backup_namespace_collections(ns);
       rc == LC_OK && collection; collection = collection->next)
    rc = save_collection(out, (ps_backup_collection *)collection, e);
  if (rc == LC_OK)
    rc = write_u32(out->sink, ARCHIVE_NAMESPACE_END, e);
  return rc;
}

static int produce(void *arg, lc_sink *sink, lc_error *e) {
  archive_output *out = arg;
  int rc;
  out->sink = sink;
  rc = ps_backup_view_visit(out->view, save_namespace, out, e);
  return rc == LC_OK ? write_u32(sink, ARCHIVE_END, e) : rc;
}

int ps_backup_root_write(int fd, lc_pouch *pouch, const ps_backup_view *view,
                         lc_pouch_crypto *archive_key, const char *workspace,
                         lc_error *e) {
  archive_output out = {0};
  out.pouch = pouch;
  out.view = view;
  out.key = archive_key;
  out.workspace = workspace;
  return ps_backup_archive_write(fd, archive_key, produce, &out, e);
}

static int read_u32(ps_backup_archive *archive, uint32_t *value, lc_error *e) {
  unsigned char field[4];
  int rc = ps_backup_archive_read(archive, field, sizeof(field), e);
  if (rc == LC_OK)
    *value = ps_wire_get32(field);
  return rc;
}

static int read_u64(ps_backup_archive *archive, uint64_t *value, lc_error *e) {
  unsigned char field[8];
  int rc = ps_backup_archive_read(archive, field, sizeof(field), e);
  if (rc == LC_OK)
    *value = ps_wire_get64(field);
  return rc;
}

static int read_field(ps_backup_archive *archive, const lc_allocator *a,
                      size_t max, char **out, uint32_t *length, lc_error *e) {
  int rc = read_u32(archive, length, e);
  *out = NULL;
  if (rc == LC_OK && *length > max)
    rc = failure(e, LC_ERR_PROTOCOL, "Pouch backup field exceeds bounds");
  if (rc == LC_OK) {
    *out = lc_alloc_with_allocator(a, (size_t)*length + 1);
    if (!*out)
      rc = failure(e, LC_ERR_NOMEM, "cannot allocate Pouch backup field");
  }
  if (rc == LC_OK) {
    rc = ps_backup_archive_read(archive, *out, *length, e);
    (*out)[*length] = 0;
  }
  return rc;
}

static int put_marker(ps_namespace *ns, const void *name, size_t name_length,
                      const void *value, size_t length, int merge,
                      lc_error *e) {
  ps_catalog_view *previous = NULL;
  ps_catalog_info prior;
  ps_catalog_info created;
  int rc = ps_migration_fund(ns->root->space, name_length + length, e);
  if (rc == LC_OK && merge)
    rc = ps_catalog_get(ns->root->space, ns->identity.owner, PS_CATALOG_MARKER,
                        name, name_length, &previous, e);
  if (rc == LC_OK && previous)
    rc = ps_catalog_view_info(previous, &prior, e);
  if (rc == LC_OK)
    rc = ps_catalog_put_marker(ns->root->space, NULL, ns->identity.owner, name,
                               name_length, previous ? &prior.revision : NULL,
                               value, length, &created, e);
  ps_catalog_view_close(previous);
  return rc;
}

static int restore_marker(ps_backup_archive *archive, ps_namespace *ns,
                          const lc_allocator *a, int merge, lc_error *e) {
  char *name = NULL, *value = NULL;
  uint32_t name_length = 0, length = 0;
  int rc = read_field(archive, a, PS_CATALOG_NAME_MAX, &name, &name_length, e);
  if (rc == LC_OK &&
      (name_length < 2 || memchr(name + 1, 0, (size_t)name_length - 1) ||
       (unsigned char)name[0] > LC_POUCH_RETENTION_KIND_COUNT + 2U))
    rc = failure(e, LC_ERR_PROTOCOL, "invalid marker name in Pouch backup");
  if (rc == LC_OK)
    rc = read_field(archive, a, LC_POUCH_OUTBOX_MARKER_MAX_BYTES, &value,
                    &length, e);
  if (rc == LC_OK)
    rc = put_marker(ns, name, name_length, value, length, merge, e);
  lc_free_with_allocator(a, value);
  lc_free_with_allocator(a, name);
  return rc;
}

static int restore_retention(ps_backup_archive *archive, lc_pouch *pouch,
                             ps_namespace *ns, lc_error *e) {
  const lc_allocator *a = &pouch->allocator;
  lc_pouch_retention_work work = {0};
  char *encoded = NULL;
  uint32_t length = 0;
  int rc = read_field(archive, a, LC_POUCH_RETENTION_CONTROL_MAX, &encoded,
                      &length, e);
  if (rc == LC_OK)
    rc = lc_pouch_retention_record_decode(a, encoded, length, "backup", &work,
                                          e);
  if (rc == LC_OK)
    rc = ps_migration_fund(ns->root->space, length, e);
  if (rc == LC_OK)
    rc = ps_namespace_retention_hint_ensure(ns, e);
  if (rc == LC_OK && work.phase != LC_POUCH_RETENTION_IDLE)
    rc = ps_namespace_retention_work_store(ns, &work, e);
  lc_pouch_retention_work_cleanup(pouch, &work);
  lc_free_with_allocator(a, encoded);
  return rc;
}

typedef struct archive_part {
  ps_backup_archive *archive;
  uint64_t at, end, count;
} archive_part;

static int read_part(void *arg, uint64_t offset, const struct iovec *parts,
                     int count, lc_error *e) {
  archive_part *part = arg;
  int i, rc = LC_OK;
  if (offset != part->at)
    return failure(e, LC_ERR_PROTOCOL, "invalid Pouch backup part cursor");
  for (i = 0; rc == LC_OK && i < count; ++i) {
    if (parts[i].iov_len > part->end - part->at)
      return failure(e, LC_ERR_PROTOCOL, "invalid Pouch backup part length");
    rc = ps_backup_archive_read(part->archive, parts[i].iov_base,
                                parts[i].iov_len, e);
    if (rc == LC_OK)
      part->at += parts[i].iov_len;
  }
  return rc;
}

static int restore_parts(void *arg, ps_collection_import_part_fn fn, void *out,
                         lc_error *e) {
  static const lc_pouch_record_io_ops ops = {read_part, NULL, NULL,
                                             NULL,      NULL, NULL};
  archive_part *part = arg;
  lc_pouch_record_io io;
  uint64_t i, id = 0;
  int rc = LC_OK;
  io.ops = &ops;
  io.context = part;
  for (i = 0; rc == LC_OK && i < part->count; ++i) {
    part->at = 0;
    rc = read_u64(part->archive, &id, e);
    if (rc == LC_OK)
      rc = read_u64(part->archive, &part->end, e);
    if (rc == LC_OK && (!id || part->end > PS_MAX_CAPACITY / 2))
      rc = failure(e, LC_ERR_PROTOCOL, "invalid Pouch collection backup part");
    if (rc == LC_OK)
      rc = fn(out, id, io, part->end, e);
    if (rc == LC_OK && part->at != part->end)
      rc = failure(e, LC_ERR_PROTOCOL, "incomplete Pouch backup part");
  }
  return rc;
}

static int restore_collection(ps_backup_archive *archive, lc_pouch *pouch,
                              ps_namespace *ns, lc_pouch_crypto *archive_key,
                              const char *work_path, int merge, lc_error *e) {
  const lc_allocator *a = &pouch->allocator;
  lc_collection_disk_head head;
  ps_backup_collection *converted = NULL;
  ps_io io = {0};
  unsigned char encoded[LC_COLLECTION_HEAD_BYTES];
  char id[LC_XID_STRING_SIZE], *name = NULL;
  lc_pouch *workspace = NULL;
  ps_namespace *work_ns = NULL;
  uint32_t length = 0;
  uint64_t expected;
  archive_part part = {0};
  int rc =
      read_field(archive, a, LC_COLLECTION_NAME_BYTES - 1, &name, &length, e);
  if (rc == LC_OK &&
      (memchr(name, 0, length) || !lc_collection_catalog_name_valid(name)))
    rc = failure(e, LC_ERR_PROTOCOL, "invalid backup collection name");
  if (rc == LC_OK)
    rc = ps_backup_archive_read(archive, id, sizeof(id), e);
  if (rc == LC_OK && (id[sizeof(id) - 1] || !lc_xid_is_valid(id)))
    rc = failure(e, LC_ERR_PROTOCOL, "invalid backup collection identity");
  if (rc == LC_OK)
    rc = ps_backup_archive_read(archive, encoded, sizeof(encoded), e);
  if (rc == LC_OK)
    rc = lc_collection_head_decode(encoded, &head, e);
  if (rc == LC_OK)
    rc = read_u64(archive, &part.count, e);
  if (rc == LC_OK) {
    expected = head.active - head.tail_segment + 1;
    if (head.snapshot)
      expected += head.snapshot_extra_parts + 1;
    if (head.dropped || expected != part.count)
      rc = failure(e, LC_ERR_PROTOCOL,
                   "invalid Pouch backup collection topology");
  }
  if (rc == LC_OK && !work_path)
    rc = failure(e, LC_ERR_INVALID, "collection restore needs a workspace");
  if (rc == LC_OK)
    rc = ps_backup_collection_workspace(
        work_path, a, archive_key, pouch->crypto, &io, &workspace, &work_ns, e);
  part.archive = archive;
  if (rc == LC_OK)
    rc = ps_collection_import_workspace(workspace, work_ns, name, id, &head,
                                        restore_parts, &part, e);
  if (rc == LC_OK)
    rc = ps_backup_collection_rebuild(
        workspace, work_ns, name, pouch->crypto, NULL,
        ps_root_space(ps_pouch_state_root(pouch)), &converted, e);
  if (rc == LC_OK) {
    reset_collection_lease(&converted->head);
    rc = ps_collection_import_candidate(pouch, ns, name, id, &converted->head,
                                        ps_backup_collection_parts, converted,
                                        merge, e);
  }
  ps_backup_collections_close(converted);
  lc_free_with_allocator(a, name);
  return ps_backup_collection_workspace_close(work_path, workspace, work_ns,
                                              &io, rc, e);
}

static int restore_namespace(ps_backup_archive *archive, lc_pouch *pouch,
                             lc_pouch_crypto *archive_key,
                             const char *workspace, int merge, lc_error *e) {
  const lc_allocator *a = &pouch->allocator;
  ps_namespace *ns = NULL;
  lc_pouch_state_entry entry = {0};
  char *name = NULL;
  lc_pouch_generation offset = 0;
  uint32_t section = 0, length = 0;
  int rc = read_field(archive, a, PS_CATALOG_NAME_MAX, &name, &length, e);
  if (rc == LC_OK && (!length || memchr(name, 0, length)))
    rc = failure(e, LC_ERR_PROTOCOL, "invalid namespace name in Pouch backup");
  if (rc == LC_OK)
    rc = ps_root_namespace_acquire(ps_pouch_state_root(pouch), name, 1, &ns, e);
  if (rc == LC_OK && merge)
    rc = lc_pouch_state_index_seq(pouch, name, &offset, e);
  while (rc == LC_OK) {
    rc = read_u32(archive, &section, e);
    if (rc != LC_OK || section == ARCHIVE_NAMESPACE_END)
      break;
    switch (section) {
    case ARCHIVE_STATE:
    case ARCHIVE_HISTORY:
      rc = ps_backup_state_read(archive, a, &entry, e);
      if (rc != LC_OK)
        break;
      if (offset && section == ARCHIVE_HISTORY) {
        rc = ps_backup_state_skip(archive, &entry, e);
        break;
      }
      if (offset && !entry.control && !entry.found &&
          !lc_pouch_state_key_is_staged(entry.key)) {
        rc = ps_backup_state_skip(archive, &entry, e);
        break;
      }
      if (entry.index_seq > LC_U64_MAX - offset ||
          entry.query_index_seq > LC_U64_MAX - offset) {
        rc = failure(e, LC_ERR_PROTOCOL, "Pouch merge index sequence overflow");
        break;
      }
      entry.index_seq += offset;
      if (entry.has_query_index_seq)
        entry.query_index_seq += offset;
      if (entry.lifetime)
        entry.lifetime += offset;
      rc = ps_backup_state_import(archive, pouch, ns, name, &entry, e);
      break;
    case ARCHIVE_MARKER:
      rc = restore_marker(archive, ns, a, merge, e);
      break;
    case ARCHIVE_RETENTION:
      rc = restore_retention(archive, pouch, ns, e);
      break;
    case ARCHIVE_TERMINAL:
      rc = ps_namespace_work_ensure(ns, LC_POUCH_STORAGE_WORK_TERMINAL, 0, e);
      break;
    case ARCHIVE_COLLECTION:
      rc = restore_collection(archive, pouch, ns, archive_key, workspace, merge,
                              e);
      break;
    default:
      rc = failure(e, LC_ERR_PROTOCOL, "invalid Pouch backup namespace record");
      break;
    }
  }
  if (rc == LC_OK && merge && offset)
    rc = lc_pouch_history_mark_restored(pouch, name, e);
  lc_pouch_state_entry_cleanup(a, &entry);
  lc_free_with_allocator(a, name);
  ps_namespace_release(ns);
  return rc;
}

static int import_archive(int fd, lc_pouch *candidate,
                          lc_pouch_crypto *archive_key, const char *workspace,
                          int merge, lc_error *e) {
  ps_backup_archive *archive = NULL;
  uint32_t section = 0;
  int rc;
  if (!ps_pouch_state_root(candidate) || !candidate->single_writer)
    return failure(e, LC_ERR_INVALID,
                   "Pouch backup import requires an exclusive candidate root");
  rc = ps_backup_archive_open(fd, archive_key, &archive, e);
  while (rc == LC_OK) {
    rc = read_u32(archive, &section, e);
    if (rc != LC_OK || section == ARCHIVE_END)
      break;
    if (section != ARCHIVE_NAMESPACE) {
      rc = failure(e, LC_ERR_PROTOCOL, "invalid Pouch backup root record");
      break;
    }
    rc =
        restore_namespace(archive, candidate, archive_key, workspace, merge, e);
  }
  if (rc == LC_OK)
    rc = ps_backup_archive_finish(archive, e);
  ps_backup_archive_close(archive);
  return rc;
}

struct ps_backup_history_gap {
  const char *name;
  ps_backup_history_gap *next;
};

typedef struct seed_root {
  lc_pouch *source, *target;
  const ps_backup_namespace *ns;
  ps_namespace *target_ns;
  const char *workspace;
  ps_backup_history_gap **gaps;
  int upgrade;
} seed_root;

static int seed_record(void *arg, uint64_t id,
                       const lc_pouch_state_entry *entry, lc_error *e) {
  seed_root *seed = arg;
  ps_namespace_window *window = NULL;
  lc_pouch_record_io io = {0};
  int rc = open_body(seed->ns, entry, &window, &io, e);
  (void)id;
  if (rc == LC_OK)
    rc = ps_backup_state_copy(
        seed->source->crypto, io, seed->target, seed->target_ns,
        ps_backup_namespace_name(seed->ns), entry, seed->upgrade, e);
  ps_namespace_read_close(window);
  return rc;
}

static int seed_marker(void *arg, const void *name, size_t name_length,
                       const void *value, size_t length, lc_error *e) {
  seed_root *seed = arg;
  return put_marker(seed->target_ns, name, name_length, value, length, 0, e);
}

static int seed_collection(seed_root *seed, ps_backup_collection *source,
                           lc_error *e) {
  lc_pouch *workspace = NULL;
  ps_namespace *ns = NULL;
  ps_backup_collection *converted = NULL, *parts = source;
  ps_io io = {0};
  ps_space *source_space = ps_root_space(ps_pouch_state_root(seed->source));
  ps_space *target_space = ps_root_space(ps_pouch_state_root(seed->target));
  lc_collection_disk_head head = source->head;
  int sealed = ps_space_metadata_sealed(source_space);
  int convert = sealed || ps_space_metadata_sealed(target_space);
  int rc = LC_OK;
  if (!seed->upgrade)
    reset_collection_lease(&head);
  if (convert) {
    if (!seed->workspace)
      return failure(e, LC_ERR_INVALID,
                     "metadata rewrite requires its collection workspace");
    rc = ps_backup_collection_workspace(
        seed->workspace, &seed->target->allocator, seed->source->crypto,
        seed->target->crypto, &io, &workspace, &ns, e);
    if (rc == LC_OK)
      rc = ps_collection_import_workspace(
          workspace, ns, source->name, source->id, &head,
          sealed ? NULL : ps_backup_collection_parts, source, e);
    if (rc == LC_OK)
      rc = ps_backup_collection_rebuild(
          workspace, ns, source->name, seed->target->crypto,
          sealed ? source : NULL, target_space, &converted, e);
    if (rc == LC_OK) {
      parts = converted;
      head = converted->head;
    }
  }
  if (rc == LC_OK)
    rc = ps_collection_import(seed->target, seed->target_ns, source->name,
                              source->id, &head, ps_backup_collection_parts,
                              parts, e);
  ps_backup_collections_close(converted);
  return convert ? ps_backup_collection_workspace_close(
                       seed->workspace, workspace, ns, &io, rc, e)
                 : rc;
}

static int seed_namespace(void *arg, const ps_backup_namespace *ns,
                          lc_error *e) {
  seed_root *seed = arg;
  const lc_pouch_retention_work *work = ps_backup_namespace_retention(ns);
  const ps_backup_collection *collection;
  int needs_rescan = 0;
  int rc = ps_root_namespace_acquire(ps_pouch_state_root(seed->target),
                                     ps_backup_namespace_name(ns), 1,
                                     &seed->target_ns, e);
  seed->ns = ns;
  /* History markers must be visible before append can reclaim old sources. */
  if (rc == LC_OK)
    rc = ps_backup_namespace_markers(ns, seed_marker, seed, e);
  if (rc == LC_OK)
    rc = ps_backup_namespace_seed_records(seed->source, ns, seed_record, seed,
                                          &needs_rescan, e);
  if (rc == LC_OK && needs_rescan && seed->upgrade)
    rc = lc_pouch_history_require_rescan(seed->target,
                                         ps_backup_namespace_name(ns), e);
  if (rc == LC_OK && needs_rescan) {
    ps_backup_history_gap *gap = lc_alloc_with_allocator(NULL, sizeof(*gap));
    if (!gap)
      rc = failure(e, LC_ERR_NOMEM, "cannot track incomplete Pouch history");
    else {
      gap->name = ps_backup_namespace_name(ns);
      gap->next = *seed->gaps;
      *seed->gaps = gap;
    }
  }
  if (rc == LC_OK && work->present)
    rc = ps_namespace_retention_hint_ensure(seed->target_ns, e);
  if (rc == LC_OK && work->phase != LC_POUCH_RETENTION_IDLE)
    rc = ps_namespace_retention_work_store(seed->target_ns, work, e);
  if (rc == LC_OK && ps_backup_namespace_terminal(ns))
    rc = ps_namespace_work_ensure(seed->target_ns,
                                  LC_POUCH_STORAGE_WORK_TERMINAL, 0, e);
  for (collection = ps_backup_namespace_collections(ns);
       rc == LC_OK && collection; collection = collection->next)
    rc = seed_collection(seed, (ps_backup_collection *)collection, e);
  ps_namespace_release(seed->target_ns);
  seed->target_ns = NULL;
  return rc;
}

int ps_backup_root_seed(lc_pouch *source, const ps_backup_view *view,
                        lc_pouch *candidate, const char *workspace,
                        ps_backup_history_gap **gaps, lc_error *e) {
  seed_root seed = {0};
  seed.source = source;
  seed.target = candidate;
  seed.workspace = workspace;
  seed.upgrade = 1;
  seed.gaps = gaps;
  return ps_backup_view_visit(view, seed_namespace, &seed, e);
}

void ps_backup_history_gaps_close(ps_backup_history_gap *gap,
                                  lc_pouch *source) {
  pslog_logger *fallback = NULL;
  pslog_logger *logger = source ? source->logger : NULL;
  if (gap && source && source->base_logger == lc_log_noop_logger()) {
    pslog_config config;
    pslog_default_config(&config);
    config.min_level = PSLOG_LEVEL_WARN;
    config.output = pslog_output_from_fp(stderr, 0);
    fallback = pslog_new(&config);
    logger = fallback;
    if (!logger)
      fputs("Pouch migration warning: pending history was incomplete. "
            "Rebuild affected durable consumers from current state.\n",
            stderr);
  }
  while (gap) {
    ps_backup_history_gap *next = gap->next;
    if (logger) {
      pslog_field fields[3];
      fields[0] = lc_log_str_field("namespace", gap->name);
      fields[1] = lc_log_str_field("path", source->root_path);
      fields[2] = lc_log_str_field(
          "reason", "Pending history was incomplete. Rebuild durable "
                    "consumers from current state.");
      lc_log_warn(logger, "migration.history_rescan_required", fields,
                  sizeof(fields) / sizeof(fields[0]));
    }
    lc_free_with_allocator(NULL, gap);
    gap = next;
  }
  if (fallback)
    fallback->destroy(fallback);
}

int ps_backup_root_import(int fd, lc_pouch *candidate,
                          lc_pouch_crypto *archive_key, const char *workspace,
                          lc_pouch *destination, const ps_backup_view *merge,
                          lc_error *e) {
  ps_backup_history_gap *incomplete = NULL, *gap;
  seed_root seed = {0};
  int rc = LC_OK;
  if (merge) {
    seed.source = destination;
    seed.target = candidate;
    seed.workspace = workspace;
    seed.gaps = &incomplete;
    rc = ps_backup_view_visit(merge, seed_namespace, &seed, e);
  }
  if (rc == LC_OK)
    rc =
        import_archive(fd, candidate, archive_key, workspace, merge != NULL, e);
  for (gap = incomplete; rc == LC_OK && gap; gap = gap->next) {
    lc_pouch_generation acknowledged;
    int consumers;
    /* Only a merge that required a rescan removes the original consumers. */
    rc = lc_pouch_history_oldest_acknowledged(candidate, gap->name, &consumers,
                                              &acknowledged, e);
    if (rc == LC_OK && consumers)
      rc = lc_error_set(e, LC_ERR_PROTOCOL, 0,
                        "cannot verify all pending Pouch history", gap->name,
                        "pouch_history_unavailable", "pouch");
  }
  ps_backup_history_gaps_close(incomplete, NULL);
  return rc;
}
