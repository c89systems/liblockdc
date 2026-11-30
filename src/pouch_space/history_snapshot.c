#include "history_snapshot.h"
#include "lc_api_internal.h"
#include "lc_pouch_internal.h"
#include "namespace.h"
#include "pouch_internal.h"

typedef struct history_snapshot {
  lc_history_snapshot pub;
  lc_pouch *pouch;
  const char *name;
  ps_namespace *ns;
  ps_namespace_view *view;
  lc_pouch_state_snapshot *records;
} history_snapshot;

typedef struct history_visitor {
  history_snapshot *snapshot;
  lc_history_snapshot_entry value;
  lc_history_snapshot_visit_fn visit;
  void *arg;
} history_visitor;

static int replay(void *view, lc_pouch_storage_visit_fn visit, void *arg,
                  lc_error *e) {
  return ps_namespace_view_visit(view, 0, visit, arg, e);
}

static int deliver(void *arg, lc_source *body, lc_error *e) {
  history_visitor *visitor = arg;
  visitor->value.body = body;
  return visitor->visit(visitor->arg, &visitor->value, e);
}

static int visit_record(void *arg, const lc_pouch_state_entry *entry,
                        lc_error *e) {
  history_visitor *visitor = arg;
  history_snapshot *snapshot = visitor->snapshot;
  ps_namespace_window *window = NULL;
  uint64_t id;
  unsigned int kind;
  int rc;
  if (!entry->found || !entry->payload_span.present || entry->control ||
      lc_pouch_state_key_is_staged(entry->key))
    return LC_OK;
  if (!ps_namespace_parse_source_leaf(entry->payload_span.container_leaf, &kind,
                                      &id))
    return lc_error_set(e, LC_ERR_PROTOCOL, 0,
                        "invalid history snapshot body source", NULL, NULL,
                        "pouch");
  visitor->value.key = entry->key;
  visitor->value.content_type = entry->content_type;
  visitor->value.etag = entry->etag;
  visitor->value.version = entry->version;
  visitor->value.index_seq = entry->index_seq;
  visitor->value.bytes = entry->bytes;
  visitor->value.metadata = entry->metadata;
  visitor->value.metadata_length = entry->metadata_length;
  visitor->value.object_record =
      entry->object_link ||
      entry->record_type == LC_POUCH_STATE_RECORD_OBJECT_PUT;
  rc = ps_namespace_read_open(snapshot->ns, kind, id,
                              entry->payload_span.payload_offset,
                              entry->cipher_bytes, &window, e);
  if (rc == LC_OK)
    rc = lc_pouch_state_record_visit_body(
        &snapshot->pouch->allocator, snapshot->pouch->crypto, snapshot->name,
        ps_namespace_read_input(window), entry, deliver, visitor, e);
  ps_namespace_read_close(window);
  return rc;
}

static int visit(lc_history_snapshot *pub, lc_history_snapshot_visit_fn fn,
                 void *arg, lc_error *e) {
  history_visitor visitor = {0};
  visitor.snapshot = pub->impl;
  visitor.visit = fn;
  visitor.arg = arg;
  if (!fn)
    return lc_error_set(e, LC_ERR_INVALID, 0,
                        "history snapshot requires a visitor", NULL, NULL,
                        "pouch");
  return lc_pouch_state_snapshot_visit(visitor.snapshot->records, visit_record,
                                       &visitor, e);
}

static int watermark(void *arg, const lc_pouch_state_entry *entry,
                     lc_error *e) {
  (void)e;
  if (entry->record_type == LC_POUCH_STATE_RECORD_HIGH_WATER)
    *(lc_index_seq *)arg = entry->index_seq;
  return LC_OK;
}

void ps_history_snapshot_close(lc_history_snapshot *pub) {
  history_snapshot *s;
  if (!pub)
    return;
  s = pub->impl;
  lc_pouch_state_snapshot_close(s->records);
  ps_namespace_view_close(s->view);
  ps_namespace_release(s->ns);
  lc_free_with_allocator(&s->pouch->allocator, s);
}

int ps_history_snapshot_open(lc_pouch *pouch, const char *name,
                             lc_history_snapshot **out, lc_index_seq *seq,
                             lc_error *e) {
  ps_root *root = ps_pouch_state_root(pouch);
  history_snapshot *s;
  int rc;
  *out = NULL;
  *seq = 0;
  if (!root)
    return lc_error_set(e, LC_ERR_UNSUPPORTED, 0,
                        "history rescans require single-file Pouch", NULL, NULL,
                        "pouch");
  s = lc_calloc_with_allocator(&pouch->allocator, 1, sizeof(*s));
  if (!s)
    return lc_error_set(e, LC_ERR_NOMEM, 0, "cannot allocate history snapshot",
                        NULL, NULL, "pouch");
  s->pub.visit = visit;
  s->pub.impl = s;
  s->pouch = pouch;
  s->name = name;
  rc = ps_root_namespace_acquire(root, name, 1, &s->ns, e);
  if (rc == LC_OK)
    rc = ps_namespace_state_view_open(s->ns, &s->view, e);
  if (rc == LC_OK)
    rc = lc_pouch_state_backup_capture(pouch, replay, s->view, &s->records, e);
  if (rc == LC_OK)
    rc = lc_pouch_state_snapshot_visit(s->records, watermark, seq, e);
  if (rc == LC_OK)
    *out = &s->pub;
  else
    ps_history_snapshot_close(&s->pub);
  return rc;
}
