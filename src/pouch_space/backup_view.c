#include "backup_view.h"
#include "lc_api_internal.h"
#include "lc_pouch_internal.h"
#include "namespace_work.h"
#include "outbox_markers.h"
#include "pouch_internal.h"
#include "root_internal.h"

typedef struct backup_marker {
  ps_catalog_view *view;
  struct backup_marker *next;
  size_t length;
} backup_marker;

struct ps_backup_namespace {
  ps_namespace *owner;
  ps_namespace_view *state, *history;
  lc_pouch_generation acknowledged;
  ps_backup_collection *collections;
  backup_marker *markers;
  lc_pouch_retention_work retention;
  int terminal, incomplete_history;
  char *name;
  struct ps_backup_namespace *next;
};

struct ps_backup_view {
  lc_pouch *pouch;
  ps_backup_namespace *first, **next;
  ps_backup_cut cut;
  int recover, change_codec, allow_history_gap;
};

static int failure(lc_error *e, int code, const char *server_code,
                   const char *message) {
  return lc_error_set(e, code, 0, message, NULL, server_code, "pouch");
}

static int unavailable_history(int rc, const lc_error *e) {
  return rc == LC_ERR_PROTOCOL && e && e->server_code &&
         !strcmp(e->server_code, "pouch_history_unavailable");
}

static void namespace_close(lc_pouch *pouch, ps_backup_namespace *ns) {
  const lc_allocator *a = &pouch->allocator;
  backup_marker *marker;
  while (ns->markers) {
    marker = ns->markers;
    ns->markers = marker->next;
    ps_catalog_view_close(marker->view);
    lc_free_with_allocator(a, marker);
  }
  lc_pouch_retention_work_cleanup(pouch, &ns->retention);
  ps_backup_collections_close(ns->collections);
  ps_namespace_view_close(ns->history);
  ps_namespace_view_close(ns->state);
  ps_namespace_release(ns->owner);
  lc_free_with_allocator(a, ns->name);
  lc_free_with_allocator(a, ns);
}

static void reset(ps_backup_view *view) {
  ps_backup_namespace *ns, *next;
  for (ns = view->first; ns; ns = next) {
    next = ns->next;
    namespace_close(view->pouch, ns);
  }
  view->first = NULL;
  view->next = &view->first;
}

void ps_backup_view_close(ps_backup_view *view) {
  if (!view)
    return;
  reset(view);
  lc_free_with_allocator(&view->pouch->allocator, view);
}

static int capture_marker(void *arg, const void *name, size_t length,
                          const ps_catalog_info *expected, lc_error *e) {
  ps_backup_namespace *ns = arg;
  ps_root *root = ns->owner->root;
  const lc_allocator *a = &root->crypto_allocator;
  backup_marker *marker;
  ps_catalog_info info;
  int rc;
  if (length == sizeof(PS_NAMESPACE_HISTORY_CUT_MARKER) - 1 &&
      !memcmp(name, PS_NAMESPACE_HISTORY_CUT_MARKER, length))
    return LC_OK;
  marker = lc_calloc_with_allocator(a, 1, sizeof(*marker) + length);
  if (!marker)
    return failure(e, LC_ERR_NOMEM, NULL, "cannot capture Pouch backup marker");
  rc = ps_catalog_get(root->space, ns->owner->identity.owner, PS_CATALOG_MARKER,
                      name, length, &marker->view, e);
  if (rc == LC_OK && marker->view)
    rc = ps_catalog_view_info(marker->view, &info, e);
  if (rc == LC_OK && (!marker->view || info.revision.incarnation !=
                                           expected->revision.incarnation))
    rc = failure(e, LC_ERR_PENDING, "pouch_backup_root_changed",
                 "Pouch backup marker moved during capture");
  if (rc == LC_OK) {
    marker->length = length;
    memcpy(marker + 1, name, length);
    marker->next = ns->markers;
    ns->markers = marker;
  } else {
    ps_catalog_view_close(marker->view);
    lc_free_with_allocator(a, marker);
  }
  return rc;
}

static int capture_namespace(const char *name, const ps_namespace_info *info,
                             void *arg, lc_error *e) {
  ps_backup_view *view = arg;
  const lc_allocator *a = &view->pouch->allocator;
  ps_backup_namespace *ns = lc_calloc_with_allocator(a, 1, sizeof(*ns));
  lc_pouch_generation current;
  int rc, consumers = 0;
  if (!ns)
    return failure(e, LC_ERR_NOMEM, NULL, "cannot capture backup namespace");
  ns->name = lc_strdup_with_allocator(a, name);
  if (!ns->name) {
    namespace_close(view->pouch, ns);
    return failure(e, LC_ERR_NOMEM, NULL, "cannot copy backup namespace name");
  }
  rc = ps_root_namespace_acquire(ps_pouch_state_root(view->pouch), name, 0,
                                 &ns->owner, e);
  if (rc == LC_OK && view->change_codec)
    rc = ps_history_check_codec_change(ns->owner, e);
  if (rc == LC_OK)
    rc = ps_namespace_view_open(ns->owner, &ns->state, e);
  if (rc == LC_OK)
    rc = ps_namespace_retention_work_load(ns->owner, a, &ns->retention, e);
  if (rc == LC_OK)
    rc = ps_namespace_work_get(ns->owner, LC_POUCH_STORAGE_WORK_TERMINAL,
                               &ns->terminal, e);
  if (rc == LC_OK)
    rc = ps_backup_collections_capture(ns->owner, view->recover,
                                       &ns->collections, e);
  if (rc == LC_OK)
    rc =
        ps_catalog_visit(ps_root_space(ps_pouch_state_root(view->pouch)),
                         info->owner, PS_CATALOG_MARKER, capture_marker, ns, e);
  /* Compaction can reclaim bodies referenced by acknowledged or unpinned
   * records. Both backups and upgrades copy history owed to consumers. */
  if (rc == LC_OK)
    rc = lc_pouch_history_oldest_acknowledged(view->pouch, name, &consumers,
                                              &ns->acknowledged, e);
  if (rc == LC_OK && consumers)
    rc = lc_pouch_state_index_seq(view->pouch, name, &current, e);
  if (rc == LC_OK && consumers && ns->acknowledged < current) {
    rc = ps_namespace_history_view_open(ns->owner, ns->acknowledged,
                                        &ns->history, e);
    if (view->allow_history_gap && unavailable_history(rc, e)) {
      ns->incomplete_history = 1;
      lc_error_cleanup(e);
      rc = LC_OK;
    }
  }
  if (rc != LC_OK)
    namespace_close(view->pouch, ns);
  else {
    *view->next = ns;
    view->next = &ns->next;
  }
  return rc;
}

static int view_open(lc_pouch *pouch, int recover, int change_codec,
                     int allow_history_gap, ps_backup_view **out, lc_error *e) {
  ps_root *root = ps_pouch_state_root(pouch);
  ps_space *space;
  ps_backup_view *view;
  ps_backup_cut after;
  int rc, attempt;
  if (out)
    *out = NULL;
  if (!root || !out || (recover && !pouch->single_writer))
    return failure(e, LC_ERR_INVALID, NULL, "backup requires a container root");
  view = lc_calloc_with_allocator(&pouch->allocator, 1, sizeof(*view));
  if (!view)
    return failure(e, LC_ERR_NOMEM, NULL, "cannot allocate Pouch backup view");
  view->pouch = pouch;
  view->recover = recover;
  view->change_codec = change_codec;
  view->allow_history_gap = allow_history_gap;
  view->next = &view->first;
  space = ps_root_space(root);
  if (recover) {
    rc = ps_root_namespace_visit(root, capture_namespace, view, e);
    if (rc == LC_OK)
      rc = ps_backup_cut_capture(space, &view->cut, e);
    if (rc == LC_OK)
      *out = view;
    else
      ps_backup_view_close(view);
    return rc;
  }
  for (attempt = 0; attempt < 8; ++attempt) {
    rc = ps_backup_cut_capture(space, &view->cut, e);
    if (rc == LC_OK)
      rc = ps_root_namespace_visit(root, capture_namespace, view, e);
    if (rc == LC_OK)
      rc = ps_backup_cut_capture(space, &after, e);
    if (rc != LC_OK && rc != LC_ERR_PENDING)
      break;
    if (rc == LC_OK && ps_backup_cut_equal(&view->cut, &after)) {
      *out = view;
      return LC_OK;
    }
    reset(view);
    lc_error_cleanup(e);
  }
  ps_backup_view_close(view);
  return rc != LC_OK && rc != LC_ERR_PENDING
             ? rc
             : failure(e, LC_ERR_PENDING, "pouch_backup_root_changed",
                       "Pouch root kept changing during backup capture");
}
int ps_backup_view_open(lc_pouch *pouch, ps_backup_view **out, lc_error *e) {
  return view_open(pouch, 0, 0, 0, out, e);
}

int ps_backup_view_merge(lc_pouch *pouch, ps_backup_view **out, lc_error *e) {
  return view_open(pouch, 0, 0, 1, out, e);
}

int ps_backup_view_upgrade(lc_pouch *pouch, int change_codec,
                           ps_backup_view **out, lc_error *e) {
  return view_open(pouch, 1, change_codec, 1, out, e);
}

const ps_backup_cut *ps_backup_view_cut(const ps_backup_view *view) {
  return &view->cut;
}

int ps_backup_view_visit(const ps_backup_view *view, ps_backup_namespace_fn fn,
                         void *arg, lc_error *e) {
  const ps_backup_namespace *ns;
  int rc = LC_OK;
  for (ns = view->first; rc == LC_OK && ns; ns = ns->next)
    rc = fn(arg, ns, e);
  return rc;
}

const char *ps_backup_namespace_name(const ps_backup_namespace *ns) {
  return ns->name;
}

ps_namespace *ps_backup_namespace_owner(const ps_backup_namespace *ns) {
  return ns->owner;
}

const ps_backup_collection *
ps_backup_namespace_collections(const ps_backup_namespace *ns) {
  return ns->collections;
}

const lc_pouch_retention_work *
ps_backup_namespace_retention(const ps_backup_namespace *ns) {
  return &ns->retention;
}

int ps_backup_namespace_terminal(const ps_backup_namespace *ns) {
  return ns->terminal;
}

int ps_backup_namespace_markers(const ps_backup_namespace *ns,
                                ps_backup_marker_fn fn, void *arg,
                                lc_error *e) {
  const backup_marker *marker;
  const unsigned char *value;
  size_t length;
  int rc = LC_OK;
  for (marker = ns->markers; rc == LC_OK && marker; marker = marker->next) {
    rc = ps_catalog_view_marker(marker->view, &value, &length, e);
    if (rc == LC_OK)
      rc = fn(arg, marker + 1, marker->length, value, length, e);
  }
  return rc;
}

static int replay(void *arg, lc_pouch_storage_visit_fn fn, void *context,
                  lc_error *e) {
  return ps_namespace_view_visit(arg, 0, fn, context, e);
}

typedef struct compact_visit {
  ps_namespace_record_fn visit;
  void *arg;
} compact_visit;

static int visit_decision(void *arg, uint64_t id,
                          const lc_pouch_state_entry *entry, lc_error *e) {
  compact_visit *visit = arg;
  return entry->decision ? visit->visit(visit->arg, id, entry, e) : LC_OK;
}

static int visit_record(void *arg, const lc_pouch_state_entry *entry,
                        lc_error *e) {
  compact_visit *visit = arg;
  return visit->visit(visit->arg, 0, entry, e);
}

int ps_backup_namespace_records(lc_pouch *pouch, const ps_backup_namespace *ns,
                                ps_namespace_record_fn fn, void *arg,
                                lc_error *e) {
  lc_pouch_state_snapshot *snapshot = NULL;
  compact_visit visit;
  int rc;
  visit.visit = fn;
  visit.arg = arg;
  rc = lc_pouch_state_backup_capture(pouch, replay, ns->state, &snapshot, e);
  if (rc == LC_OK)
    rc = lc_pouch_state_snapshot_visit(snapshot, visit_record, &visit, e);
  lc_pouch_state_snapshot_close(snapshot);
  if (rc == LC_OK)
    rc = ps_namespace_view_visit(ns->state, 0, visit_decision, &visit, e);
  return rc;
}

typedef struct history_visit {
  ps_namespace_record_fn visit;
  void *arg;
  lc_pouch_generation acknowledged;
} history_visit;

static int visit_history(void *arg, uint64_t id,
                         const lc_pouch_state_entry *entry, lc_error *e) {
  history_visit *visit = arg;
  return entry->index_seq > visit->acknowledged
             ? visit->visit(visit->arg, id, entry, e)
             : LC_OK;
}

int ps_backup_namespace_history(const ps_backup_namespace *ns,
                                ps_namespace_record_fn fn, void *arg,
                                lc_error *e) {
  history_visit visit;
  if (ns->incomplete_history)
    return failure(e, LC_ERR_PROTOCOL, "pouch_history_unavailable",
                   "cannot verify all pending Pouch history");
  if (!ns->history)
    return LC_OK;
  visit.visit = fn;
  visit.arg = arg;
  visit.acknowledged = ns->acknowledged;
  return ps_namespace_view_visit(ns->history, 0, visit_history, &visit, e);
}

typedef struct seed_visit {
  ps_namespace_record_fn visit;
  void *arg;
  lc_pouch_generation acknowledged, through;
} seed_visit;

static int seed_history(void *arg, uint64_t id,
                        const lc_pouch_state_entry *entry, lc_error *e) {
  seed_visit *seed = arg;
  if (entry->record_type != LC_POUCH_STATE_RECORD_HIGH_WATER &&
      entry->index_seq > seed->through)
    seed->through = entry->index_seq;
  return seed->visit(seed->arg, id, entry, e);
}

static int seed_current(void *arg, uint64_t id,
                        const lc_pouch_state_entry *entry, lc_error *e) {
  seed_visit *seed = arg;
  /* History replay verified a contiguous sequence of revisions. A live body
   * in that interval already has its canonical revision in the replacement. */
  if (entry->found && entry->payload_span.present &&
      entry->index_seq > seed->acknowledged &&
      entry->index_seq <= seed->through)
    return LC_OK;
  return seed->visit(seed->arg, id, entry, e);
}

int ps_backup_namespace_seed_records(lc_pouch *pouch,
                                     const ps_backup_namespace *ns,
                                     ps_namespace_record_fn fn, void *arg,
                                     int *needs_rescan, lc_error *e) {
  seed_visit seed;
  int rc;
  if (!ns->history && !ns->incomplete_history)
    return ps_backup_namespace_records(pouch, ns, fn, arg, e);
  seed.visit = fn;
  seed.arg = arg;
  seed.acknowledged = seed.through = ns->acknowledged;
  rc = ps_backup_namespace_history(ns, seed_history, &seed, e);
  if (needs_rescan && unavailable_history(rc, e)) {
    *needs_rescan = 1;
    lc_error_cleanup(e);
    rc = LC_OK;
  }
  if (rc == LC_OK)
    rc = ps_backup_namespace_records(pouch, ns, seed_current, &seed, e);
  return rc;
}
