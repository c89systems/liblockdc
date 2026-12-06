#include "lc_api_internal.h"
#include "lc_intcompat.h"
#include "namespace_internal.h"
#include "wire.h"
#include <string.h>

#define HISTORY_CUT_BYTES 16U
static const char history_cut_marker[] = PS_NAMESPACE_HISTORY_CUT_MARKER;

int ps_ns_history_cut_load(ps_namespace *ns, ps_history_cut *cut, ps_ref *ref,
                           lc_error *e) {
  ps_catalog_view *view = NULL;
  ps_catalog_info info;
  const unsigned char *bytes;
  size_t length;
  int rc;
  memset(cut, 0, sizeof(*cut));
  rc = ps_catalog_get(ns->root->space, ns->identity.owner, PS_CATALOG_MARKER,
                      history_cut_marker, sizeof(history_cut_marker) - 1, &view,
                      e);
  if (rc == LC_OK && view) {
    rc = ps_catalog_view_marker(view, &bytes, &length, e);
    if (rc == LC_OK && (length != HISTORY_CUT_BYTES || !ps_wire_get64(bytes) ||
                        !ps_wire_get64(bytes + 8) ||
                        ps_wire_get64(bytes + 8) > (uint64_t)LC_I64_MAX))
      rc = lc_error_set(e, LC_ERR_PROTOCOL, 0, "invalid namespace history cut",
                        NULL, "pouch_namespace_corrupt", "pouch");
    if (rc == LC_OK) {
      cut->segment = ps_wire_get64(bytes);
      cut->offset = ps_wire_get64(bytes + 8);
      if (ref) {
        rc = ps_catalog_view_info(view, &info, e);
        if (rc == LC_OK)
          *ref = info.revision;
      }
    }
  }
  ps_catalog_view_close(view);
  return rc;
}

typedef struct repack_selection {
  struct ps_namespace_data *data;
  ps_ns_resource *source;
  uint64_t epoch;
  uint64_t tail;
  ps_budget *budget;
  ps_history_cut cut;
  ps_ref cut_ref;
  ps_piece_select_fn gate;
  void *context, *publication;
  ps_piece_publish_fn publish;
  int unused, sealed, cut_loaded, cut_needed, cut_staged;
} repack_selection;
static int unchanged(void *context, lc_error *e) {
  (void)context;
  (void)e;
  return LC_OK;
}
static int busy(lc_error *e) {
  return lc_error_set(e, LC_ERR_INVALID, 0,
                      "namespace body ownership is changing or captured", NULL,
                      "pouch_namespace_busy", "pouch");
}
static int current_source(struct ps_namespace_data *d, ps_ns_resource *r,
                          lc_error *e) {
  return ps_ns_find(d, r->kind, r->id) == r
             ? LC_OK
             : lc_error_set(e, LC_ERR_PENDING, 0,
                            "namespace repack source changed", NULL, NULL,
                            "pouch");
}
static int publish_piece(void *context, lc_error *e) {
  repack_selection *s = context;
  ps_namespace *ns = s->data->ns;
  unsigned char bytes[HISTORY_CUT_BYTES];
  ps_catalog_info selected;
  int rc = LC_OK;

  if (s->cut_needed) {
    ps_wire_put64(bytes, s->cut.segment);
    ps_wire_put64(bytes + 8, s->cut.offset);
    /* A checkpoint certified this offset before any mapping in its prefix
     * was changed. The mapping publication's wait also certifies this marker.
     */
    rc = ps_catalog_stage_marker(ns->root->space, s->budget, ns->identity.owner,
                                 history_cut_marker,
                                 sizeof(history_cut_marker) - 1,
                                 s->cut_ref.incarnation ? &s->cut_ref : NULL,
                                 bytes, sizeof(bytes), &selected, e);
    if (rc == LC_OK)
      s->cut_staged = 1;
  }
  if (rc == LC_OK)
    s->cut_needed = 0;
  return rc == LC_OK ? s->publish(s->publication, e) : rc;
}
static int select_guarded(void *context, lc_error *e) {
  repack_selection *s = context;
  struct ps_namespace_data *d = s->data;
  ps_ns_resource *r = s->source;
  int shared =
      ps_coordination_shared(ps_space_coordination(d->ns->root->space));
  int rc = shared ? ps_ns_enter(d, e) : LC_OK;
  if (rc != LC_OK)
    return rc;
  pthread_mutex_lock(&d->mutex);
  rc = ps_ns_require_unpinned(d, e);
  if (rc == LC_OK)
    rc = current_source(d, r, e);
  if (rc == LC_OK && !s->sealed && r->kind == PS_CATALOG_SEGMENT &&
      r->id != d->active)
    rc = busy(e); /* Retry a newly inactive source after sealing its tail. */
  if (rc == LC_OK)
    rc = ps_key_checkpoint_ranges_select(d->checkpoint, r->kind, r->id,
                                         s->epoch, publish_piece, s, e);
  if (rc == LC_OK && !s->sealed)
    r->sparse = 1;
  pthread_mutex_unlock(&d->mutex);
  if (shared)
    ps_ns_leave(d);
  return rc;
}
static int select_piece(void *context, ps_piece_publish_fn publish,
                        void *publication, lc_error *e) {
  repack_selection *s = context;
  s->publish = publish;
  s->publication = publication;
  return s->gate ? s->gate(s->context, select_guarded, s, e)
                 : select_guarded(s, e);
}
static int finish_tail(void *context, lc_error *e) {
  repack_selection *s = context;
  struct ps_namespace_data *d = s->data;
  ps_ns_resource *r = s->source;
  ps_checkpoint_info coverage;
  ps_stream_info info;
  int rc = ps_ns_enter(d, e), rotate = 0;
  if (rc != LC_OK)
    return rc;
  pthread_mutex_lock(&d->mutex);
  ps_key_checkpoint_info(d->checkpoint, &coverage);
  rc = ps_ns_require_unpinned(d, e);
  if (rc == LC_OK)
    rc = current_source(d, r, e);
  if (rc == LC_OK)
    rc = (!s->unused &&
          (coverage.pending || !coverage.epoch || r->id > coverage.segment ||
           (r->id == coverage.segment && coverage.offset != s->tail)))
             ? busy(e)
             : ps_stream_status(r->stream, &info, e);
  if (rc == LC_OK && info.tail != s->tail)
    rc = busy(e);
  if (rc == LC_OK)
    rc = ps_key_checkpoint_ranges_select(d->checkpoint, r->kind, r->id,
                                         s->epoch, unchanged, NULL, e);
  if (rc == LC_OK && !info.sealed) {
    if (r->kind != PS_CATALOG_SEGMENT || r->id > d->active)
      rc = busy(e);
    else if (d->active == r->id)
      rotate = 1;
  }
  pthread_mutex_unlock(&d->mutex);
  /* Mutation exclusion, not the data/interval mutex, spans the bounded
   * routing/seal I/O. A new view can still defer subsequent map selection.
   * No application producer or encoded-body copy runs under this authority. */
  if (rc == LC_OK && !info.sealed)
    rc = rotate ? ps_ns_rotate(d, s->budget, e)
                : ps_ns_seal_predecessor(d, r->id, e);
  ps_ns_leave(d);
  return rc;
}
static int plan_tail(repack_selection *s, ps_budget_plan *plan, lc_error *e) {
  struct ps_namespace_data *d = s->data;
  ps_ns_resource *r = s->source;
  ps_stream_info info;
  int rc;
  pthread_mutex_lock(&d->mutex);
  rc = current_source(d, r, e);
  if (rc == LC_OK)
    rc = ps_stream_status(r->stream, &info, e);
  if (rc == LC_OK && info.tail != s->tail)
    rc = busy(e);
  if (rc == LC_OK && !info.sealed) {
    if (r->kind != PS_CATALOG_SEGMENT || r->id > d->active)
      rc = busy(e);
    else if (d->active == r->id)
      rc = ps_ns_rotation_plan(d, plan, e);
  }
  pthread_mutex_unlock(&d->mutex);
  return rc;
}
static int deferred(int rc, lc_error *e) {
  if (rc == LC_ERR_PENDING ||
      (rc == LC_ERR_INVALID && e && e->server_code &&
       (!strcmp(e->server_code, "pouch_piece_needs_validation") ||
        !strcmp(e->server_code, "pouch_namespace_busy")))) {
    lc_error_cleanup(e);
    return 1;
  }
  return 0;
}
static int repack_active(struct ps_namespace_data *d, ps_ns_resource *r) {
  ps_ns_resource *job;
  for (job = d->repacking; job; job = job->repack_next)
    if (job->kind == r->kind && job->id == r->id &&
        job->binding.target.incarnation == r->binding.target.incarnation)
      return 1;
  return 0;
}
int ps_namespace_repack_budgeted(ps_namespace *ns, unsigned int kind,
                                 uint64_t id, size_t limit, size_t *ranges_left,
                                 ps_piece_select_fn gate, void *context,
                                 ps_namespace_repack_result *out, lc_error *e) {
  struct ps_namespace_data *d;
  ps_ns_resource *r = NULL, **job;
  ps_stream_info info;
  ps_stream_piece_info piece;
  ps_checkpoint_info coverage;
  ps_checkpoint_ranges live = {0};
  ps_budget_plan plan;
  ps_budget *budget = NULL;
  repack_selection selection = {0};
  uint64_t cursor = 0, cover = 0, encoded, table, footprint;
  int rc, found = 0, matches = 0, partial, unused, shared, inactive = 0;
  int complete = 0;
  if (!out || !limit || !id ||
      (kind != PS_CATALOG_SEGMENT && kind != PS_CATALOG_BODY))
    return lc_error_set(e, LC_ERR_INVALID, 0,
                        "source repack requires identity, limit and output",
                        NULL, NULL, "pouch");
  memset(out, 0, sizeof(*out));
  rc = ps_ns_data_lookup(ns, &d, e);
  if (rc != LC_OK)
    return rc;
  shared = ps_coordination_shared(ps_space_coordination(ns->root->space));
  if (shared)
    rc = ps_ns_enter(d, e);
  if (rc != LC_OK)
    return rc;
  pthread_mutex_lock(&d->mutex);
  r = ps_ns_find(d, kind, id);
  rc = ps_ns_require_unpinned(d, e);
  if (rc == LC_OK &&
      (!d->checkpoint_ready || !r || r->unselected || repack_active(d, r)))
    rc = busy(e);
  if (rc == LC_OK)
    rc = ps_stream_status(r->stream, &info, e);
  if (rc == LC_OK) {
    inactive = kind == PS_CATALOG_SEGMENT && id != d->active;
    ps_key_checkpoint_info(d->checkpoint, &coverage);
    if (coverage.epoch && kind == PS_CATALOG_SEGMENT && id <= coverage.segment)
      cover = id < coverage.segment ? info.tail : coverage.offset;
    else if (coverage.epoch && kind == PS_CATALOG_BODY && info.sealed)
      cover = info.tail;
    selection.epoch = ps_key_checkpoint_source_epoch(d->checkpoint, kind, id);
    if (r->reclaim.epoch == selection.epoch) {
      cursor = r->reclaim.cursor;
      complete = ranges_left && r->reclaim.complete &&
                 r->reclaim.tail == info.tail &&
                 r->reclaim.capacity == info.capacity;
    }
    if (!complete)
      rc = ps_stream_pin_mappings(r->stream, e);
    if (rc == LC_OK && !complete) {
      /* Hold the source and its mappings across the private copy. A shared
       * refresh can install a new owner while this job is outside authority. */
      ps_ns_resource_retain(r);
      __atomic_store_n(&r->repacking, 1, __ATOMIC_RELEASE);
      r->repack_next = d->repacking;
      d->repacking = r;
    } else if (rc != LC_OK)
      ps_ns_resource_park(d, r);
  }
  pthread_mutex_unlock(&d->mutex);
  if (shared)
    ps_ns_leave(d);
  if (rc != LC_OK || complete)
    return rc;
  ps_namespace_retain(ns);
  selection.data = d;
  selection.source = r;
  selection.gate = gate;
  selection.context = context;
  selection.tail = info.tail;
  selection.budget = NULL;
  selection.unused = 0;
  selection.sealed = info.sealed;
  while (rc == LC_OK && out->visited < limit) {
    rc = ps_stream_piece_next(r->stream, cursor, &piece, &found, e);
    if (rc != LC_OK || !found) {
      cursor = 0;
      break;
    }
    unused = kind == PS_CATALOG_SEGMENT && !piece.completed_bytes &&
             piece.base >= info.tail;
    if (!unused && (!piece.completed_bytes || piece.base > cover ||
                    piece.completed_bytes > cover - piece.base)) {
      out->pending = 1;
      cursor = 0; /* revisit older bodies after the next bounded sweep */
      break;
    }
    partial = !info.sealed && (unused || piece.completed_bytes < piece.bytes);
    if (partial && !unused &&
        (kind != PS_CATALOG_SEGMENT ||
         piece.base + piece.completed_bytes != info.tail)) {
      out->pending = 1;
      cursor = 0;
      break;
    }
    ++out->visited;
    /* A new sweep starts from selected key metadata. In particular, a newly
     * superseded body may still belong to the selected checkpoint while its
     * replacement is only an uncovered canonical suffix. Captures after such
     * a mutation wait for the next key checkpoint. Changes after this capture
     * are instead rejected by the source epoch at selection. */
    pthread_mutex_lock(&d->mutex);
    ps_key_checkpoint_info(d->checkpoint, &coverage);
    rc = current_source(d, r, e);
    if (rc == LC_OK)
      rc = coverage.pending && !unused
               ? busy(e)
               : ps_key_checkpoint_ranges(d->checkpoint, kind, id, piece.base,
                                          unused ? piece.bytes
                                                 : piece.completed_bytes,
                                          ranges_left, &live, e);
    pthread_mutex_unlock(&d->mutex);
    if (rc != LC_OK)
      break;
    if (live.epoch != selection.epoch) {
      out->pending = 1;
      cursor = 0;
      break;
    }
    if (unused && live.count) {
      rc = lc_error_set(e, LC_ERR_PROTOCOL, 0,
                        "canonical body extends beyond committed source tail",
                        NULL, NULL, "pouch");
      break;
    }
    selection.unused = unused;
    if (piece.mapped)
      rc = ps_stream_piece_matches(r->stream, piece.base, live.ranges,
                                   live.count, &matches, e);
    else
      matches = live.count == 1 && !live.ranges[0].offset &&
                live.ranges[0].bytes == piece.bytes;
    table = (uint64_t)live.count * 8;
    if (table > (piece.bytes + 7) / 8)
      table = (piece.bytes + 7) / 8;
    encoded = 64 + table + live.bytes;
    footprint = encoded / PS_PAGE * PS_PAGE +
                (encoded % PS_PAGE + PS_CELL - 1) / PS_CELL * PS_CELL;
    /* Do not replace unchanged ranges, or grow an almost entirely live raw
     * piece just to remove its dead sliver. Zero live ranges need no copy. */
    if (rc == LC_OK && !matches &&
        (!live.count || footprint < piece.stored_bytes)) {
      memset(&plan, 0, sizeof(plan));
      plan.maintenance = 1;
      rc = ps_budget_plan_piece(&plan, piece.bytes, live.count, live.bytes, e);
      /* Only a source that stays appendable can later accrue records beyond
       * this cut. The checkpoint already covers sources whose tail is final. */
      if (rc == LC_OK && !selection.cut_loaded && !info.sealed && !partial &&
          !inactive && kind == PS_CATALOG_SEGMENT) {
        ps_history_cut prior;
        rc = ps_ns_history_cut_load(ns, &prior, &selection.cut_ref, e);
        if (rc == LC_OK) {
          selection.cut_loaded = 1;
          selection.cut_needed = id > prior.segment ||
                                 (id == prior.segment && cover > prior.offset);
          selection.cut.segment = id;
          selection.cut.offset = cover;
        }
      }
      if (rc == LC_OK && selection.cut_needed)
        rc = ps_budget_plan_catalog(
            &plan, sizeof(history_cut_marker) - 1 + HISTORY_CUT_BYTES, e);
      if (rc == LC_OK && !info.sealed && (partial || inactive))
        rc = plan_tail(&selection, &plan, e);
      if (rc == LC_OK &&
          (plan.payload_bytes || plan.metadata_bytes || plan.entries))
        rc = ps_budget_open(ns->root->space, &plan, &budget, e);
      selection.budget = budget;
      /* Active full pieces can become sparse behind their checkpoint.
       * An inactive source needs a final tail before it can gain holes. */
      if (rc == LC_OK && !info.sealed && (partial || inactive)) {
        rc = gate ? gate(context, finish_tail, &selection, e)
                  : finish_tail(&selection, e);
        if (rc == LC_OK) {
          info.sealed = 1;
          selection.sealed = 1;
          out->finished_tail = 1;
        }
      }
      if (rc == LC_OK)
        rc = ps_stream_piece_repack(r->stream, piece.base, budget, live.ranges,
                                    live.count, select_piece, &selection, e);
      if (rc != LC_OK && selection.cut_staged)
        (void)ps_flush(ns->root->space, NULL);
      selection.cut_staged = 0;
      if (rc == LC_OK) {
        ++out->replaced;
        out->body_bytes += live.bytes;
        if (live.count)
          out->mapping_bytes += encoded;
      }
      if (budget) {
        (void)ps_budget_close(budget, NULL);
        budget = NULL;
      }
      if (deferred(rc, e)) {
        out->pending = 1;
        rc = LC_OK;
        cursor = piece.base;
        lc_free_with_allocator(NULL, live.ranges);
        memset(&live, 0, sizeof(live));
        break; /* retry this generation after its canonical state settles */
      }
    }
    lc_free_with_allocator(NULL, live.ranges);
    memset(&live, 0, sizeof(live));
    if (rc == LC_OK)
      cursor = piece.base + piece.bytes;
  }
  lc_free_with_allocator(NULL, live.ranges);
  if (rc == LC_OK && out->visited == limit && cursor) {
    rc = ps_stream_piece_next(r->stream, cursor, &piece, &found, e);
    if (rc == LC_OK) {
      out->pending = found;
      if (!found)
        cursor = 0;
    }
  }
  if (deferred(rc, e)) {
    out->pending = 1;
    rc = LC_OK;
  }
  pthread_mutex_lock(&d->mutex);
  /* Even an unchanged piece was checked against the sweep's live ranges.
   * A mutation can make its storage reclaimable before the sweep ends. */
  if (rc == LC_OK &&
      (current_source(d, r, NULL) != LC_OK ||
       ps_key_checkpoint_ranges_select(d->checkpoint, kind, id, selection.epoch,
                                       unchanged, NULL, NULL) != LC_OK)) {
    out->pending = 1;
    cursor = 0;
  }
  /* A blocked neighbour must not make terminal maintenance spend its piece
   * allowance on this source again. Changes to live ranges or stream size
   * make the source eligible for another scan. */
  r->reclaim.cursor = cursor;
  r->reclaim.epoch = selection.epoch;
  r->reclaim.tail = info.tail;
  r->reclaim.capacity = info.capacity;
  r->reclaim.complete = ranges_left && rc == LC_OK && !out->pending;
  for (job = &d->repacking; *job != r; job = &(*job)->repack_next) {
  }
  *job = r->repack_next;
  r->repack_next = NULL;
  __atomic_store_n(&r->repacking, 0, __ATOMIC_RELEASE);
  ps_ns_resource_park(d, r);
  pthread_mutex_unlock(&d->mutex);
  ps_ns_resource_release(r);
  ps_namespace_release(ns);
  return rc;
}
int ps_namespace_repack(ps_namespace *ns, unsigned int kind, uint64_t id,
                        size_t limit, ps_piece_select_fn gate, void *context,
                        ps_namespace_repack_result *out, lc_error *e) {
  return ps_namespace_repack_budgeted(ns, kind, id, limit, NULL, gate, context,
                                      out, e);
}
