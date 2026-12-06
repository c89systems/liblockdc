#include "lc_api_internal.h"
#include "lc_intcompat.h"
#include "lc_pouch_internal.h"
#include "namespace.h"
#include "namespace_work.h"
#include "outbox_markers.h"
#include "pouch_internal.h"
#include "root_internal.h"
#include <string.h>

enum {
  MAINTENANCE_PIECES = PS_NAMESPACE_REPACK_BYTES / PS_STREAM_PIECE_BYTES,
  TERMINAL_RANGE_WORK = 256,
  TERMINAL_REPACK_RESERVE = TERMINAL_RANGE_WORK / 2
};
typedef struct compact {
  lc_pouch *pouch;
  const char *name, *reason;
  ps_namespace *ns;
  ps_namespace_status before, after;
  const lc_pouch_maintenance_options *options;
  lc_pouch_maintenance_result *maintenance;
  ps_pouch_compaction_result result;
  uint64_t candidates, bytes, obsolete_segments;
  uint64_t selected_id, selected_bytes, terminal_source_id, terminal_plan_id;
  ps_namespace_retirement *retirements[PS_NAMESPACE_RETIRE_LIMIT];
  size_t retirement_count, pieces_left, ranges_left;
  unsigned int selected_kind, terminal_source_kind, terminal_plan_kind;
  int background, terminal_present, terminal_plan_pending;
  int terminal_turn_done;
} compact;
static int fail(lc_error *e, int code, const char *message) {
  return lc_error_set(e, code, 0, message, NULL, NULL, "pouch");
}
static uint64_t background_minimum(const compact *w, int closed) {
  uint64_t minimum = w->pouch->compaction_min_reclaimable_bytes;
  if (w->options && w->options->terminal_reclaim &&
      (!closed || w->pouch->terminal_reclaim_min_bytes < minimum))
    minimum = w->pouch->terminal_reclaim_min_bytes;
  return minimum > PS_NAMESPACE_REPACK_BYTES ? PS_NAMESPACE_REPACK_BYTES
                                             : minimum;
}
static int background_stopping(const compact *w) {
  return w->background && lc_pouch_compaction_stopping(w->pouch);
}
static int stop_pending(lc_error *e) {
  return fail(e, LC_ERR_PENDING, "background maintenance is stopping");
}
static int compact_namespace(compact *w, lc_pouch_state_precondition_fn fn,
                             void *context, lc_error *e) {
  if (background_stopping(w))
    return stop_pending(e);
  if (w->background)
    return lc_pouch_state_with_background_namespace_lock(w->pouch, w->name, fn,
                                                         context, e);
  return lc_pouch_state_with_namespace_lock(w->pouch, w->name, fn, context, e);
}
static uint64_t candidate_bytes(const compact *w,
                                const ps_namespace_source *source,
                                size_t *ranges_left) {
  uint64_t bytes = source->stored_bytes;
  int terminal = w->options && w->options->terminal_reclaim;
  uint64_t active_size = w->background ? source->tail : bytes;
  int active = !w->options || w->options->force ||
               (terminal ? active_size >= w->pouch->terminal_reclaim_min_bytes
                         : w->background);
  if ((source->kind != PS_CATALOG_SEGMENT && source->kind != PS_CATALOG_BODY) ||
      !source->stored_bytes ||
      (source->kind == PS_CATALOG_SEGMENT &&
       source->id == w->before.active_segment && !active))
    return 0;
  if (w->background) {
    uint64_t live = source->live_bytes;
    uint64_t minimum = background_minimum(w, source->closed);
    if (live && w->terminal_present) {
      bytes = source->payload_bytes;
      /* Shared body references can otherwise hide eligible dead space.
       * Calculate the union only if the fast estimate could reject work. */
      if (live >= bytes || bytes - live < minimum) {
        live = ps_namespace_source_live_bytes(w->ns, source->kind, source->id,
                                              ranges_left);
        if (live == LC_U64_MAX)
          return LC_U64_MAX;
        if (!live)
          bytes = source->stored_bytes;
      }
    }
    if (live >= bytes)
      return 0;
    bytes -= live;
    /* Terminal selection discounts the actual mapping overhead above. The
     * ordinary estimate keeps its conservative per-run discount. */
    if (live && !w->terminal_present) {
      if (source->runs > bytes / PS_PAGE)
        return 0;
      bytes -= source->runs * PS_PAGE;
    }
    /* A sparse source has already been repacked. Its mapping may have
     * removed enough bytes to fall below the initial threshold before the
     * sweep reached the end. Sparse storage survives owner replacement. */
    if (bytes < minimum &&
        !(terminal && source->payload_bytes < source->capacity))
      return 0;
  }
  return bytes;
}
static int candidate(void *context, const ps_namespace_source *source,
                     lc_error *e) {
  compact *w = context;
  size_t ranges_before = w->ranges_left;
  uint64_t bytes = candidate_bytes(w, source, &w->ranges_left);
  if (ranges_before && !w->ranges_left) {
    w->terminal_plan_kind = source->kind;
    w->terminal_plan_id = source->id;
  }
  if (bytes == LC_U64_MAX) {
    w->terminal_plan_pending = 1;
    return LC_OK;
  }
  if (!bytes)
    return LC_OK;
  if (w->background) {
    if (!source->live_bytes && source->kind == PS_CATALOG_SEGMENT &&
        source->closed)
      ++w->obsolete_segments;
    if (!w->terminal_present && bytes > w->selected_bytes) {
      w->selected_bytes = bytes;
      w->selected_kind = source->kind;
      w->selected_id = source->id;
    }
  }
  if (bytes > LC_U64_MAX - w->bytes)
    return fail(e, LC_ERR_PROTOCOL, "maintenance candidate size overflow");
  ++w->candidates;
  w->bytes += bytes;
  return LC_OK;
}
static int history_pinned(compact *w, int *pinned, lc_error *e) {
  lc_pouch_generation ack, current;
  int found, rc = ps_history_markers_present(w->ns, &found, e);

  *pinned = 0;
  if (rc == LC_OK && found)
    rc = lc_pouch_history_oldest_acknowledged(w->pouch, w->name, &found, &ack,
                                              e);
  if (rc == LC_OK && found) {
    rc = lc_pouch_state_index_seq(w->pouch, w->name, &current, e);
    if (rc == LC_OK)
      *pinned = ack < current;
  }
  return rc;
}

static int require_history_releasable(compact *w, lc_error *e) {
  int pinned, rc = history_pinned(w, &pinned, e);
  if (rc == LC_OK && pinned)
    rc = fail(e, LC_ERR_PENDING, "namespace history is pinned");
  return rc;
}

typedef struct compact_piece {
  compact *work;
  ps_piece_publish_fn publish;
  void *context;
} compact_piece;

static int select_piece(void *context, lc_error *e) {
  compact_piece *piece = context;
  int rc = require_history_releasable(piece->work, e);
  if (rc == LC_OK)
    rc = piece->publish(piece->context, e);
  return rc;
}

static int select_logical(void *context, ps_piece_publish_fn publish,
                          void *publication, lc_error *e) {
  compact_piece piece;
  piece.work = context;
  piece.publish = publish;
  piece.context = publication;
  return compact_namespace(context, select_piece, &piece, e);
}
typedef struct retire_task {
  compact *work;
  unsigned int kind;
  uint64_t id;
  int active;
  ps_namespace_retirement *retirement;
} retire_task;
static int retire_locked(void *context, lc_error *e) {
  retire_task *task = context;
  compact *w = task->work;
  int rc = require_history_releasable(w, e);
  if (rc != LC_OK)
    return rc;
  if (task->active)
    return ps_namespace_unlink_active(w->ns, task->id, &task->retirement, e);
  if (ps_namespace_source_refs(w->ns, task->kind, task->id)) {
    ++w->result.pending_sources;
    return LC_OK;
  }
  rc = ps_namespace_reclaim(w->ns, task->kind, task->id, e);
  if (rc == LC_OK)
    ++w->result.reclaimed_sources;
  return rc;
}
static int retire_source(void *context, const ps_namespace_source *source,
                         lc_error *e) {
  compact *w = context;
  ps_namespace_repack_result repack;
  retire_task task = {0};
  uint64_t reclaimed = w->result.reclaimed_sources;
  int terminal = w->background && w->terminal_present;
  int rc;
  if (background_stopping(w))
    return stop_pending(e);
  if ((source->kind != PS_CATALOG_SEGMENT && source->kind != PS_CATALOG_BODY) ||
      (source->kind == PS_CATALOG_SEGMENT &&
       source->id > w->after.covered_segment) ||
      (w->background && !w->terminal_present &&
       (source->kind != w->selected_kind || source->id != w->selected_id)))
    return LC_OK;
  if (terminal) {
    uint64_t bytes;
    size_t cached_only = 0;
    bytes = candidate_bytes(w, source, &cached_only);
    if (bytes == LC_U64_MAX) {
      rc = LC_ERR_PENDING;
      goto outcome;
    }
    if (!bytes)
      return LC_OK;
    /* Charge exact scans even when no mapping can shrink. */
    if (w->terminal_turn_done || !w->pieces_left) {
      ++w->result.pending_sources;
      return LC_OK;
    }
    w->terminal_source_kind = source->kind;
    w->terminal_source_id = source->id;
  }
  task.work = w;
  task.kind = source->kind;
  task.id = source->id;
  if (source->kind == PS_CATALOG_SEGMENT &&
      source->id == w->after.active_segment && source->tail &&
      !ps_namespace_source_refs(w->ns, source->kind, source->id)) {
    task.active = 1;
    rc = compact_namespace(w, retire_locked, &task, e);
    task.active = 0;
    if (task.retirement) {
      int retired = ps_namespace_retire_unlinked(w->ns, task.retirement,
                                                 rc == LC_OK ? e : NULL);
      if (retired == LC_OK)
        ++w->result.reclaimed_sources;
      if (rc == LC_OK)
        rc = retired;
      goto outcome;
    }
    if (rc != LC_OK)
      goto outcome;
  }
  if (!source->closed ||
      ps_namespace_source_refs(w->ns, source->kind, source->id)) {
    rc = ps_namespace_repack_budgeted(
        w->ns, source->kind, source->id,
        terminal ? w->pieces_left : MAINTENANCE_PIECES,
        terminal ? &w->ranges_left : NULL, select_logical, w, &repack, e);
    if (terminal)
      w->pieces_left -= (size_t)repack.visited;
    if (rc == LC_OK) {
      w->result.body_bytes += repack.body_bytes;
      w->result.copied_bytes += repack.mapping_bytes;
      if (repack.replaced)
        w->terminal_turn_done = 1;
      if (repack.pending)
        ++w->result.pending_sources;
      else if ((source->closed || repack.finished_tail) &&
               !ps_namespace_source_refs(w->ns, source->kind, source->id)) {
        rc = compact_namespace(w, retire_locked, &task, e);
      }
    }
  } else {
    rc = compact_namespace(w, retire_locked, &task, e);
  }
outcome:
  if (w->result.reclaimed_sources != reclaimed)
    w->terminal_turn_done = 1;
  if (rc == LC_ERR_PENDING ||
      (rc == LC_ERR_INVALID && e && e->server_code &&
       !strcmp(e->server_code, "pouch_namespace_busy"))) {
    lc_error_cleanup(e);
    ++w->result.pending_sources;
    return LC_OK;
  }
  return rc;
}
static int sweep_sources(compact *w, lc_error *e) {
  ps_namespace *ns = w->ns;
  int rc;
  if (!w->background || !w->terminal_present)
    return ps_namespace_sources_visit(ns, retire_source, w, e);
  w->pieces_left = MAINTENANCE_PIECES;
  /* Exact planning cannot consume the allowance reserved for known work. */
  w->ranges_left += TERMINAL_REPACK_RESERVE;
  rc = ps_namespace_sources_visit_after(
      ns, w->terminal_source_kind, w->terminal_source_id, retire_source, w, e);
  if (rc == LC_OK) {
    /* A deferred attempt still advances the next turn. Every turn wraps over
     * the full capture so skipped candidates continue to hold the work hint. */
    pthread_mutex_lock(&ns->maintenance);
    ns->terminal_source_kind = w->terminal_source_kind;
    ns->terminal_source_id = w->terminal_source_id;
    pthread_mutex_unlock(&ns->maintenance);
  }
  return rc;
}
static int checkpoint_sources(compact *w, lc_error *e) {
  int rc = ps_namespace_checkpoint_flush(w->ns, e);
  if (rc == LC_OK)
    rc = ps_namespace_status_get(w->ns, &w->after, e);
  return rc;
}
static int compact_locked(void *context, lc_error *e) {
  compact *w = context;
  uint64_t closed, pending, minimum_bytes;
  unsigned long minimum_segments;
  int present, rc, pinned, checkpointed = 0;
  if (background_stopping(w))
    return stop_pending(e);
  rc = w->pouch->storage.ops->namespace_open(w->pouch->storage.context, w->name,
                                             0, (void **)&w->ns, e);
  if (rc == LC_OK && w->options)
    rc = ps_namespace_work_get(w->ns, LC_POUCH_STORAGE_WORK_ORDINARY, &present,
                               e);
  if (rc == LC_OK && w->options && w->options->terminal_reclaim)
    rc = ps_namespace_work_get(w->ns, LC_POUCH_STORAGE_WORK_TERMINAL,
                               &w->terminal_present, e);
  if (rc == LC_OK)
    rc = ps_namespace_status_get(w->ns, &w->before, e);
  w->after = w->before;
  if (rc == LC_OK)
    rc = history_pinned(w, &pinned, e);
  if (rc == LC_OK && pinned) {
    w->result.skipped = 1;
    w->reason = "history-consumer-behind";
    return LC_OK;
  }
  if (rc == LC_OK)
    rc = ps_namespace_reap(w->ns, &closed, &pending, e);
  if (rc != LC_OK)
    return rc;
  if (w->maintenance) {
    w->maintenance->cleanup_deleted_count += (unsigned long)closed;
    w->maintenance->cleanup_pending_count += (unsigned long)pending;
  }
  if ((!w->before.active_segment && !w->before.checkpoint_keys) ||
      (!w->before.checkpoint_epoch && !w->before.tail && !w->before.runs &&
       w->before.active_segment == 1)) {
    w->result.skipped = 1;
    w->reason = "no-candidates";
  } else if (w->options && (w->options->cleanup_only ||
                            w->options->retention_updated_before_unix > 0)) {
    w->result.skipped = 1;
    w->reason = "cleanup-complete";
  }
  if (w->result.skipped)
    return LC_OK;
  if (w->background && w->before.runs)
    rc = ps_namespace_checkpoint_recover(w->ns, e);
  if (rc == LC_OK && w->background && w->terminal_present) {
    pthread_mutex_lock(&w->ns->maintenance);
    w->terminal_source_kind = w->ns->terminal_source_kind;
    w->terminal_source_id = w->ns->terminal_source_id;
    w->terminal_plan_kind = w->ns->terminal_plan_kind;
    w->terminal_plan_id = w->ns->terminal_plan_id;
    pthread_mutex_unlock(&w->ns->maintenance);
    /* A below-threshold terminal pass must still finish canonical metadata
     * work. Plan candidates against the checkpoint that can clear the hint. */
    rc = ps_namespace_status_get(w->ns, &w->after, e);
    if (rc == LC_OK && w->after.pending_keys) {
      rc = checkpoint_sources(w, e);
      checkpointed = 1;
    }
  }
  if (rc == LC_OK)
    rc = ps_namespace_sources_visit_after(w->ns, w->terminal_plan_kind,
                                          w->terminal_plan_id, candidate, w, e);
  if (rc == LC_OK && !w->ranges_left) {
    /* Advance planning even if every candidate needs more range work and
     * there will be no repack sweep this turn. */
    pthread_mutex_lock(&w->ns->maintenance);
    w->ns->terminal_plan_kind = w->terminal_plan_kind;
    w->ns->terminal_plan_id = w->terminal_plan_id;
    pthread_mutex_unlock(&w->ns->maintenance);
  }
  if (rc == LC_OK && w->maintenance) {
    w->maintenance->candidate_segment_count = (unsigned long)w->candidates;
    w->maintenance->candidate_bytes = w->bytes;
  }
  if (rc == LC_OK && w->options && !w->options->force) {
    minimum_segments = w->options->terminal_reclaim
                           ? 1UL
                           : w->pouch->compaction_min_segment_count;
    minimum_bytes = w->options->terminal_reclaim
                        ? w->pouch->terminal_reclaim_min_bytes
                        : w->pouch->compaction_min_reclaimable_bytes;
    if (!w->pouch->background_compaction_enabled)
      w->reason = "disabled";
    else if (!w->candidates)
      w->reason = "no-candidates";
    else if (!w->background && w->candidates < minimum_segments)
      w->reason = "below-segment-threshold";
    else if (!w->background && w->bytes < minimum_bytes)
      w->reason = "below-reclaimable-threshold";
    if (w->reason) {
      w->result.skipped = 1;
      return LC_OK;
    }
  }
  if (rc == LC_OK && background_stopping(w))
    return stop_pending(e);
  if (rc == LC_OK && !checkpointed)
    rc = checkpoint_sources(w, e);
  if (rc == LC_OK) {
    w->result.snapshot = w->after.checkpoint_epoch;
    w->result.boundary = w->after.covered_segment;
    w->result.records = w->after.checkpoint_keys;
    w->result.metadata_bytes = w->before.pending_metadata_bytes;
  }
  /* Use the shared durability wait when there is a backlog of whole sources.
   * A lone eligible source stays in the ordinary candidate ranking. */
  if (rc == LC_OK && w->obsolete_segments > 1 && background_stopping(w))
    return stop_pending(e);
  if (rc == LC_OK && w->obsolete_segments > 1)
    rc = ps_namespace_unlink_covered(w->ns, background_minimum(w, 1),
                                     w->retirements, &w->retirement_count, e);
  return rc;
}
static int reap_finished(compact *w, lc_error *e) {
  uint64_t closed, pending;
  int rc = ps_namespace_reap(w->ns, &closed, &pending, e);
  if (rc == LC_OK) {
    w->result.pending_sources += pending;
    if (w->maintenance)
      w->maintenance->cleanup_deleted_count += (unsigned long)closed;
  }
  return rc;
}
static int terminal_complete(const compact *w, const ps_namespace_status *s) {
  if (w->result.pending_sources || w->maintenance->cleanup_pending_count ||
      s->pending_keys)
    return 0;
  if (!w->background)
    return s->tail < w->pouch->terminal_reclaim_min_bytes;
  /* Do not clear the hint if another publication or a new route made
   * work visible after the planning pass. A live tail alone is not work. */
  return s->active_segment == w->after.active_segment &&
         s->tail == w->after.tail &&
         s->checkpoint_epoch == w->after.checkpoint_epoch;
}
static int finish_terminal_locked(void *context, lc_error *e) {
  compact *w = context;
  ps_namespace_status current;
  int rc = ps_namespace_status_get(w->ns, &current, e);
  if (rc == LC_OK && terminal_complete(w, &current))
    rc = reap_finished(w, e);
  if (rc == LC_OK && terminal_complete(w, &current))
    rc = lc_pouch_terminal_reclaim_marker_remove(w->pouch, w->name, e);
  return rc;
}
static int finish_compaction(compact *w, lc_error *e) {
  ps_namespace_status current;
  int rc;
  if (background_stopping(w))
    return stop_pending(e);
  /* Detached sources and abandoned successors are selected under physical
   * namespace and stream authority. A terminal marker also needs a current
   * check serialized with logical mutations. Only take that scope when
   * the physical pass finds a marker eligible for retirement. */
  rc = reap_finished(w, e);
  if (rc != LC_OK || !w->options || !w->options->terminal_reclaim ||
      w->result.pending_sources || w->maintenance->cleanup_pending_count)
    return rc;
  rc = ps_namespace_status_get(w->ns, &current, e);
  if (rc != LC_OK || !terminal_complete(w, &current))
    return rc;
  if (background_stopping(w))
    return stop_pending(e);
  return lc_pouch_state_with_namespace_authority(
      w->pouch, w->name,
      w->background ? LC_POUCH_NAMESPACE_BACKGROUND
                    : LC_POUCH_NAMESPACE_FOREGROUND,
      finish_terminal_locked, w, e);
}
static int compact_run(lc_pouch *pouch, const char *name,
                       const lc_pouch_maintenance_options *options,
                       lc_pouch_maintenance_result *maintenance,
                       ps_pouch_compaction_result *out, lc_error *e) {
  compact w;
  ps_root *root = ps_pouch_state_root(pouch);
  uint64_t orphaned, skipped;
  unsigned int retired;
  size_t i;
  int rc, retirement_rc, settle_terminal;
  memset(&w, 0, sizeof(w));
  if (out)
    memset(out, 0, sizeof(*out));
  if (!root || !name || !name[0])
    return fail(e, LC_ERR_INVALID,
                "container maintenance requires owner and namespace");
  w.pouch = pouch;
  w.name = name;
  w.options = options;
  w.maintenance = maintenance;
  w.background = options && options->background && !options->force;
  w.ranges_left = TERMINAL_RANGE_WORK - TERMINAL_REPACK_RESERVE;
  rc = compact_namespace(&w, compact_locked, &w, e);
  retirement_rc = ps_namespace_retire_unlinked_batch(
      w.ns, w.retirements, w.retirement_count, &retired,
      rc == LC_OK ? e : NULL);
  if (rc == LC_OK)
    rc = retirement_rc;
  for (i = 0; i < w.retirement_count; ++i)
    if (!(retired & (1U << i)))
      ++w.result.pending_sources;
  /* A full batch may have left more sealed sources. Other candidates from
   * the planning pass, including partially live sources, also need a turn. */
  if (w.retirement_count && (w.retirement_count == PS_NAMESPACE_RETIRE_LIMIT ||
                             w.retirement_count < w.candidates))
    ++w.result.pending_sources;
  /* Private encoded copying owns no logical or physical publication gate.
   * Every durable map selection reacquires logical authority and rechecks its
   * captured body generation. Whole-source unlink and work-marker selection
   * are serialized with canonical mutations. Unlinked batch sources and the
   * active predecessor retire physically under stream authority. */
  if (rc == LC_OK && !w.result.skipped && !w.retirement_count)
    rc = sweep_sources(&w, e);
  if (w.terminal_plan_pending && !w.result.pending_sources)
    ++w.result.pending_sources;
  settle_terminal = w.background && w.terminal_present &&
                    (!w.result.skipped || !strcmp(w.reason, "no-candidates"));
  if (rc == LC_OK && settle_terminal && !w.result.pending_sources &&
      !maintenance->cleanup_pending_count) {
    /* Finish the retirement boundary even when replay finds no more copying.
     * The allocator's own probe collects quarantine after foreign pins drain.
     */
    rc = ps_checkpoint_cleanup(ps_root_space(root), PS_CLEANUP_FLUSH, e);
  }
  if (rc == LC_OK && (!w.result.skipped || settle_terminal))
    rc = finish_compaction(&w, e);
  if (w.ns)
    pouch->storage.ops->namespace_close(pouch->storage.context, w.ns);
  if (rc == LC_OK && !w.result.skipped && !maintenance)
    rc = ps_root_reclaim_orphans(root, &orphaned, &skipped, e);
  if (rc == LC_OK && !w.result.skipped &&
      (!maintenance || !w.before.active_segment))
    rc = ps_checkpoint(ps_root_space(root), e);
  if (rc == LC_OK && maintenance) {
    maintenance->skipped = w.result.skipped;
    maintenance->compacted = !w.result.skipped;
    maintenance->compacted_segment_id = w.result.snapshot;
    maintenance->cleanup_deleted_count +=
        (unsigned long)w.result.reclaimed_sources;
    maintenance->cleanup_pending_count +=
        (unsigned long)w.result.pending_sources;
    if (w.reason) {
      lc_free_with_allocator(&pouch->allocator, maintenance->diagnostic);
      maintenance->diagnostic =
          lc_strdup_with_allocator(&pouch->allocator, w.reason);
      if (!maintenance->diagnostic)
        rc = fail(e, LC_ERR_NOMEM, "cannot retain maintenance diagnostic");
    }
  }
  if (rc == LC_OK && out)
    *out = w.result;
  return rc;
}
int ps_pouch_state_compact(lc_pouch *pouch, const char *name,
                           ps_pouch_compaction_result *out, lc_error *e) {
  return compact_run(pouch, name, NULL, NULL, out, e);
}
int ps_pouch_state_maintain(lc_pouch *pouch,
                            const lc_pouch_maintenance_options *options,
                            lc_pouch_maintenance_result *out, lc_error *e) {
  int rc = compact_run(pouch, options->ns, options, out, NULL, e);
  if (rc == LC_ERR_PENDING ||
      (rc == LC_ERR_INVALID && e && e->server_code &&
       !strcmp(e->server_code, "pouch_namespace_busy"))) {
    lc_error_cleanup(e);
    lc_error_init(e);
    out->skipped = 1;
    ++out->cleanup_pending_count;
    return LC_OK;
  }
  if (rc == LC_ERR_INVALID && e && e->server_code &&
      !strcmp(e->server_code, "pouch_namespace_not_found")) {
    lc_error_cleanup(e);
    lc_error_init(e);
    out->skipped = 1;
    return LC_OK;
  }
  return rc;
}
