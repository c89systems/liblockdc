#include "namespace_metadata.h"
#include "coordination.h"
#include "lc_api_internal.h"
#include "namespace_internal.h"
#include "outbox_markers.h"

struct ps_namespace_metadata {
  ps_namespace *ns;
  struct ps_namespace_data *data;
  ps_checkpoint_delta *delta;
};
int ps_namespace_metadata_begin(ps_namespace *ns, int maintenance,
                                const lc_pouch_storage_batch *batch,
                                uint64_t bytes, ps_namespace_metadata **out,
                                lc_error *e) {
  ps_namespace_metadata *metadata;
  struct ps_namespace_data *d;
  int history, rc;
  if (!out)
    return lc_error_set(e, LC_ERR_INVALID, 0, "native metadata requires output",
                        NULL, NULL, "pouch");
  *out = NULL;
  rc = ps_ns_enter_checkpoint(ns, &d, e);
  if (rc != LC_OK)
    return rc;
  /* Checkpoint slots can supersede an earlier pending version of a key. */
  rc = ps_history_markers_present(ns, &history, e);
  if (rc != LC_OK || history) {
    ps_ns_leave(d);
    return rc;
  }
  metadata = lc_calloc_with_allocator(NULL, 1, sizeof(*metadata));
  if (!metadata) {
    ps_ns_leave(d);
    return lc_error_set(e, LC_ERR_NOMEM, 0,
                        "cannot allocate native metadata owner", NULL, NULL,
                        "pouch");
  }
  rc = ps_ns_finish_seal(d, e);
  if (rc == LC_OK && !maintenance &&
      !ps_coordination_shared(ps_space_coordination(ns->root->space)))
    rc = ps_key_metadata_try_pending_stage(d->checkpoint, batch, bytes,
                                           &metadata->delta, e);
  if (rc == LC_OK && !metadata->delta) {
    pthread_mutex_lock(&d->mutex);
    rc = ps_key_checkpoint_flush_deferred(d->checkpoint, e);
    pthread_mutex_unlock(&d->mutex);
  }
  if (rc == LC_OK && !metadata->delta)
    rc = ps_key_metadata_begin(d->checkpoint, maintenance, batch, bytes,
                               &metadata->delta, e);
  if (rc == LC_OK) {
    metadata->ns = ns;
    metadata->data = d;
    ps_namespace_retain(ns);
    *out = metadata;
  } else {
    ps_ns_leave(d);
    lc_free_with_allocator(NULL, metadata);
  }
  return rc;
}
int ps_namespace_metadata_commit(ps_namespace_metadata *metadata,
                                 const lc_pouch_storage_batch *batch,
                                 enum ps_commit_mode mode, lc_error *e) {
  if (!metadata)
    return lc_error_set(e, LC_ERR_INVALID, 0, "native metadata is not open",
                        NULL, NULL, "pouch");
  return ps_key_metadata_commit(metadata->delta, batch, mode, e);
}
uint64_t ps_namespace_metadata_epoch(ps_namespace_metadata *metadata) {
  ps_checkpoint_info info;
  ps_key_checkpoint_info(metadata->data->checkpoint, &info);
  return info.epoch;
}
void ps_namespace_metadata_visit_retired(
    ps_namespace_metadata *metadata, lc_pouch_storage_metadata_retired_fn visit,
    void *context) {
  ps_key_metadata_visit_retired(metadata->delta, visit, context);
}
void ps_namespace_metadata_close(ps_namespace_metadata *metadata) {
  if (!metadata)
    return;
  ps_checkpoint_delta_close(metadata->delta);
  ps_ns_leave(metadata->data);
  ps_namespace_release(metadata->ns);
  lc_free_with_allocator(NULL, metadata);
}
