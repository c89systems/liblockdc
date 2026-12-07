#ifndef POUCH_SPACE_BACKUP_VIEW_H
#define POUCH_SPACE_BACKUP_VIEW_H

#include "backup_collection.h"
#include "backup_cut.h"
#include "namespace.h"

typedef struct ps_backup_view ps_backup_view;
typedef struct ps_backup_namespace ps_backup_namespace;

/* Capture native read views between equal completed publication boundaries.
 * The views retain their selected bytes; serialization can run after writers
 * advance. Capture may return PENDING if writers continuously change the cut.
 */
int ps_backup_view_open(lc_pouch *, ps_backup_view **, lc_error *);
/* Merge can defer a history gap until it can verify the consumer rescan. */
int ps_backup_view_merge(lc_pouch *, ps_backup_view **, lc_error *);
/* Capture after recovering uncheckpointed collection tails on a root opened
 * solely for offline migration. The caller holds exclusive lifetime access.
 * A codec change requires every captured namespace to be free of history pins.
 */
int ps_backup_view_upgrade(lc_pouch *, int change_codec, ps_backup_view **,
                           lc_error *);
/* Report incomplete history after the upgraded root has been published. */
void ps_backup_view_close(ps_backup_view *);
const ps_backup_cut *ps_backup_view_cut(const ps_backup_view *);
typedef int (*ps_backup_namespace_fn)(void *, const ps_backup_namespace *,
                                      lc_error *);
int ps_backup_view_visit(const ps_backup_view *, ps_backup_namespace_fn, void *,
                         lc_error *);

const char *ps_backup_namespace_name(const ps_backup_namespace *);
ps_namespace *ps_backup_namespace_owner(const ps_backup_namespace *);
const ps_backup_collection *
ps_backup_namespace_collections(const ps_backup_namespace *);
typedef int (*ps_backup_marker_fn)(void *, const void *, size_t, const void *,
                                   size_t, lc_error *);
int ps_backup_namespace_markers(const ps_backup_namespace *,
                                ps_backup_marker_fn, void *, lc_error *);
const lc_pouch_retention_work *
ps_backup_namespace_retention(const ps_backup_namespace *);
int ps_backup_namespace_terminal(const ps_backup_namespace *);
/* Current projection and independently retained canonical history. */
int ps_backup_namespace_records(lc_pouch *, const ps_backup_namespace *,
                                ps_namespace_record_fn, void *, lc_error *);
int ps_backup_namespace_history(const ps_backup_namespace *,
                                ps_namespace_record_fn, void *, lc_error *);
/* Seed pending history and the remaining current state. A caller that accepts
 * a gap must require a rescan in the affected namespace. */
int ps_backup_namespace_seed_records(lc_pouch *, const ps_backup_namespace *,
                                     ps_namespace_record_fn, void *,
                                     int *needs_rescan, lc_error *);

#endif
