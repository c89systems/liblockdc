#ifndef POUCH_SPACE_BACKUP_STAGE_H
#define POUCH_SPACE_BACKUP_STAGE_H

#include "backup_cut.h"

typedef struct ps_backup_stage ps_backup_stage;

/* A pathname-specific private sibling. A later attempt can reclaim a
 * candidate abandoned by a process that no longer holds its directory lock. */
int ps_backup_stage_open(const char *path, const lc_allocator *,
                         ps_backup_stage **, lc_error *);
const char *ps_backup_stage_candidate(const ps_backup_stage *);
const char *ps_backup_stage_workspace(const ps_backup_stage *);
/* An archive publishes create-only. A restore replaces one known root under
 * its captured cut. Both paths sync their common parent after publication. */
int ps_backup_stage_publish(ps_backup_stage *, lc_error *);
int ps_backup_stage_replace(ps_backup_stage *, ps_space *,
                            const ps_backup_cut *, int force, lc_error *);
int ps_backup_stage_close(ps_backup_stage *, lc_error *);

#endif
