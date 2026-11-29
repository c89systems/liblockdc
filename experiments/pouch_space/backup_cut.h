#ifndef POUCH_SPACE_BACKUP_CUT_H
#define POUCH_SPACE_BACKUP_CUT_H

#include "space.h"

/* Process-independent name of a selected root publication boundary.
 * A caller can capture immutable per-owner views between two equal cuts. */
typedef struct ps_backup_cut {
  unsigned char identity[16];
  uint64_t generation, journal, durable, local;
} ps_backup_cut;

int ps_backup_cut_capture(ps_space *, ps_backup_cut *, lc_error *);
int ps_backup_cut_equal(const ps_backup_cut *, const ps_backup_cut *);

/* Recheck the captured selection under its original allocator authority.
 * The callback may install a verified candidate root. It must only perform
 * pathname operations and must never reenter storage. A changed prefix
 * returns PENDING before running the callback. */
typedef int (*ps_backup_cut_fn)(int root_fd, void *, lc_error *);
int ps_backup_cut_apply(ps_space *, const ps_backup_cut *, ps_backup_cut_fn,
                        void *, lc_error *);

#endif
