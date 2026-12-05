#ifndef POUCH_SPACE_BACKUP_ROOT_H
#define POUCH_SPACE_BACKUP_ROOT_H

#include "backup_archive.h"
#include "backup_view.h"

/* The caller keeps the read view pinned over serialization, and the output
 * fd private until it has passed the staging file's durability barrier. */
int ps_backup_root_write(int fd, lc_pouch *, const ps_backup_view *,
                         lc_pouch_crypto *archive_key, const char *workspace,
                         lc_error *);
/* Import into an exclusively held new candidate. A merge seeds the destination
 * view first and verifies that any incomplete history requires a rescan.
 * The caller discards the candidate on failure. */
int ps_backup_root_import(int fd, lc_pouch *candidate,
                          lc_pouch_crypto *archive_key, const char *workspace,
                          lc_pouch *destination, const ps_backup_view *merge,
                          lc_error *);
/* Seed the private candidate from the pinned destination before an overlay.
 * A caller presents the view's cut again before installing the result. */
int ps_backup_root_seed(lc_pouch *source, const ps_backup_view *,
                        lc_pouch *candidate, const char *workspace,
                        int preserve_leases, lc_error *);

#endif
