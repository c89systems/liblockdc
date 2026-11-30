#ifndef POUCH_SPACE_BACKUP_H
#define POUCH_SPACE_BACKUP_H

#include "lc_pouch.h"

int ps_pouch_backup(lc_pouch *, const char *archive_path,
                    const lc_pouch_backup_options *, lc_error *);
/* Returns affected XA transaction IDs on a policy refusal or forced cutover.
 * The caller owns the list through lc_string_list_cleanup. */
int ps_pouch_restore(lc_pouch *, const char *archive_path,
                     const lc_pouch_restore_options *, lc_string_list *,
                     lc_error *);

#ifdef LOCKDC_TEST_BUILD
extern void (*ps_backup_test_before_cutover)(lc_pouch *);
#endif

#endif
