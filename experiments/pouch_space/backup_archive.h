#ifndef POUCH_SPACE_BACKUP_ARCHIVE_H
#define POUCH_SPACE_BACKUP_ARCHIVE_H

#include "lc_pouch_crypto.h"

typedef struct ps_backup_archive ps_backup_archive;

/* The archive envelope versions the logical stream independently of the root
 * layout. The fd is borrowed and must belong to a private, empty output file.
 * The owner syncs and publishes the file only after a successful write. */
int ps_backup_archive_write(int fd, lc_pouch_crypto *,
                            lc_pouch_crypto_producer_fn, void *, lc_error *);
/* Open the exact bytes of a regular file and borrow its fd until close.
 * Read requires the requested number of decoded bytes. Finish verifies the
 * stream terminal and exact end before the consumer may publish its output. */
int ps_backup_archive_open(int fd, lc_pouch_crypto *, ps_backup_archive **,
                           lc_error *);
int ps_backup_archive_read(ps_backup_archive *, void *, size_t, lc_error *);
int ps_backup_archive_finish(ps_backup_archive *, lc_error *);
void ps_backup_archive_close(ps_backup_archive *);

#endif
