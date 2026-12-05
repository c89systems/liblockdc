#ifndef POUCH_SPACE_BACKUP_STATE_H
#define POUCH_SPACE_BACKUP_STATE_H

#include "backup_archive.h"
#include "namespace.h"

/* One canonical state record, including a bounded metadata prefix and a
 * plaintext body protected by the enclosing archive codec. The body crosses
 * the storage/backup boundary in chunks. The owner supplies the section end. */
int ps_backup_state_write(lc_pouch *, const char *ns,
                          const lc_pouch_state_entry *, lc_pouch_record_io,
                          lc_sink *, lc_error *);
int ps_backup_state_read(ps_backup_archive *, const lc_allocator *,
                         lc_pouch_state_entry *, lc_error *);
/* Consume this record's body and publish to a private destination namespace.
 * A caller dropping a record consumes its body with skip instead. */
int ps_backup_state_import(ps_backup_archive *, lc_pouch *, ps_namespace *,
                           const char *ns, const lc_pouch_state_entry *,
                           lc_error *);
int ps_backup_state_copy(lc_pouch_crypto *source, lc_pouch_record_io input,
                         lc_pouch *target, ps_namespace *, const char *ns,
                         const lc_pouch_state_entry *, int preserve_lease,
                         lc_error *);
int ps_backup_state_skip(ps_backup_archive *, const lc_pouch_state_entry *,
                         lc_error *);

#endif
