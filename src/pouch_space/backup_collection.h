#ifndef POUCH_SPACE_BACKUP_COLLECTION_H
#define POUCH_SPACE_BACKUP_COLLECTION_H

#include "collection_segment.h"
#include "collections.h"
#include "lc_collection_catalog_record.h"

typedef struct ps_backup_collection_part {
  ps_collection_segment *view;
  uint64_t id, bytes;
} ps_backup_collection_part;

typedef struct ps_backup_collection {
  struct ps_backup_collection *next;
  lc_collection_disk_head head;
  char name[LC_COLLECTION_NAME_BYTES], id[LC_XID_STRING_SIZE];
  ps_backup_collection_part *parts;
  size_t count;
  uint64_t owner, bytes;
} ps_backup_collection;

int ps_backup_collections_capture(ps_namespace *, int recover,
                                  ps_backup_collection **, lc_error *);
void ps_backup_collections_close(ps_backup_collection *);
int ps_backup_collection_parts(void *, ps_collection_import_part_fn, void *,
                               lc_error *);

/* A scratch root starts with the source codec. Rebuild preserves collection
 * identity and all retained positions/receipts under the target key. Copy out
 * the resulting byte capabilities before deleting the scratch root. */
int ps_backup_collection_workspace(const char *, const lc_allocator *,
                                   lc_pouch_crypto *source,
                                   const lc_pouch_crypto *target, ps_io *,
                                   lc_pouch **, ps_namespace **, lc_error *);
int ps_backup_collection_workspace_close(const char *, lc_pouch *,
                                         ps_namespace *, ps_io *, int,
                                         lc_error *);
int ps_backup_collection_rebuild(lc_pouch *, ps_namespace *, const char *,
                                 lc_pouch_crypto *,
                                 const ps_backup_collection *sealed_source,
                                 ps_space *target_metadata,
                                 ps_backup_collection **, lc_error *);

#endif
