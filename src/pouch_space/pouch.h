#ifndef POUCH_SPACE_POUCH_H
#define POUCH_SPACE_POUCH_H
#include "lc_pouch.h"
#include "space.h"

typedef struct ps_pouch_state_options {
  lc_pouch_open_options logical;
  uint64_t initial_capacity, maximum_capacity;
  const ps_io *io;
  const struct ps_coordination_io *coordination_io;
  const struct lc_pouch_crypto *crypto_source;
  int grow_on_write;
  int defer_workers;
  int seal_metadata;
  int disable_migration;
} ps_pouch_state_options;

/* Opens the private single-file storage owner for a Pouch runtime. The root
 * supplies the physical container, canonical records and coordination for
 * state, collections, messaging and XA. Logical options come from the normal
 * Pouch client configuration. Codec conversion requires exclusive ownership. */
int ps_pouch_state_open(const char *, int create, const lc_allocator *,
                        const ps_pouch_state_options *, lc_pouch **,
                        lc_error *);
/* Import a legacy root into a private new container. Both roots
 * must be exclusively owned and quiescent throughout the import. The caller
 * discards the target on failure and supplies the final durability barrier. */
int ps_pouch_import_legacy(lc_pouch *source, lc_pouch *target,
                           const char *workspace, lc_error *);
typedef struct ps_pouch_client_options {
  uint64_t initial_capacity, maximum_capacity;
  const ps_io *io;
  const struct ps_coordination_io *coordination_io;
} ps_pouch_client_options;
/* Opens a client with explicit container capacity and I/O options for tests. */
int ps_pouch_client_open(const lc_client_config *, int create,
                         const ps_pouch_client_options *, lc_client **,
                         lc_error *);
typedef struct ps_pouch_compaction_result {
  /* Selected retained encoded body bytes and map-value bytes, respectively.
   * Rejected candidates are excluded; I/O probes measure attempted work. */
  uint64_t records, metadata_bytes, body_bytes, copied_bytes;
  uint64_t snapshot, boundary, reclaimed_sources, pending_sources;
  int skipped;
} ps_pouch_compaction_result;
/* Checkpoints changed key metadata, retires unreferenced sealed sources, and
 * reclaims at most sixteen completed pieces per live/active source. A cached
 * cursor advances later passes. Encoded copying runs outside namespace
 * authority; selection reacquires it and revalidates body ownership. Live
 * stages retain their ranges and captured readers retain old mappings. Logical
 * body references and query indexes remain stable. Collection maintenance uses
 * its separate owner below. One candidate is funded before copying; computed
 * standing capacity and reconstruction of all root obligations remain pending.
 */
int ps_pouch_state_compact(lc_pouch *, const char *ns,
                           ps_pouch_compaction_result *, lc_error *);
/* Explicit collection retention, compaction, query repair and storage cleanup.
 * Snapshot copies use bounded buffers and leave foreground appends independent.
 * Existing grace periods and captured reader generations govern retirement.
 * This pass may require free capacity; it neither grows the container nor
 * promises maintenance admission at full capacity. */
int ps_pouch_collection_maintain(lc_collection *, int force, int cleanup_only,
                                 lc_pouch_maintenance_result *, lc_error *);
#endif
