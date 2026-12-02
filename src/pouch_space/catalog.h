#ifndef POUCH_SPACE_CATALOG_H
#define POUCH_SPACE_CATALOG_H
#include "space.h"
#define PS_CATALOG 5U
#define PS_CATALOG_RECORD_HEADER 104U
#define PS_CATALOG_NAME_MAX (PS_JOURNAL - PS_CATALOG_RECORD_HEADER)
#define PS_CATALOG_MARKER_MAX 8192U
enum ps_catalog_kind {
  PS_CATALOG_NAMESPACE,
  PS_CATALOG_COLLECTION,
  PS_CATALOG_SEGMENT,
  PS_CATALOG_SNAPSHOT,
  PS_CATALOG_PROJECTION,
  PS_CATALOG_CONTROL,
  PS_CATALOG_BODY,
  PS_CATALOG_CONVERSION,
  PS_CATALOG_MARKER
};
typedef struct ps_catalog_view ps_catalog_view;
typedef struct ps_catalog_info {
  uint64_t id;
  ps_ref revision, target;
  ps_key stream;
} ps_catalog_info;
/* IDs share the durably reserved incarnation allocator; unused IDs are lost
 * on reopen, never reused. This does not write a per-ID journal record. */
int ps_catalog_allocate_id(ps_space *, uint64_t *, lc_error *);
/* A namespace is its own immutable metadata owner, not an empty payload
 * stream. Create-only at global namespace scope. id/revision identify the
 * owner; stream and target are zero. Publication always waits for durability.
 * Exact byte names retain the catalog's general bounds; public name policy
 * belongs to the root owner. Removal/recreation allocates a fresh identity. */
int ps_catalog_create_namespace(ps_space *, const void *, size_t,
                                ps_catalog_info *, lc_error *);
/* A lazy exclusive NoSync owner can use its journaled namespace identity
 * before it is durable. Its incarnation reservation still precedes use. */
int ps_catalog_stage_namespace(ps_space *, const void *, size_t,
                               ps_catalog_info *, lc_error *);
/* Names are exact byte strings, including empty names, not filesystem paths.
 * NULL expected means create-only; otherwise replace exactly that revision.
 * Structural publication always waits for durability, even in NoSync stores.
 * A same-name change in flight returns an error; other names stay independent.
 * The target must be a currently live stream incarnation in this container.
 * This method cannot replace a namespace's self-owned identity record. */
int ps_catalog_put(ps_space *, ps_budget *, uint64_t owner, unsigned int kind,
                   const void *name, size_t length, const ps_ref *expected,
                   ps_key stream, const ps_ref *target, ps_catalog_info *,
                   lc_error *);
/* A foreground append may prepare its successor before the canonical route
 * is selected. Exclusive NoSync keeps the binding in the same journal prefix
 * as that selection. Catalog readers still select the durable prefix. */
int ps_catalog_stage_segment(ps_space *, ps_budget *, uint64_t owner,
                             const void *, size_t, ps_key, const ps_ref *,
                             ps_catalog_info *, lc_error *);
/* Bounded work markers live in an immutable catalog record. The name and
 * value together must fit one journal frame. Replacement is revision-checked.
 * Marker views preserve the selected durable bytes through removal. */
int ps_catalog_put_marker(ps_space *, ps_budget *, uint64_t owner,
                          const void *name, size_t, const ps_ref *expected,
                          const void *value, size_t, ps_catalog_info *,
                          lc_error *);
int ps_catalog_remove(ps_space *, uint64_t owner, unsigned int kind,
                      const void *name, size_t length, const ps_ref *expected,
                      lc_error *);
typedef struct ps_catalog_removal {
  const void *name;
  size_t length;
  const ps_ref *expected;
  unsigned int kind;
} ps_catalog_removal;
/* Independent removals share one durability wait. completed reports the
 * prefix confirmed by that wait, even when a later removal fails. */
int ps_catalog_remove_many(ps_space *, uint64_t owner,
                           const ps_catalog_removal *, size_t count,
                           size_t *completed, lc_error *);
/* Missing is success with *out==NULL. Views select the completed durable
 * prefix and pin the binding and any target; retirement cannot invalidate them.
 * Release a view after admitting the stream/read handles that will use it. */
int ps_catalog_get(ps_space *, uint64_t owner, unsigned int kind,
                   const void *name, size_t length, ps_catalog_view **,
                   lc_error *);
/* With namespace edit authority held, certify and recover an unselected
 * successor whose previous editor died after framing its binding. */
int ps_catalog_get_segment_for_edit(ps_space *, uint64_t owner, const void *,
                                    size_t, ps_catalog_view **, lc_error *);
int ps_catalog_view_info(const ps_catalog_view *, ps_catalog_info *,
                         lc_error *);
/* The next structural publication must finish durability of this marker. */
int ps_catalog_stage_marker(ps_space *, ps_budget *, uint64_t owner,
                            const void *, size_t, const ps_ref *, const void *,
                            size_t, ps_catalog_info *, lc_error *);
int ps_catalog_view_marker(const ps_catalog_view *, const unsigned char **,
                           size_t *, lc_error *);
void ps_catalog_view_close(ps_catalog_view *);
int ps_catalog_marker_prefix_present(ps_space *, uint64_t owner,
                                     unsigned char prefix, int *, lc_error *);
typedef int (*ps_catalog_visit_fn)(void *, const void *, size_t,
                                   const ps_catalog_info *, lc_error *);
/* Captures matching bindings at one durable prefix. Callbacks run outside the
 * allocator mutex; names and targets stay pinned throughout the visit. Memory
 * follows captured metadata, never reserved capacity or document bodies. */
int ps_catalog_visit(ps_space *, uint64_t owner, unsigned int kind,
                     ps_catalog_visit_fn, void *, lc_error *);
/* Live namespace discovery for the exclusive owner includes its staged
 * names. Shared readers still select one durable catalog prefix. */
int ps_catalog_visit_live_namespaces(ps_space *, ps_catalog_visit_fn, void *,
                                     lc_error *);
typedef int (*ps_catalog_orphan_fn)(void *, ps_key, const ps_ref *, lc_error *);
/* Candidates have no live catalog references, no catalog views, no open owner
 * and no pending catalog release. Callbacks revalidate before retirement:
 * concurrent publication can bind a candidate after capture. No implicit GC. */
int ps_catalog_visit_orphans(ps_space *, ps_catalog_orphan_fn, void *,
                             lc_error *);
/* Metadata-only conservative work test, including open owners and raw catalog
 * pins. Unlike the visitor it reports unbound targets that cannot retire yet,
 * so draining a handle cannot make deferred cleanup undiscoverable. */
int ps_catalog_orphans_pending(ps_space *, int *, lc_error *);
#endif
