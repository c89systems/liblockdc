#ifndef POUCH_SPACE_STREAM_H
#define POUCH_SPACE_STREAM_H

#include "owned.h"

typedef struct ps_stream ps_stream;
typedef struct ps_stream_writer ps_stream_writer;
typedef struct ps_stream_reader ps_stream_reader;
typedef struct ps_stream_window ps_stream_window;
typedef struct ps_stream_info {
  ps_ref ref;
  uint64_t tail, capacity, runs, readers;
  uint64_t preferred_grant_bytes;
  uint64_t
      stored_bytes; /* selected physical bytes/cells, not logical capacity */
  uint64_t payload_bytes;
  int sealed, retired;
} ps_stream_info;
typedef struct ps_stream_piece_info {
  uint64_t base, bytes, completed_bytes, stored_bytes;
  int mapped;
} ps_stream_piece_info;
/* Present pieces only, in logical order. cursor may address a historical hole.
 * Remapping excludes local remappers and structural transitions. Preparation
 * pins a completed mapping while appenders retain access to later pieces.
 * The selector acquires canonical liveness and stream edit authority after
 * copying and validates its capture before publication.
 * Ranges are relative to the piece. */
int ps_stream_piece_next(ps_stream *, uint64_t cursor, ps_stream_piece_info *,
                         int *found, lc_error *);
int ps_stream_piece_matches(ps_stream *, uint64_t base, const ps_owned_range *,
                            size_t, int *, lc_error *);
int ps_stream_piece_repack(ps_stream *, uint64_t base, ps_budget *,
                           const ps_owned_range *, size_t, ps_piece_select_fn,
                           void *, lc_error *);

/* The canonical owner validates its existing record format, starting at the
 * trusted checkpoint tail, and returns the last complete record boundary.
 * This callback runs outside the root/allocator mutex. Only it may inspect
 * candidate bytes beyond the published tail through recovery_read().
 * Readers may use that validated prefix without repairing the unused suffix.
 * The stream layer clears and synchronizes the rejected suffix before its
 * first write admission. Newly recovered bytes still participate in root
 * readiness and checkpoint dependencies. The layer never interprets
 * application records.
 */
typedef int (*ps_stream_recover_fn)(ps_stream *, uint64_t checkpoint_tail,
                                    uint64_t capacity, uint64_t *accepted_tail,
                                    void *, lc_error *);
/* The optional budget funds head creation only, never subsequent grants.
 * Shared streams retain the recovery function and its context until close
 * because a later edit can inherit a peer's unfinished suffix. */
int ps_stream_open(ps_space *, ps_budget *, ps_key, int create, const ps_ref *,
                   ps_stream_recover_fn, void *, ps_stream **, lc_error *);
/* One cached owner per typed logical stream. Close requires no reader or
 * appender. Stop concurrent API calls before close; readers pin this owner. */
int ps_stream_close(ps_stream *, lc_error *);
/* Shared namespace owners may release cached run claims while retaining the
 * validated append state. Existing windows retain only their own mappings.
 * Maintenance reacquires the full map under namespace selection authority. */
void ps_stream_park(ps_stream *);
int ps_stream_pin_mappings(ps_stream *, lc_error *);
/* Drop a cache's owner after it excludes writes and new captures. Previously
 * acquired windows retain the retired local view until their last close. */
void ps_stream_drop_view(ps_stream *);
int ps_stream_status(ps_stream *, ps_stream_info *, lc_error *);
/* No active appender; readers may remain open. These structural operations
 * always wait for durability, including NoSync stores. Sealing is idempotent
 * and forbids further appends. Retirement is idempotent and forbids new read
 * admission; existing readers remain valid until closed. Neither closes the
 * owner. Physical reuse still waits for checkpoint retirement and reader pins.
 * A sealed reopen trusts its final tail and does not call canonical recovery.
 */
int ps_stream_seal(ps_stream *, lc_error *);
/* Inspect complete mappings on a newly opened stream before parking it. */
int ps_stream_has_sparse_runs(ps_stream *);
int ps_stream_retire(ps_stream *, lc_error *);
enum { PS_STREAM_RETIRE_LIMIT = 4 };
/* Same-container retirements share a durability wait. If a member cannot
 * proceed, completed still reports the preceding confirmed prefix. */
int ps_stream_retire_batch(ps_stream *const *, size_t count, size_t *completed,
                           lc_error *);
int ps_stream_recovery_read(ps_stream *, uint64_t offset, void *, size_t,
                            lc_error *);
/* Compute the CRC from the same bounded read-ahead used by recovery reads.
 * The borrowed context is the recovering ps_stream. */
int ps_stream_recovery_crc(void *, uint64_t offset, uint64_t length,
                           unsigned long *, lc_error *);
/* During canonical recovery only: require intact completion footers for every
 * full piece protected by the canonical checkpoint. Inspects only metadata,
 * without reading bodies. Uncovered accepted pieces are finalized separately.
 * checkpoint identifies the namespace control that selected this boundary.
 */
int ps_stream_recovery_cover(ps_stream *, uint64_t covered, uint64_t checkpoint,
                             lc_error *);
/* At most one appender per logical stream; contention is an explicit error.
 * Other streams and readers remain independent. The producer never owns root
 * or allocator locks. Buffers are bounded at PS_CHUNK. A recovered owner
 * repairs its unused suffix before returning its first writer; failure returns
 * no writer and retains the existing uncertain-I/O poison semantics. Shared
 * append admission returns PENDING while a peer owns the stream edit guard. */
int ps_stream_begin(ps_stream *, ps_stream_writer **, lc_error *);
ps_space *ps_stream_identity(ps_stream *, ps_key *, uint64_t *incarnation);
ps_space *ps_stream_reader_identity(ps_stream_reader *, ps_key *, uint64_t *);
ps_space *ps_stream_window_identity(ps_stream_window *, ps_key *, uint64_t *);
uint64_t ps_stream_writer_start(const ps_stream_writer *);
/* Reserve at least bytes from this append's start without advancing its tail
 * or writing canonical bytes. Existing grants stay private to this stream.
 * Allocation failure may leave reusable zero grants and fails this writer.
 * Caller knows a bounded canonical span, not necessarily the producer's size.
 */
/* A budget funds this reservation call only and is not retained by the cached
 * stream. Further automatic growth uses ordinary admission. Geometric grants
 * can exceed bytes; use reserve_exact with the conservative span planner. */
int ps_stream_reserve(ps_stream_writer *, ps_budget *, uint64_t bytes,
                      lc_error *);
/* Known final span: retain geometric growth for full grants, but clip the last
 * grant to the remaining page-rounded need. Intended for sealed builds. */
int ps_stream_reserve_exact(ps_stream_writer *, ps_budget *, uint64_t bytes,
                            lc_error *);
int ps_stream_write(ps_stream_writer *, const void *, size_t, lc_error *);
/* Relative to this private append, never to previously committed bytes.
 * Supports the canonical PENDING-header/metadata fixup before publication. */
int ps_stream_write_at(ps_stream_writer *, uint64_t, const void *, size_t,
                       lc_error *);
/* Exact reads of this writer's completed private bytes, relative to its start.
 * Includes the pending bounded tail and canonical fixups, without publishing
 * or flushing. One caller owns the writer throughout reads and writes. */
int ps_stream_writer_read(ps_stream_writer *, uint64_t, void *, size_t,
                          lc_error *);
/* Checksum final private bytes, including canonical fixups. Reads only this
 * append's written range, using bounded scratch and its existing tail buffer.
 */
int ps_stream_writer_crc(ps_stream_writer *, uint64_t offset, uint64_t length,
                         unsigned long *, lc_error *);
/* The canonical owner has completed its records before commit. Durable
 * success waits for the root sync covering these bytes. Shared streams
 * publish a journaled tail under the edit guard. An optional
 * publisher selects a containing logical head before exposing this tail;
 * durable roots check its success against the shared ready prefix. An explicit
 * DEFER_SYNC acknowledges completed bytes before the caller's group barrier;
 * it never relaxes a publisher's dependency coverage requirement. */
int ps_stream_commit(ps_stream_writer *, enum ps_commit_mode,
                     ps_commit_publish_fn, void *, lc_error *);
/* An abandoned written suffix is cleared and synced before the next appender.
 * A failed cleanup poisons storage; close/reopen reconciles uncertain I/O. */
void ps_stream_writer_close(ps_stream_writer *);
/* Readers snapshot an immutable committed range across subsequent appends.
 * Canonical record/payload checksums remain the record owner's responsibility.
 */
int ps_stream_read_open(ps_stream *, uint64_t offset, uint64_t bytes,
                        ps_stream_reader **, lc_error *);
/* Lightweight captured range: same lifetime/retirement pin as a buffered
 * reader, with no sequential cursor or body buffer. Metadata views may retain
 * many windows while sharing bounded scratch across the actual replay. */
int ps_stream_window_open(ps_stream *, uint64_t offset, uint64_t bytes,
                          ps_stream_window **, lc_error *);
/* Capture the contiguous raw suffix of a committed span after repacking.
 * Its start may fall inside an old record. With no raw suffix, returns a
 * NULL window and sets start to the span's end. */
int ps_stream_history_window_open(ps_stream *, uint64_t bytes, uint64_t *start,
                                  ps_stream_window **, lc_error *);
/* Pin the selected window under the space mutex. Certify any provisional
 * pin and verify the window before the first read. */
int ps_stream_window_pin_locked(ps_space *, ps_key, const ps_ref *,
                                uint64_t start, uint64_t end, int provisional,
                                ps_stream_window **, lc_error *);
int ps_stream_window_verify(ps_stream_window *, lc_error *);
void ps_stream_window_discard_locked(ps_stream_window *);
int ps_stream_window_read(ps_stream_window *, uint64_t offset, void *, size_t,
                          lc_error *);
void ps_stream_window_close(ps_stream_window *);
int ps_stream_read(ps_stream_reader *, void *, size_t, size_t *, lc_error *);
/* Exact offset reads inside this reader's captured logical window. Does not
 * change its sequential cursor or buffer; no fresh admission or allocation. */
int ps_stream_read_at(ps_stream_reader *, uint64_t offset, void *, size_t,
                      lc_error *);
void ps_stream_reader_close(ps_stream_reader *);

#endif
