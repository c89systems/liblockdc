# Pouch Space container internals

## Scope

Pouch stores a root in one persistent file on Linux x86_64, AArch64, and ARM
hard-float with GNU libc and musl, and on Apple Silicon with macOS 15.0 or
later. New roots start at 10 MiB and grow in whole 1 MiB increments as needed.
The default library includes the multifile import and recovery code.

See [opening Pouch](pouch-open-settings-api.md) for receiver selection and the
[storage guide](pouch-storage.md) for the operational contract.

## Root admission and cutover

Each destination has a persistent, empty `.pouch-lock-*` sibling, keyed by
its filename within the parent directory. Creation, migration, backup output,
and restore take an exclusive byte-range lock on that regular file before
inspecting or reclaiming private staging files. They hold it through
publication and cleanup. The lock inode survives the pathname switch, so
waiters and new openers contend on the same file. A competing shared opener
validates the published root before joining it.

Linux NFSv4 forwards the regular-file lock to the server. This coordinates
independent clients accessing the same destination through different mounts.
On the store inode, lifetime admission uses a separate byte range from
publication and application guards. See
[NFSv4 mount and test instructions](pouch-storage.md#nfsv4-coordination).

During migration, the source directory and the verified container receive a
matching receipt. An atomic exchange publishes the container at the original
pathname. The receipt identifies the retired directory during reclamation and
allows cleanup to resume after a process exits. Before publication, the legacy
directory remains authoritative and a later open can rebuild the candidate.
See [the upgrade procedure](pouch-storage.md#upgrade-a-multifile-root).

The metadata upgrade takes the same destination lock and opens the source with
exclusive lifetime ownership. It authenticates the key, recovers the selected
canonical tails, and writes a private replacement. After verifying the new
file, it checks the source publication cut and switches the pathname under
the application guard barrier. The next open can reclaim staging left before
or after the switch. See [encrypted container upgrade](pouch-storage.md#upgrade-a-v0320-encrypted-container).

Backup pins immutable state and collection views at a common publication cut
for the archive writer. Restore builds and syncs a private candidate, then
compares the live destination against the captured cut under the publication
lock before replacing the path. A client opens the new generation on its next
root operation. Outstanding mutations, leases, and delivery claims stay
bound to their original generation. See [backup and restore](pouch-backup.md)
for the operator-facing recovery contract.

## Observable behavior

- Preserve lease ownership, expiry, fencing, and preconditions. Preserve
  transaction-local visibility, staged decisions, atomic commit, and retry
  receipts, including after recovery.
- Preserve queue ordering and acknowledgements, outbox and inbox idempotency,
  and XA decision and recovery semantics. Independent namespaces and
  transaction owners can prepare work concurrently.
- Preserve public key identity, collection positions, generations, and cursors.
  A captured read retains its selected bytes through replacement, rotation,
  and reclamation.
- Preserve indexed-query visibility and the existing explicit index completion
  boundaries. Rebuildable query artifacts have separate authority from
  canonical state. A derived-index failure cannot revoke a canonical commit.
- Stream bodies end to end through bounded buffers, including codecs and
  relocation. Any explicitly admitted disposable scratch has bounded capacity,
  recoverable ownership, and measured I/O.

The [storage guide](pouch-storage.md) defines the operational contract.

## Physical ownership and recovery

Checksummed root selectors and a bounded rolling journal choose the accepted
physical prefix. A copy-on-write directory binds typed identities to extents.
Each revision batch has one checksum and one starting sequence. Its members
retain typed ownership, extent checksums, and explicit lengths. The required
root layout bits identify these encodings before journal replay.
On encrypted roots an authenticated layout bit also selects sealed metadata.
Root authentication precedes journal recovery, including when a live shared
client adopts a new checkpoint. The journal, packed descriptor
pages, external metadata values, and canonical record prefixes authenticate
separately under metadata keys derived from the store key and root identity.
Sealed catalog publications use compact journal frames to preserve the
catalog name and combined marker size limits.
Canonical streams in a sealed store require a sealed key and metadata prefix
wherever a record carries logical metadata. The tag binds the prefix to its
stream owner, stream ID, incarnation, and logical byte offset. Relocating a
record to a different stream or logical offset reseals its prefix. Collection
chunk metadata uses the same binding with a fixed-size envelope in the chunk
prefix.
Physical routing fields remain available to the allocator, and bodies retain
their existing streaming codec. Collection backup and restore protect the
private collection workspace with a memory-only key scope when either
endpoint is encrypted.
Namespace checkpoint controls carry five variable-width integers in the
journal or checkpoint metadata. In a sealed root the checkpoint stores these
controls in authenticated descriptor pages. Plaintext roots can keep small
controls inline in a directory leaf.
Small canonical key records are stored with their revision and checkpoint
descriptors. Larger records and transactions that need the journal space
retain separately allocated extents.
Acknowledged durable operations survive recovery. NoSync work without a
durability barrier can be lost. Recovery checks framing, ownership, and commit
boundaries before admitting complete canonical publication groups. Before
admitting a cold namespace for writes, recovery checks for complete records past
the selected stream tail and restores their outstanding capacity obligations.
After validating the recovered prefix, the first owner can reuse proof from
a previous durability barrier. A clean exclusive close can record that
proof for the exact journal and a bounded set of stream tails. Restoring a
covered tail reuses its durable sequence. Recovery syncs newly discovered
records outside the proof before exposing them. Shared reopen can reuse a
durable namespace checkpoint for a recovered tail within its coverage when
the piece footers are intact. Reconstructed footers keep the recovery sync
requirement, including on retry after an interrupted repair.
When a partial piece's footer fits after the completed bytes on the last
written page, the append can avoid rewriting the piece's first page. A later
append can replace that footer. Recovery accepts the last complete canonical
tail and rebuilds its footer if interrupted. Full pieces retain fixed footers.
Sealing stores the final footer in its fixed position so a sealed stream
normally reads only the piece headers. An interrupted seal can use the
tail-adjacent footer if the fixed copy was lost.
Owners that reopen using a proof acquire an incarnation range on first use.
On an exclusive root, the first namespace creation can share a barrier with
its new incarnation range. Recovery admits the catalog entry only when the
covering range is present. On NoSync roots with native zero-range support,
that barrier can also prepare a bounded interval for subsequent stream grants.
Fresh shared roots make their already durable free-page zeros available to
all owners in the first live cohort. Cold reopen clears that proof.
After a clean exclusive NoSync close, a checked journal can serve reads.
The first persistent mutation or explicit flush stabilizes that recovered view.
Collection retention can write tombstones in the checked unused suffix of an
existing grant and stabilize them with the recovered view at the final
maintenance barrier.
Replayed keys acquire a physical snapshot identity when a write or checkpoint
needs it. Exclusive collection recovery verifies unused suffix bytes and repairs
any that are nonzero. An unchanged suffix can reuse the existing tail proof.

Private preparation reserves payload and descriptor capacity before spending it.
Publication revalidates its logical authority. Producers run outside
allocator publication authority. Independent owners can share durability work.
Shared durability waiters use completion notifications. Quiet retries back
off to a 64 ms interval so a waiter detects an owner exit that released its
lock without sending a notification.
On exclusive durable roots, a canonical append taking over after a slow sync
can briefly wait for the previous writer's next append. One barrier covers
the completed prefix captured after that wait.
Protected maintenance capacity funds checkpoint and completion work when
foreground admission exhausts common space. A failed capacity admission
preserves the previous selection.

Creation persists the empty selector and initial incarnation grant together.
Recovery requires both before it can open the container. The parent directory
is synced before initialization releases ownership.

Cleanup syncs the replacement checkpoint pages and selector together. When
both selectors are valid, cold recovery uses the preceding selector and its
intact journal. A live owner can finish an interrupted retirement after the
shared readiness record confirms the first sync. A second sync makes the
predecessor's retirement durable before the owner clears its covered journal
and reuses its pages. Recovery discards older frames if their clear was lost.
During ordinary exclusive maintenance, an append-only prefix can stay in
the journal and canonical streams when there is no physical retirement,
metadata trimming, or allocation pressure. Maintenance still syncs that
prefix before returning. Ordinary exclusive NoSync maintenance may also
leave replaced collection index pages owned by the preceding checkpoint.
Cleanup-only and forced maintenance reclaim them after retiring that
checkpoint and releasing any readers. A cleanup with no payload retirement
can leave durable inline records and tombstones in the journal. Capacity
admission and journal rollover can checkpoint the prefix earlier.
Standalone namespace checkpoints persist their canonical history before
publishing replacement key snapshots. This also applies when an exclusive
NoSync namespace reaches its pending metadata or replay byte limit.

A selected namespace key checkpoint makes metadata-only work discoverable by
maintenance. The first namespace index publication can include a maintenance
hint in the same durability barrier as its generation, manifest, and
completed canonical prefix.
An exclusive namespace can answer an index freshness check from the
watermark recovered at open while its logical epoch and tail match. Queries
that need canonical keys still populate the state projection.
An exclusive NoSync owner can discover a new namespace as soon as its name
is journaled. The next canonical durability barrier covers the name and its
completed records. A newly reserved incarnation range becomes durable before
dependent records use it.
Exclusive NoSync foreground appends frame a successor binding and maintenance
hint before the route can select that segment. The route makes the hint
discoverable to live maintenance. The next canonical durability barrier
covers the binding, hint, and selected records in journal order.

Collection order and append-ID projections use process-local memory pages
allocated on write. Captured views retain their backing while in use.
Recovery rebuilds these projections from canonical records. Within a live
cohort, a certified collection tail stays admitted across physical
checkpoints. An interrupted edit or a cold open still requires recovery.
Collection query pages are immutable values keyed by collection owner and row
ordinal. Their publication follows the root's sync policy. Readers retain the
selected incarnation across replacement. An ordered digest of canonical
positions, publication generations, sizes, and payload ETags binds the postings
to the recovered rows. A missing or changed page uses canonical scans until
rebuilt. Maintenance removes older projection stream bindings for reclamation.

Reclamation waits for durable retirement and release of outstanding physical
ownership. OFD range locks retain reader extents and private writer
workspace across independent opens. Shared admission validates its view against
the selected root and accepted journal bounds before installing it.
Darwin and Linux NFS use a dedicated OFD byte for lifetime admission. Local
Linux uses `flock()`. Growth refreshes
capacity and holds allocator authority through preallocation and root selection.
A NoSync join of a fully certified live root inherits its durability watermark
when structural publications are already durable. Records that require a
durability barrier keep their preceding visible values until it completes.
Namespace routing selects the sole append head. Dense NoSync predecessors can
remain unsealed. Repacking a closed source records its final tail before removing
grants. Unlinking an old segment requires its durable route and checkpoint coverage.

On durable roots, transaction application batches each local participant's
effects under namespace authority. The decision is durable before application.
The participant's changes share a durability wait, and queue notifications
follow successful application.

Queue watchers on a shared root observe a sequence before reading queue
statistics, then wait for the sequence to change. Publishers advance it and
wake waiters through the mapped readiness page. Each wake prompts a fresh
queue scan. The timed rescan also observes changes when a publisher exits
before notifying or a visibility timeout expires.

## Terminal reclamation

When a namespace has a terminal work hint, the background worker estimates
dead payload bytes separately from sparse mapping overhead. Overlapping body
references can inflate the live-byte estimate. If that estimate would rule
out a source, the worker can count the union of live ranges incrementally.

Each turn shares a budget of 256 range operations across sources, reserving
128 for repacking. The sweep examines at most eight 32 KiB pieces, including
pieces that cannot shrink. A deferred attempt advances the starting point
for the next sweep so other sources get a turn. Unfinished work keeps the
namespace hint pending. See the [open settings](pouch-open-settings-api.md)
for the active and closed source thresholds.

## Verification and performance

Test observable behavior through the production Pouch and lockd paths. Linux
ARM functional checks use QEMU, including cold reopen in both directions with
x86_64. On ARM hard-float they also cover the futex retry timeout and OFD
lock ranges above the 32-bit offset limit. Readiness tests exercise simulated
16 KiB and 64 KiB mapping alignment. Performance comparisons use
native hardware. Cover process and I/O failure, concurrent owners, retained readers,
durable and NoSync recovery, fixed-capacity reclamation, explicit growth, and
transaction completion. Use the applicable Pouch Space CTest groups and the
[lifecycle comparison](https://github.com/c89systems/liblockdc/blob/trunk/bench/pouch_space/lifecycle_compare.c).
On Linux, the `pouch_space_smoke` target builds all executables selected by
the `pouch-space` CTest label. On Apple Silicon it builds the platform,
coordination, and physical storage executables. The platform probe checks
owner death before and after publication, retained reads, growth from
independently opened owners, lease fencing, and durable queue and collection
behavior. The coordination suite checks lock lifetimes, large offsets,
concurrent threads and processes, and injected I/O and lock failures.
The physical storage suite covers protected completion at fixed capacity,
concurrent namespace repack, canonical stream and piece repair after modeled
write loss, and recovery of streamed values after owner exit. It uses the
native storage callbacks.

Configure the Darwin smoke build with `LOCKDC_BUILD_TESTS=ON` to include
`pouch_space_lease_test`. It covers shared lease fencing and expiry, queue
commit and rollback, outbox owner death and replay, and lease and messaging
completion at the 10 MiB capacity in durable and NoSync modes.
The SDK index suite verifies shared visibility, concurrent publication,
recovery of derived indexes from canonical state, and retry at fixed capacity.
It runs with both plain and encrypted, compressed payloads.

With tests enabled, the Darwin `pouch_space_smoke_bundle` target builds
`tests/pouch_space/pouch-space-apfs-smoke.tar.gz` under the build
directory. Extract it on Apple Silicon running macOS 15 or later and run
`./run-apfs-smoke.sh DIRECTORY` with a writable directory on APFS. The runner
uses the same case list as native `ctest -L pouch-space` and records page size,
available volume blocks, and per-case logs beneath the supplied directory.
Record available volume space alongside any capacity failure so container
pressure can be distinguished from filesystem exhaustion.

Historical native APFS verification covered Apple Silicon with 16 KiB pages
and cold reopen with Linux in both directions.
[Recorded APFS run](https://github.com/c89systems/liblockdc/actions/runs/45243737998)

For cold cross-platform file exchange, `pouch_space_test FILE wire-create`
writes a checkpointed value and a later journal publication.
`pouch_space_test FILE wire-verify` cold-opens the copy and verifies
both values. For an SDK collection image, run `pouch_space_platform_test FILE`
with `--write-collection` on the source host and `--verify-collection` on the
destination. Use a new image in each direction.

The lifecycle comparison's `--parallel-joins` option measures a cohort
starting together after first-owner recovery. It reports elapsed time,
join-thread CPU, and the slowest individual join. Indexed verification reads
and queries through each joined client.

The regular compaction tests hold a collection reader pin while the real
worker retries. They check retry cadence, progress in another namespace,
and reclamation after release. One case holds a capacity claim in the
fixed-size container.

Under advisory pressure the worker samples ordinary headroom independently
of its maintenance cadence. Advisory passes occur at most once per second
and share the regular worker's schedule. While draining advisory pressure,
the allocator can checkpoint unpinned retirements that cover at least an
eighth of usable capacity, with a one-stream-chunk minimum. The worker can
still reclaim a stream chunk during its remaining drain turns after clearing
the pressure hint. Low verified headroom enables smaller batches and urgent
retries, with backoff when work stalls.

Shared single-file background maintenance retains one metadata projection per
open root and releases its receiver and physical pins after each pass. It
validates the collection, snapshot, active stream incarnation, and ready tail
before reuse. The recovery case keeps that projection resident across peer
exit before and after snapshot publication, then checks retention, append-ID
receipts, and reclamation in both sync modes.

For a native Linux comparison, build `pouch_space_compaction_test` in
Release and run it with an absolute scratch directory, a backend argument
(`multifile` or `single-file`), and `soak` or `soak-durable`. Use
`soak-mixed` or `soak-mixed-durable` for four collections across two
namespaces. Both backends use the same collection churn and one-second
maintenance interval. The probe reports compactor CPU during writes and
drain, append and delete pair latency, peak RSS, and occupied storage.

Compare matched builds and multifile on representative lease, coordination,
messaging, and indexed workloads. Record work time, CPU, mutation p95 and
late-window latency, index readiness, first-owner and live-join reopen,
post-open verification, and close. Preserve durable throughput and indexed
readiness advantages.

On native x86_64 with ext4, matched runs at 10 MiB showed lower elapsed work
and CPU across the tested indexed and messaging profiles. At 192 MiB of
indexed churn, median NoSync late-window p95 was 49 ms on both backends and
durable work took 18 s on single-file and 66 s on multifile. Indexed reopen
through verification was faster on single-file. Standalone opens and final
maintenance can cost more, and sustained indexed runs used about 6 MiB more
peak resident memory. Review these costs before deployment.

## Historical evidence

- [Original proposal and design rationale](https://github.com/c89systems/liblockdc/blob/trunk/docs/archive/pouch-space-proposal.md)
- [Implementation history, tests, and benchmark results](https://github.com/c89systems/liblockdc/blob/trunk/docs/archive/pouch-space-implementation.md)
- [Foundation measurements and reproduction](https://github.com/c89systems/liblockdc/blob/trunk/docs/archive/pouch-space-measurements.md)
- [Original foundation design](https://github.com/c89systems/liblockdc/blob/trunk/docs/archive/pouch-space-foundation-design.md)
- [Multifile storage and directory conversion](https://github.com/c89systems/liblockdc/blob/trunk/docs/archive/pouch-multifile-storage.md)
- [Physical interface](https://github.com/c89systems/liblockdc/blob/trunk/src/pouch_space/space.h)

Later implementation commits record their verification and measurements.
