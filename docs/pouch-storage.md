# Pouch storage and recovery

Pouch is the embedded storage engine used by single-endpoint `pouch://` clients.
The root is one regular file on supported platforms. This guide describes the
operational contract. See [Pouch Space](pouch-space.md) for the allocator,
journal, locking and record layout, and [opening Pouch](pouch-open-settings-api.md)
for C and Lua configuration.

## Create and open a root

Use an absolute endpoint such as `pouch:///var/lib/app/store`. A missing root
is created at that path. A new container starts at 10 MiB and can grow in
1 MiB increments. The parent must allow Pouch to create and atomically publish
a sibling candidate. An interrupted initialization leaves the final pathname
available for retry. Reopening reclaims the root's marked staging files under
the creation lock.

Pouch owns the file while clients are open. The default is one exclusive
writer. Open all participants with `single_writer=false` when independent
threads or processes need shared-root admission. Competing compatible shared
opens can join after initialization. Each open checks the root's crypto and
storage settings. Fork before opening, or exec before using Pouch in the child.

The writable directory receiver is available with
`-DLOCKDC_ENABLE_POUCH_MULTIFILE=ON` and `pouch+multifile://`. Its
[legacy storage specification](archive/pouch-multifile-storage.md) documents
the directory layout, codec work files and multifile-specific behavior.

## Upgrade a multifile root

An ordinary `pouch://` open migrates an eligible legacy directory at the same
configured pathname, including builds with the multifile receiver disabled.
The importer reads layout version 1 from prior releases. Newly written stores
use layout version 2, which records a key's lifetime alongside its index.
Collection journals retain their entry generations and offsets during import.
Before the first open with the new SDK:

1. Close clients and stop services using the legacy root. Migration acquires
   exclusive access and refuses to proceed while a legacy owner is active.
2. Keep the matching encryption key available. Keep any key file and unrelated
   files outside the legacy root. Migration validates the directory inventory.
3. Allow room for the source and candidate to coexist until the candidate is
   verified and published. Back up the legacy root and any external key file
   before the first upgrade if you need the option to return to the old SDK.
4. Open the same endpoint with the new SDK. Set `disable_migration=true` to
   reject a legacy directory with `pouch_migration_disabled`.

The importer streams canonical state and retained history into the container.
It carries forward application identities and positions, including saved
history acknowledgements, collection append receipts, pending transaction
decisions, and outbox markers. It verifies and synchronizes the candidate,
exchanges the directory and file atomically, and then reclaims the legacy data.
An interrupted open can retry an unpublished import from the legacy root or
finish cleanup after publication. Use the new SDK to open the resulting file.

## Backup and restore

Single-file roots support a compact checkpoint archive through the C client.
The archive uses its own format version. Restore validates a private candidate
and publishes it atomically at the destination pathname. The destination key
continues to govern the restored store. Open clients follow the published root
on their next root operation. Check the selected root after a publication
sync error. See [Pouch backup and restore](pouch-backup.md) for merge,
replacement, encryption, and recovery details.

## Durability and recovery

The default `durable_sync=false` policy is NoSync. Completed publications are
visible to clients and may be lost after a power failure if a durability barrier
has yet to cover them. With `durable_sync=true`, the container waits for the
ready journal prefix to become durable before acknowledging the mutation.
Recovery and safe reclamation can require barriers in either mode. The
single-file receiver requires `fsync_batch_max_ops=0`; a nonzero limit returns
`pouch_fsync_batch_limit_unsupported` at open.

Checksummed root selectors and journal revisions determine the committed
prefix. Recovery validates that prefix and repairs incomplete unpublished
tails before admitting writes. Canonical records are authoritative. Derived
query data can be rebuilt, and readers retain the record ranges they captured
until they close. Maintenance reuses retired capacity inside the file after
the retirement is durable and outstanding readers and writers have released it.
The file can retain capacity for subsequent writes.

State, attachments, collection reads and writes, and migration move body data
through bounded buffers. Compression applies before encryption and can be
changed under exclusive ownership. See [compression and conversion](pouch-compression.md).

## Related contracts

| Feature | Guide |
| --- | --- |
| State lifetime and reclamation | [State retention](state-retention.md) |
| Ordered positions, append receipts and edits | [Collections](collections.md), [atomic edits](collection-edits.md) |
| Queue-based effects, retry and retention | [Inbox/outbox](inbox-outbox.md), [dispatchers](outbox-dispatch-architecture.md) |
| Local coordinator and external participants | [XA](xa.md), [PostgreSQL](postgres.md) |
| Ownership, streaming and ABI | [C API](c-api.md), [public header](../include/lc/lc.h) |
