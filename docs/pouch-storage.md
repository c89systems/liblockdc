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
the staging lock.

Pouch keeps one empty `.pouch-lock-*` lockfile beside each destination it
creates, migrates, backs up to, or restores. Its name is derived from the
destination filename. The lock serializes staging, publication, and cleanup
through the same inode even when the destination file is absent or replaced.
Keep the lockfile in place while any client can use the destination. Normal
reads and writes use the locks on the store itself. Temporary staging files
are cleaned up after publication or reclaimed by a subsequent attempt.

Pouch owns the file while clients are open. The default is one exclusive
writer. Open all participants with `single_writer=false` when independent
threads or processes need shared-root admission. Competing compatible shared
opens can join after initialization. Each open checks the root's crypto and
storage settings. Fork before opening, or exec before using Pouch in the child.

The writable directory receiver is available with
`-DLOCKDC_ENABLE_POUCH_MULTIFILE=ON` and `pouch+multifile://`. Its
[legacy storage specification](https://github.com/c89systems/liblockdc/blob/trunk/docs/archive/pouch-multifile-storage.md) documents
the directory layout, codec work files and multifile-specific behavior.

## Upgrade a multifile root

An ordinary `pouch://` open migrates an eligible legacy directory at the same
configured pathname, including builds with the multifile receiver disabled.
The importer reads layout version 1 from prior releases. Single-file canonical
state records retain the key's lifetime alongside its index. Collection entry
positions, generations, and retry receipts survive import.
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
decisions, and outbox markers. For an encrypted legacy root, the candidate
seals metadata before verification and synchronization. The importer exchanges
the directory and file atomically, then reclaims the legacy data.
An interrupted open can retry an unpublished import from the legacy root or
finish cleanup after publication. Use the new SDK to open the resulting file.
In-place migration requires the filesystem to support atomic exchange of a
directory and a file. If the mount cannot do that, migrate a closed copy on a
filesystem that supports exchange before putting the resulting store on the
mount.

## Upgrade a v0.32.0 encrypted container

An ordinary `pouch://` open with the original key upgrades a v0.32.0
encrypted container to protect its metadata. Close existing clients and
stop services that use the root before opening it with
the new SDK. The upgrade requires exclusive access, enough free space for a
second store alongside the original, and a filesystem that supports atomic
file replacement. Use the same endpoint and key after the upgrade.

After a service-account change, `pouch_staging_lock_access` identifies the
persistent staging lock by path. With all Pouch clients stopped, have an
administrator set the existing lock's owner to the new account and its mode
to `0600` in place. The inode coordinates processes using that destination.

The rewrite preserves canonical state, pending outbox work, collection
positions and receipts, and history pinned by registered consumers. History
replay includes pending updates retained in the checkpoint. Starting with
v0.34.0, if replay cannot verify pending history in a namespace, the upgrade
uses its current state as a new replay baseline. After publication it sends a
`migration.history_rescan_required` warning for each affected namespace
through the configured logger.
Consumers behind the baseline must
[rebuild from current state](pouch-backup.md#resume-a-durable-history-consumer).
Consumers in namespaces with complete history keep their positions.

Before replacing the file, the upgrade preserves its owner, group, permissions,
access ACL, and SELinux label on Linux. If it cannot preserve the access
policy, the original stays in place.
Already-current containers open without a rewrite.
Set `disable_migration=true` to receive `pouch_migration_disabled` when an
open requires the upgrade. A later open can retry an interrupted preparation
or reclaim the staging directory after publication. Historical copies and
filesystem snapshots retain whatever bytes they captured before the upgrade.

## Backup and restore

Single-file roots support a compact checkpoint archive through the C client.
Backup returns `pouch_history_unavailable` before publishing an archive if
replay cannot account for every pending sequence owed to a consumer.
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

Encrypted containers also protect application metadata, including state keys,
namespace and collection names, append IDs, ownership metadata, and query
terms. Physical record lengths, capacity, and the timing of writes remain
observable. The same store key opens both data and metadata.

## Coordinate application sessions

Use `lc_client_pouch_guard_open` or `client->pouch_guard_open` on a single-file
Pouch client. Each returned guard owns a kernel byte-range lock on the store
file. It remains live across operations and client close. Close it explicitly
when the protected work finishes. Process exit releases its descriptor, and
liblockdc closes inherited guard descriptors in a forked child.

```c
lc_pouch_guard_options request = {0};
lc_pouch_guard *use = NULL;
int rc;

request.ns = "sessions";
request.key = session_id;
request.kind = LC_POUCH_GUARD_USE;
rc = client->pouch_guard_open(client, &request, &use, &error);
if (rc == LC_OK) {
    /* Read or export the session while the shared guard is held. */
    use->close(use);
}
```

To delete the session, acquire the same guard with `exclusive=1` before
building the deletion plan. Hold it through cleanup. The acquire returns
`LC_ERR_PENDING` with `pouch_guard_busy` while a runtime or export holds a
shared guard. Applications determine which records belong to the session and
must use this guard in each participating deletion path. Ordinary SDK
mutations and retention continue to follow their own contracts.

A runtime can also hold an exclusive `LC_POUCH_GUARD_WRITER` guard across
resume and subsequent writes. Use `LC_POUCH_GUARD_METADATA` for short exclusive
metadata operations. The three kinds have independent lock ranges, so a
runtime's writer guard can coexist with session use and metadata guards.
Existing durable leases still govern storage mutations. Acquire the writer
guard before lease recovery and use the ordinary fenced takeover operation
when recovering a lease from a prior guard owner. Each kind uses a range of
2^30 advisory byte offsets beyond the store's data capacity. Different
identities of the same kind can share a lock slot and report contention.

Use the same guard-aware SDK in all cooperating processes. After a forced
restore, `guard->check(guard, &error)` returns `pouch_root_replaced`. Close
that guard and reacquire before continuing guarded work on the restored store.

## NFSv4 coordination

On Linux, mount the export with NFSv4 and server-backed byte-range locking
(`local_lock=none`). Point clients at the same backing directory and filename,
even when their local mount paths differ. Set `single_writer=false` on every
client that needs shared-root admission.

Lifetime admission and application guards lock different ranges on the store
file. Staging uses a regular-file byte-range lock on the empty sibling
lockfile. It keeps the same lock inode while the destination is absent or
replaced. A client waiting to create, migrate, back up to, or restore that
destination can reclaim abandoned staging files once the previous holder
releases the lock.

### Local NFSv4 test mounts

Run the CTest commands from the checkout root. On Debian and Ubuntu, the
server and mount tools come from `nfs-kernel-server` and `nfs-common`.
Use fresh directories on a filesystem that supports NFS exports. If your
server uses an explicit NFSv4 pseudoroot, use the path relative to that
root in the mount commands.

Start the server and mount a scratch export over loopback. Give your user
ownership of the export so CTest can write to it with root squashing enabled.

```sh
sudo systemctl start nfs-server
sudo mkdir -m 755 /srv/lockdc-nfs-test /mnt/lockdc-nfs-a
sudo chown "$USER" /srv/lockdc-nfs-test

sudo exportfs -i -o rw,sync,root_squash,no_subtree_check 127.0.0.1:/srv/lockdc-nfs-test
sudo mount -t nfs -o vers=4.2,local_lock=none,retry=0 \
  127.0.0.1:/srv/lockdc-nfs-test /mnt/lockdc-nfs-a
findmnt /mnt/lockdc-nfs-a
```

Run the guard test with that mount.

```sh
make build-debug
LOCKDC_NFS_ROOT=/mnt/lockdc-nfs-a \
  ctest --test-dir build/debug --no-tests=error -R '^lc_e2e_pouch_guards_nfs$' -V
```

The guard test creates and removes a private fixture. Immediate lock release
after process exit assumes the NFS client remains connected to the server.

For all five NFS tests, use two clients on the same machine. The first client
uses the host's loopback interface. The second runs in a separate network
namespace, where `127.0.0.1` is that namespace's own loopback. A local veth pair
connects it to the same host NFS server. The second client uses a distinct
hostname for its NFSv4 identity. Both mounts stay visible in the host mount
namespace. See the [Linux NFSv4 client identifier
documentation](https://docs.kernel.org/filesystems/nfs/client-identifier.html).

Replace `SERVER_END_IP` and `CLIENT_END_IP` with two unused host addresses on the
same `/30` subnet for the veth pair. Keep these values in the shell for cleanup.

```sh
nfs_server_ip=SERVER_END_IP
nfs_client_ip=CLIENT_END_IP

sudo ip netns add lockdc-nfs
sudo ip link add lockdc-host type veth peer name lockdc-peer netns lockdc-nfs
sudo ip addr add "$nfs_server_ip/30" dev lockdc-host
sudo ip link set lockdc-host up
sudo ip -n lockdc-nfs addr add "$nfs_client_ip/30" dev lockdc-peer
sudo ip -n lockdc-nfs link set lockdc-peer up
sudo ip -n lockdc-nfs link set lo up

sudo mkdir /mnt/lockdc-nfs-b
sudo exportfs -i -o rw,sync,root_squash,no_subtree_check "$nfs_client_ip:/srv/lockdc-nfs-test"
sudo nsenter --net=/run/netns/lockdc-nfs -- unshare --uts sh -ec '
  hostname lockdc-nfs
  mount -t nfs -o vers=4.2,local_lock=none,retry=0 \
    "$1:/srv/lockdc-nfs-test" /mnt/lockdc-nfs-b
' sh "$nfs_server_ip"
findmnt /mnt/lockdc-nfs-b
```

Run the NFS tests with both mounts.

```sh
LOCKDC_NFS_ROOT=/mnt/lockdc-nfs-a LOCKDC_NFS_SECONDARY_ROOT=/mnt/lockdc-nfs-b \
  ctest --test-dir build/debug --no-tests=error -L '^nfs$' -V
```

`lc_e2e_pouch_nfs_mounts` checks guard exclusion and crash release across the
two paths and reports whether directory `flock()` contends. Two mounts from one
Linux client can share a local directory inode. Independent clients can each
acquire a directory `flock()` on the same server directory. The three staging
cases check that creation, backup, and restore exclude the competing client
while a candidate is live, then recover and publish after the holder is killed.

When finished, unmount the second client and remove its export rule and network
namespace if you created them.

```sh
sudo umount /mnt/lockdc-nfs-b
sudo exportfs -u "$nfs_client_ip:/srv/lockdc-nfs-test"
sudo ip link del lockdc-host
sudo ip netns del lockdc-nfs
sudo rmdir /mnt/lockdc-nfs-b
```

Then remove the primary mount and its scratch directories.

```sh
sudo umount /mnt/lockdc-nfs-a
sudo exportfs -u 127.0.0.1:/srv/lockdc-nfs-test
sudo rmdir /mnt/lockdc-nfs-a /srv/lockdc-nfs-test
```

## Related contracts

| Feature | Guide |
| --- | --- |
| State lifetime and reclamation | [State retention](state-retention.md) |
| Ordered positions, append receipts and edits | [Collections](collections.md), [atomic edits](collection-edits.md) |
| Queue-based effects, retry and retention | [Inbox/outbox](inbox-outbox.md), [dispatchers](outbox-dispatch-architecture.md) |
| Local coordinator and external participants | [XA](xa.md), [PostgreSQL](postgres.md) |
| Ownership, streaming and ABI | [C API](c-api.md), [public header](https://github.com/c89systems/liblockdc/blob/trunk/include/lc/lc.h) |
