# Pouch backup and restore

Use an open `pouch://` client to back up or restore a single-file root on a
supported platform. The C receiver and free-function entry points accept the
same options. The [command-line walkthrough](../README.md#back-up-and-restore-a-root)
also works for single-file roots used by Lua clients.

## Create an archive

```c
lc_pouch_backup_options backup = {0};
int rc = client->pouch_backup(client, "/var/backups/app.pouch-backup",
                              &backup, &error);
```

Each backup produces one archive file. The archive pathname must be absent.
Zero options, or a NULL options pointer, inherit the source's resolved key.
Use `archive_key` or `archive_key_file` to choose an independent key. A
plaintext root produces a plaintext archive by default and can also produce
an encrypted archive with an explicit key.

Backup selects one root-wide publication boundary. It captures immutable state
and collection views between matching observations of that boundary. Writers
can continue after the views are pinned while backup projects current state,
streams bodies, and rebuilds compact collection records. A busy root can return
`LC_ERR_PENDING` with `pouch_backup_root_changed` after bounded capture retries.
Retry against the same absent archive path.

The archive includes the selected state, objects, collection contents and retry
receipts, queues, outbox state, transaction records, and history still retained
for registered consumers. It omits rebuildable indexes and allocator capacity.
While a consumer is registered, metadata changes and deletions are recorded
in the namespace history so repeated edits to a key retain separate revisions.
Backup uses the recorded replay boundary for compacted history. For older
stores without that boundary, it can recover covered revisions from the
checkpoint. If a pending sequence cannot be verified, backup returns
`pouch_history_unavailable` before publishing an archive.
The archive envelope has its own format version, lengths, payload checks, and
an authenticated codec for encrypted files. A private sibling file is synced
before publication. Collection compaction uses additional private workspace
for one collection at a time. For a container with encrypted metadata, it reads
the pinned input segments directly and writes only converted segment data to
scratch. If the final publication sync fails, the archive pathname can already
contain the new file. Use another absent path
when retrying the backup.

## Restore an archive

```c
lc_pouch_restore_options restore = {0};
lc_string_list affected_xa = {0};
int rc = lc_client_pouch_restore(client, "/var/backups/app.pouch-backup",
                                &restore, &affected_xa, &error);
lc_string_list_cleanup(&affected_xa);
```

To restore to a new root, open a new `pouch://` endpoint first. Its parent must
allow creation and atomic replacement of the root. Set the destination's
encryption key in its open configuration. Restore reads the archive with that
key by default. Use `archive_key` or `archive_key_file` if the archive uses a
different key, or `plaintext_archive=true` to read a plaintext archive into
an encrypted destination.

Merge retains destination-only data and replaces matching keys and whole
matching collections from the archive. A backup tombstone does not remove a
destination-only live key. Set `replace_existing=true` when the archive should
define the entire destination root. Replacement preserves saved history
positions. A merge that changes a namespace's history requires its history
consumers to rescan. Merge can proceed past an older history gap when that
namespace's consumers will rescan. A gap in a namespace whose consumer
positions would be preserved returns `pouch_history_unavailable`.

Restore verifies and synchronizes a private candidate before switching the
pathname. Both modes compare the destination against the captured cut just
before publication. Merge uses that same cut to seed the candidate. If a
writer advances the cut, restore retries from a new capture. Persistent
changes return `LC_ERR_PENDING` with `pouch_restore_target_changed`.

When restore would displace unresolved prepared XA work, it returns
`LC_ERR_PENDING` with `pouch_restore_prepared_xa` and reports the transaction IDs
through `affected_xa`. Resolve the transactions first or set `force=true` to
proceed. A forced restore still reports the affected IDs for reconciliation
with the external participants. Release the list with
`lc_string_list_cleanup()`.

At cutover, restore returns `LC_ERR_PENDING` with `pouch_restore_guard_busy`
if the destination has active [application guards](pouch-storage.md#coordinate-application-sessions).
Retry after the holders close their guards or exit. With `force=true`,
restore proceeds and existing guards report `pouch_root_replaced` on check.

The [complete example](../examples/pouch_archive.c) builds as
`lc_example_pouch_archive` and reads optional key file paths from
`POUCH_ROOT_KEY_FILE` and `POUCH_ARCHIVE_KEY_FILE`. Use
`--replace-existing`, `--force`, and `--plaintext-archive` to select the
corresponding restore options.

## Continue after cutover

Each `lc_client` opened through the destination pathname follows the new root
on its next root operation, including clients in other processes. Queue
watches, managed consumer services, and outbox dispatchers resume on the new
root. If admission returns `pouch_root_busy`, retry the root operation on the
same client after the competing owner closes.

Pre-cutover leases and delivery claims remain fenced. Reacquire them and
open fresh collection and outbox producer receivers as needed. An in-flight
operation can return `pouch_root_replaced`. Check the outcome before retrying a
mutation. Explicit transaction participants retain their recovery evidence.

## Recover from a failed restore

Allow disk space for the destination, candidate, and collection workspace to
coexist. The input archive remains available for later restores. An in-place
destination requires one filesystem link. Backup output and restore use the
[destination lockfile](pouch-storage.md#create-and-open-a-root) for local and
NFSv4 coordination. Copy the archive file for off-host storage or restore.
Keep its sibling lockfile in place at the original output path while any
client can publish there.

- **Before the pathname switch.** An incorrect archive key, incomplete archive,
  failed candidate allocation, or failed candidate sync leaves the original
  root selected. Correct the cause and retry the restore. A subsequent restore
  at the same pathname reclaims staging files left by an interrupted process.
- **After the pathname switch.** A publication sync error can return
  `LC_ERR_TRANSPORT` with the restored root already visible. Inspect the
  expected data through a new root operation on the existing client before
  retrying the restore. A successful read identifies the currently visible
  root. A successful publication barrier confirms durability.
- **Damaged destination.** If the root cannot open, restore to a new pathname
  and point the application at the recovered root.

## Resume a durable history consumer

Supply a rescan callback when creating the consumer. The library runs it when
an operation encounters a restored root and the consumer needs a new baseline,
or during registration when a metadata upgrade invalidated the saved position.

```c
static int rebuild_projection(void *context, const char *ns,
                              lc_index_seq baseline,
                              lc_history_snapshot *snapshot, lc_error *error)
{
    /* Application-defined transaction. Its visitor streams each body and
     * stores the committed value in a fresh projection for this namespace. */
    return app_replace_projection(context, ns, baseline, snapshot, error);
}

lc_history_consumer_config config;
lc_history_consumer *history = NULL;
lc_history_consumer_config_init(&config);
config.ns = "app";
config.consumer_id = "search-projection";
int rc = client->new_history_consumer_with_rescan(
    client, &config, rebuild_projection, projection, &history, &error);
```

Implement `app_replace_projection` using `snapshot->visit(snapshot, visitor,
context, error)`. Each visitor call receives one committed namespace state
or object record and a borrowed one-pass body source. The snapshot is valid
during the rescan callback, and each record and body are valid during their
visitor call. The view stays consistent while writers continue. Leave the
consumer open and issue further operations on it after the callback returns.
Return `LC_OK` only after the rebuilt projection is durable. A failed callback
leaves the acknowledgement unchanged so a later consumer operation can retry
the rescan. A successful rescan acknowledges the snapshot baseline. Consume
later history from the position returned by the library.

If a full replacement contains the consumer's saved position, the existing
consumer resumes from that position without calling the rescan handler. When
the first operation on a new generation is `advance`, its returned position
reports the restored or rescanned baseline. Use that position before advancing
again.

On `pouch_history_rescan_required`, a consumer without a callback must pause
all writers to the namespace before rebuilding from current state. Unregister
the old cursor if it is still registered, then register the same ID at the
rebuilt sequence or with `LC_HISTORY_CONSUMER_START_AT_CURRENT`. Resume
writers after registration succeeds.
