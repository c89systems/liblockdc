# Pouch backup and restore

Use an open `pouch://` client to back up or restore a single-file root on a
supported platform. The C receiver and free-function entry points accept the
same options.

## Create an archive

```c
lc_pouch_backup_options backup = {0};
int rc = client->pouch_backup(client, "/var/backups/app.pouch-backup",
                              &backup, &error);
```

The archive pathname must be absent. Zero options, or a NULL options pointer,
inherit the source's resolved key. Use `archive_key` or `archive_key_file` to
choose an independent key. A plaintext root produces a plaintext archive by
default and can also produce an encrypted archive with an explicit key.

Backup selects one root-wide publication boundary. It captures immutable state
and collection views between matching observations of that boundary. Writers
can continue after the views are pinned while backup projects current state,
streams bodies, and rebuilds compact collection records. A busy root can return
`LC_ERR_PENDING` with `pouch_backup_root_changed` after bounded capture retries.
Retry against the same absent archive path.

The archive includes the selected state, objects, collection contents and retry
receipts, queues, outbox state, transaction records, and history still retained
for registered consumers. It omits rebuildable indexes and allocator capacity.
The archive envelope has its own format version, lengths, payload checks, and
an authenticated codec for encrypted files. A private sibling file is synced
before publication. Collection compaction uses additional private workspace
for one collection at a time.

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
consumers to rescan.

Restore verifies and synchronizes a private candidate before switching the
pathname. Merge checks that the destination still matches the cut used to seed
the candidate and retries when a writer advances that cut. If the destination
keeps changing, restore returns `LC_ERR_PENDING`. A retry starts from a newer
cut. Each `lc_client` opened through that pathname follows the new root on its
next root operation. This also applies to clients in other processes. Queue
watches, managed consumer services, and outbox dispatchers resume on the new
root. An operation in progress at cutover can return `pouch_root_replaced`.
Check its outcome before retrying a mutation. Close and reacquire retained
leases, delivery claims, collection receivers, and outbox producers as needed.
Explicit transaction participants retain their recovery evidence.

An unresolved prepared XA branch affected by restore returns
`pouch_restore_prepared_xa` and reports the transaction IDs through
`affected_xa`. Resolve the transactions first or set `force=true` to proceed.
A forced restore still reports the affected IDs for reconciliation with the
external participants. Always release the list with `lc_string_list_cleanup()`.

The input archive remains available for later restores. Allow disk space for
the destination, candidate, and collection workspace to coexist. A wrong key
or incomplete archive fails before switching the root. If publication reports
a sync error, check the destination through the existing client before
retrying. A subsequent operation at the same pathname reclaims any abandoned
private candidate. An in-place destination requires one filesystem link.
If a damaged root cannot be opened, restore to a new pathname and point the
application at the recovered root.

The [complete example](../examples/pouch_archive.c) builds as
`lc_example_pouch_archive` and reads optional key file paths from
`POUCH_ROOT_KEY_FILE` and `POUCH_ARCHIVE_KEY_FILE`.

## Resume a durable history consumer

Supply a rescan callback when creating the consumer. The library runs it when
an operation encounters a restored root and the consumer needs a new baseline.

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
or object record and a borrowed body source. The view stays consistent while
writers continue. Return `LC_OK` only after the rebuilt projection is durable.
A failed callback leaves the acknowledgement unchanged and can be attempted
again. A successful callback acknowledges the snapshot's exact baseline.
Consume any later history from the position returned by the library.

If a full replacement contains the consumer's saved position, the existing
consumer resumes from that position without calling the rescan handler. When
the first operation on a new generation is `advance`, its returned position
reports the restored or rescanned baseline. Use that position before advancing
again. A consumer opened without a callback can receive
`pouch_history_rescan_required` and must rebuild and register a new position
explicitly.
