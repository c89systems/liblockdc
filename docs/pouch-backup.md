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
positions. After a merge changes a namespace's history, rescan it and register
again with a new acknowledged position. A prior position can return
`pouch_history_rescan_required`.

Restore verifies and synchronizes a private candidate before switching the
pathname. Merge checks that the destination still matches the cut used to seed
the candidate and retries when a writer advances that cut. If the destination
keeps changing, restore returns `LC_ERR_PENDING`. A retry starts from a newer
cut. Writes to the retired root are fenced after the switch. Close the
restoring client, its child handles, and other open clients, then reopen the
endpoint. Reacquire implicit leases and delivery claims. Explicit transaction
participants retain their recovery evidence.

An unresolved prepared XA branch affected by restore returns
`pouch_restore_prepared_xa` and reports the transaction IDs through
`affected_xa`. Resolve the transactions first or set `force=true` to proceed.
A forced restore still reports the affected IDs for reconciliation with the
external participants. Always release the list with `lc_string_list_cleanup()`.

The input archive remains available for later restores. Allow disk space for
the destination, candidate, and collection workspace to coexist. A wrong key
or incomplete archive fails before switching the root. If publication reports
a sync error, reopen the destination to check which root is selected before
retrying. A subsequent operation at the same pathname reclaims any abandoned
private candidate. An in-place destination requires one filesystem link.
If a damaged root cannot be opened, restore to a new pathname and point the
application at the recovered root.

The [complete example](../examples/pouch_archive.c) builds as
`lc_example_pouch_archive` and reads optional key file paths from
`POUCH_ROOT_KEY_FILE` and `POUCH_ARCHIVE_KEY_FILE`.
