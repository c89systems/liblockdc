# Review exceptions

## Unverifiable legacy Pouch history gaps

Backup refuses gaps in pending history when records cannot be recovered from
the canonical stream and checkpoint. An encrypted metadata upgrade can
[recover current state](pouch-storage.md#upgrade-a-v0320-encrypted-container)
and require the affected consumers to rescan. In v0.32.0, checkpoint-only
updates could supersede an earlier revision without adding a stream record.
Even an intact segment can therefore have a gap that invalidates a cursor.

The lease-expiry example raised in review was checked with the published
v0.32.0 SDK. The writer exposed a private reservation during the upload, then
invalidated its cached projection on failure. The following commit reused the
sequence. The [released-SDK fixture](../tests/integration/fixtures/README.md)
exercises backup, upgrade and restore with that commit still pending.
