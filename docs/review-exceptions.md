# Review exceptions

## Unverifiable legacy Pouch history gaps

The [Pouch storage contract](pouch-storage.md#upgrade-a-v0320-encrypted-container)
requires backup and upgrade to refuse gaps in pending history when records
cannot be recovered from the canonical stream and checkpoint. This applies
even to a physically intact stream. In v0.32.0, checkpoint-only updates could
supersede an earlier revision without adding any stream record. Accepting a
gap based on segment coverage alone can silently lose a revision owed to a
consumer.

The lease-expiry example raised in review was checked with the published
v0.32.0 SDK. The writer exposed a private reservation during the upload, then
invalidated its cached projection on failure. The following commit reused the
sequence. The [released-SDK fixture](../tests/integration/fixtures/README.md)
exercises backup, upgrade and restore with that commit still pending.
Reconsider this exception if a released store demonstrates a persisted aborted
reservation and carries durable evidence that distinguishes it from a missing
committed revision, or if the history contract changes.
