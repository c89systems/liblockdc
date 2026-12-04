# Published Pouch migration fixtures

These fixtures contain synthetic stores written by released SDKs.
CTest extracts a fresh copy for each run and uses the public `pouch://` receiver
to migrate it. The fixture key is the all-zero test key in
`test_pouch_multifile_admission.c`.

- `pouch-v0.13.0-body.tar.gz` covers the first published Pouch format. Its
  writer follows `seed_first_body` in the test driver with the v0.13.0 private
  header, which has no `query_indexing_enabled_set` field. It then opens the
  root through `lc_client_open`, with `pouch_crypto_key` set, acquires `value`
  with a one-second TTL and closes the lease handle. The expired LPL1 lease
  remains in the fixture. The writer links lonejson 0.42.0 as pinned by that
  release.
- `pouch-v0.24.0-journal.tar.gz` covers the original 128-byte collection head.
  Build the metadata fixture with the v0.24.0 SDK and private header, and
  link lonejson 0.45.0 as pinned by that release.
- `pouch-v0.31.0-body.tar.gz` starts with a body record from `seed_first_body`.
- `pouch-v0.31.0-metadata.tar.gz` starts with a metadata-only record and also
  contains a value, a history consumer, a live collection entry and a deleted
  entry with a reserved append ID. Compile the
  test driver against the v0.31.0 SDK and private `src/lc_pouch.h` with
  `LC_POUCH_MULTIFILE_FIXTURE` and `LC_POUCH_V1_FIXTURE` defined. Run the
  executable with an empty `store` path and `body` or `metadata`, then archive
  `store` from its parent with `tar -czf`.
- `pouch-v0.31.0-interrupted.tar.gz` contains the same data during an
  interrupted conversion to zlib. Start the conversion with the v0.31.0
  writer, set a debugger breakpoint on `lc_pouch_recode_build`, then kill the
  writer at that breakpoint. The released writer has persisted the intent
  before entering that function.
- `pouch-v0.32.0-aborted-upload.gz` is a single-file encrypted container.
  Register consumer `legacy-gap` at sequence 0 in namespace `default`, write
  `first` with `lc_pouch_state_write`, acquire `expired` with a one-second
  TTL, and acknowledge sequence 2. In the staged upload's source callback,
  read the history position and wait for the lease to expire before returning
  data. The released SDK reports sequence 3 during the private append and
  rejects the upload. Write `{"record":2}` to `second` with
  `lc_pouch_state_write` and close the lease and client. The pending commit is
  at sequence 3. Use lonejson 0.50.0 and gzip the container with `gzip -n`.

The fixture writers linked the static liblockdc libraries from the published
x86_64 GNU SDKs. Their archive SHA-256 checksums are recorded below.

```text
ef73caef7f06e629d90495304ed263541e01ed5d8785410b45af8424cc2d90fb  liblockdc-0.13.0-x86_64-linux-gnu.tar.gz
b72adf5bc90de677d64b95409d9f52bbae48ea49e7ddeb484d7260449bf325b9  liblockdc-0.24.0-x86_64-linux-gnu.tar.gz
b472304eb3259bd026cf6107ffc726ae70da013d5605954af37241ed8291d74d  liblockdc-0.31.0-x86_64-linux-gnu.tar.gz
18f33b997b990d8efee733013cfc4a59da6b943fdc286d7161b1d549e199c5c9  liblockdc-0.32.0-x86_64-linux-gnu.tar.gz
```
