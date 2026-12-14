# Typed Pouch open settings

`lc_pouch_settings` is the typed, local-storage policy portion of
`lc_client_config`. It keeps Pouch root policy out of `pouch://` query strings
while retaining those URLs as a supported compatibility mechanism.

## Endpoint and writer policy

Select Pouch through a single absolute `pouch://` endpoint, for example
`pouch:///var/lib/my-service/lockd-root`. The configured root is a file on
platforms with container support. Eligible legacy directories and v0.32.0
encrypted containers migrate in place under exclusive ownership. Set
`disable_migration=true` to receive `pouch_migration_disabled` when a root
requires either upgrade. See [multifile import](pouch-storage.md#upgrade-a-multifile-root)
and [encrypted container upgrade](pouch-storage.md#upgrade-a-v0320-encrypted-container).

Pouch opens in exclusive single-writer mode by default. Set
`lc_pouch_settings.single_writer=0` with `LC_POUCH_SETTING_SINGLE_WRITER` for
shared writers, or use `pouch.single_writer=false` in Lua. C also accepts the
compatible `?single_writer=false` option. See the
[storage guide](pouch-storage.md#create-and-open-a-root) for admission rules.

`pouch+multifile://` selects the writable directory receiver when the library
was built with `-DLOCKDC_ENABLE_POUCH_MULTIFILE=ON`. It uses the same settings
interface and absolute path syntax. With the default build, the scheme returns
`pouch_multifile_disabled`. Automatic migration through `pouch://` works in
both builds.

See the [storage specification](pouch-storage.md) for on-disk representation,
recovery and maintenance semantics.

## C API

Initialize both transparent structures, set a bit for every field supplied, and
borrow the settings only for `lc_client_open()`:

```c
lc_client_config config;
lc_pouch_settings pouch;

lc_client_config_init(&config);
lc_pouch_settings_init(&pouch);
pouch.set_mask = LC_POUCH_SETTING_QUERY_INDEXING |
                 LC_POUCH_SETTING_QUERY_ENGINE |
                 LC_POUCH_SETTING_INDEXER_FLUSH_DOCS;
pouch.query_indexing_enabled = 0;
pouch.query_engine = "scan";
pouch.indexer_flush_docs = 128U;
config.endpoints = endpoints; /* one pouch:///absolute/root endpoint */
config.endpoint_count = 1U;
config.pouch_settings = &pouch;
```

`set_mask` is necessary because `false` and zero are meaningful values. The
public bit constants are macros rather than a C enum so the public API remains
C89-compatible while using the full `uint64_t` mask. Unknown bits, invalid
booleans, invalid engines, invalid compression, and selected empty strings are
rejected by `lc_client_open()`.

Use the settings object with a single local `pouch://` or `pouch+multifile://`
endpoint. A non-empty mask with a remote TCP/TLS or Unix-socket client returns
`LC_ERR_INVALID` before the transport opens; the library never serializes
local-root settings onto a remote request.

## Lua API

Lua supplies the same fields through `lockdc.open({ pouch = { ... } })`.
Presence sets the corresponding C mask bit, including `false` and `0`:

```lua
local client, err = lockdc.open({
  endpoints = { "pouch:///var/lib/my-service/lockd-root" },
  pouch = {
    query_indexing = false,
    query_engine = "scan",
    indexer_flush_docs = 128,
    durable_sync = false,
  },
})
```

Supported Lua keys map to the C settings: `single_writer`, `durable_sync`,
`fsync_batch_max_ops`, `segment_target_bytes`, `indexer_flush_docs`,
`indexer_flush_interval_seconds`, `background_compaction`,
`disable_compaction_throttling`, `terminal_reclaim_min_bytes`, `queue_watch`,
`query_engine`, `query_fallback_engine`, `query_indexing`, `crypto_key`,
`crypto_key_file`, `crypto_generate_key_file`, `compression`, and
`disable_migration`. Unknown keys
and wrong Lua types are rejected. Backend and value failures return the normal
structured `lockdc.open` error.

Three Lua names are shorter deployment names: `background_compaction` maps to C
`background_compaction_enabled`, `disable_compaction_throttling` maps to
`compaction_throttling_disabled`, and `query_indexing` maps to
`query_indexing_enabled`. Numeric settings require exact nonnegative Lua
integers; unlike collection positions, these settings do not accept decimal
strings.

Root defaults are exclusive writing and NoSync (`single_writer=true`,
`durable_sync=false`). Enabling durable sync waits for the root's shared commit
group before acknowledging a mutation. NoSync does not guarantee persistence
across power loss, and does not disable durability barriers needed for recovery
or safe retirement of retention work. Background compaction defaults to enabled
and also drives state/collection expiry and dropped-partition cleanup, normally
on a 30-minute cadence. Outbox receipt/dead-letter reclamation instead belongs
to its explicitly acquired dispatcher.

Single-file Pouch groups durable writes by the ready journal prefix and
requires `fsync_batch_max_ops=0`. A nonzero limit fails at open with
`pouch_fsync_batch_limit_unsupported`.

The multifile durable-sync worker dispatches ready requests without a batching
delay. Requests arriving during I/O form the next group. Zero
`fsync_batch_max_ops` leaves group size unbounded. Handles in one process
share the root's batcher and use their lowest nonzero bound. Separate processes
have separate queues.

## Resolution rules

Each field resolves once during client construction, in this order:

1. a selected field in `lc_pouch_settings` / the Lua `pouch` table;
2. legacy dedicated `lc_client_config` crypto and compression fields;
3. the equivalent `pouch://` endpoint query option;
4. the established Pouch default.

Compression omission inherits the existing root's stored mode. A new root
defaults to `none`. An explicit different mode requests exclusive conversion.
See [compression and conversion](pouch-compression.md) for writer admission,
history pins, space requirements and interrupted work.

The selected typed setting always wins. For C callers,
`pouch_settings.compression = "none"` overrides both the legacy dedicated field
and `?compression=zlib`. Lua exposes only its nested `pouch` table and rejects
those legacy inputs. No caller-owned settings pointer is retained after opening,
and no settings precedence is evaluated in Pouch mutation, replay, query,
compaction, or dispatcher paths.

## C endpoint query options

Typed settings are preferred and override endpoint options per field. These
query options remain supported for C deployments; Lua accepts only the typed
`pouch` table.

Common legacy options are:

- `compression=zlib` for streaming at-rest zlib compression. Omission inherits
  an existing root. A change requires exclusive conversion. See
  [compression changes](pouch-compression.md).
- `crypto_key_file=/path/to/pouch.key` with `crypto_generate_key_file=true` for
  encrypted local roots
- `disable_migration=true` to refuse a legacy directory or an encrypted
  container that requires a metadata upgrade
- `durable_sync=true` for root-scoped durable group commit.
  `pouch+multifile://` also accepts `fsync_batch_max_ops=<u64>` as a group size limit.
- `segment_target_bytes=<u64>` for rolling segment sizing
- `indexer_flush_docs=<u64>` and `indexer_flush_interval_seconds=<u64>` for
  bounded query-index publication: exclusive roots publish at the document
  threshold after all pending leases or transactions have completed, while
  shared roots publish asynchronously
- `background_compaction=false` to disable the default cadence-based compaction
  worker, and `disable_compaction_throttling=true` to remove its default
  throughput bound
- `terminal_reclaim_min_bytes=<u64>` to set the minimum committed tail size
  for background terminal-history compaction of an active segment (default
  1 MiB). Repacking its mappings leaves the committed tail size intact.
  For closed sources in a single-file terminal pass, the reclaimable-byte
  threshold is the smaller of this setting and the ordinary reclaim threshold,
  capped at 256 KiB. A [partially repacked source](pouch-space.md#terminal-reclamation)
  can resume below that threshold.
- `queue_watch=true` to request queue notifications, with periodic rescans
  for time-based and missed changes
- `query_engine=index|scan` and `query_fallback_engine=index|scan` for the
  namespace query preference used at open
- `query_indexing=false` for roots that never use indexed queries. This disables
  local index maintenance and makes implicit queries use scans; explicit indexed
  queries and `flush_index` are unavailable. Pouch outbox recovery and
  dead-letter management continue through bounded scan queries.

## State retention

State writes and metadata updates accept optional per-object retention through
the same C and Lua APIs for Pouch and remote lockd. Omission preserves the
policy, explicit zero clears it, and positive seconds start at commit. Expired
Pouch objects remain ordinary state until the existing maintenance worker
deletes them. The default maintenance cadence is 30 minutes; disabling
background compaction also disables automatic expiry cleanup. Remote results
advertise support when available; a successful write without retention metadata
does not confirm that an older server applied the option. Older servers remain
usable without retention. See [state retention](state-retention.md).

## Boundaries

These are root-open policy settings. They are not per-query controls:
`lc_query_req.engine` and `refresh` retain their existing single-query meaning.
They are also not durable namespace preferences, which remain managed through
`lc_namespace_config`. Applying settings at open can create control metadata,
upgrade collection heads or convert the durable compression mode as described
above. These local effects do not create a remote lockd configuration protocol.

Legacy endpoint query options and `lc_pouch_endpoint_build()` remain supported
for C deployment compatibility. Lua deliberately rejects Pouch endpoint query
options and exposes only the typed settings table, which is discoverable,
type-checked, and makes the local-only boundary explicit.
