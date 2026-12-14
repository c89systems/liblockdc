# C API, ownership and streaming

Include `<lc/lc.h>` from the target SDK. The public API supports C89/C90 and
C++98-or-later consumers through C linkage. PostgreSQL participation uses the
separate optional [provider header and library](postgres.md).

## Receiver handles

The public API is intentionally receiver-function based rather than a flat RPC
wrapper. `lc_client_open()` returns an `lc_client *`; methods then live on the
returned handle as function pointers such as `client->acquire(...)`,
`lease->update(...)`, `message->ack(...)`, and `service->run(...)`.

Every receiver operation has a standalone `lc_*` function. Both forms act on
the same handle and share its lifetime and error contract. The examples use
the receiver form. Receiver layout changes follow the
[shared-library ABI contract](#abi-and-storage-compatibility).

The installed [public header](https://github.com/c89systems/liblockdc/blob/trunk/include/lc/lc.h) is the detailed API reference;
the generated `lc/version.h` also documents the compile-time semantic-version
and ABI macros. Adjacent C comments describe types, declarations and ownership
in clangd hover and completion. Follow these conventions:

- initialize transparent config and request structs with their matching
  `*_init()` helper before setting fields;
- input pointers are borrowed for the call unless their documentation says
  ownership transfers;
- returned handles and heap-backed result fields are caller-owned and are
  released with the matching `close()` or `*_cleanup()` helper;
- close and cleanup helpers accept `NULL`, and cleanup helpers zero their object
  after releasing nested ownership;
- status-returning calls return `LC_OK` or an `LC_ERR_*` and may populate an
  `lc_error`, which is released with `lc_error_cleanup()`;
- `lc_source_from_fd()` and `lc_sink_to_fd()` borrow the descriptor and do not
  close it; path-backed constructors own the descriptor they open;
- streaming APIs use bounded producer-to-consumer buffers. Mapped lonejson loads
  normally materialize mapped fields, while spool-backed mappings may keep large
  fields file-backed.

Portable widths are part of that contract: versions and Unix timestamps are
signed 64-bit values, index sequences and transaction-coordinator terms are
unsigned 64-bit values, and legacy public `long` byte/count fields reject values
that cannot be represented on the calling architecture.

| Handle | Purpose |
| --- | --- |
| `lc_client` | Root client and management operations |
| `lc_lease` | Leased state and attachment operations |
| `lc_message` | Queue delivery and payload ownership |
| `lc_collection`, `lc_collection_writer` | Ordered journals and incremental appends |
| `lc_outbox`, `lc_outbox_dispatcher` | Transactional production and explicit dispatch |
| `lc_source`, `lc_sink` | Byte input/output abstractions |
| `lc_xa_coordinator`, `lc_xa_transaction`, `lc_xa_coordinator_operation` | Managed XA transactions and their asynchronous operations |
| `lc_xa_store`, `lc_xa_resource`, `lc_xa_branch`, `lc_xa_operation`, `lc_xa_borrow` | Local XA journal, driver-backed participation, and checked connection scopes |

`client->open_xa_store()` and `client->open_xa_coordinator()` open local Pouch
XA handles that retain the client. An XA coordinator starts work through
`coordinator->begin_start()` and related methods. The returned operation
exposes `advance()`, `wait()`, and `result()` for integration with an event
loop. See the [XA and PostgreSQL guide](postgres.md) for the full lifecycle.

`lease->clone()` makes an independently closable local handle for the same
lease. Transaction-staged leases cannot be cloned. SDK-created sinks expose
`sink->is_discard()` and
`sink->memory_bytes()`. The latter borrows the accumulated bytes from a memory
sink until its next write or close and returns `LC_ERR_INVALID` for other sinks.
Custom sinks may initialize `write`, `close`, and `impl` as needed and leave
the inspection methods null.

Use `lc_source_read()` and `lc_source_reset()` for the standalone forms of
`source->read()` and `source->reset()`. Both read forms advance the same input
position. Read returns the number of bytes consumed and returns zero at EOF or
on failure. Inspect the supplied error to distinguish them. A single-pass
source returns `LC_ERR_INVALID` when reset. `lc_sink_write()` and `sink->write()`
borrow the input bytes for the call and return nonzero on success.

Typical flow:

1. initialize an `lc_client_config`
2. open an `lc_client`
3. acquire a lease or dequeue a message
4. operate on the returned handle
5. finish with `release()`, `ack()`, or `close()`

This keeps lease identity, transaction identifiers, and related lifecycle state
on the handle instead of forcing callers to pass those values through every
operation manually.

## JSON and lonejson

`liblockdc` uses the pinned lonejson SDK for the following operations.
[Dependency pins](https://github.com/c89systems/liblockdc/blob/trunk/cmake/LcDependencyPins.cmake)

- typed JSON response parsing for management, attachment, queue, namespace,
  transaction, and state metadata paths
- mapped state `load()` and `save()` through caller-provided `LONEJSON_FIELD_*`
  maps
- streaming JSON request serialization through lonejson curl upload adapters
- query-key streaming and queue subscribe multipart/metadata parsing
- Lua JSON encode/decode helpers through the `lockdc` Lua rock dependency

The client config field `http_json_response_limit_bytes` caps typed JSON
responses parsed through `lonejson`. Zero uses
`LC_HTTP_JSON_RESPONSE_LIMIT_DEFAULT`, currently 100 MiB. The cap applies to
dynamic strings, JSON value capture, and spool-backed mapped fields on response
parsing. It does not cap request-side JSON serialization; large mapped saves
should use lonejson source-backed fields when the source value is naturally
file-backed or stream-backed.

Mapped `load()` destinations must start zero-initialized or initialized by the
compatible lonejson runtime, and may then be reused. The SDK prepares them with
the runtime `reset` path when they already own lonejson-managed storage and with
`init` on first use, while preserving preconfigured `lonejson_json_value`
capture sinks. Callers still own final cleanup of lonejson-owned mapped fields
with a compatible lonejson runtime after the loaded value is no longer needed,
including partially populated fields after a failed load. Check the status of
lonejson initialization, reset and cleanup calls. If cleanup cannot allocate
its traversal workspace, retain the record and retry instead of discarding
its remaining ownership. Deep map preparation uses allocator-backed traversal;
workspace exhaustion is reported as `LC_ERR_NOMEM`.

## Client configuration and credentials

Initialize `lc_client_config` and `lc_error`, supply endpoints and a default
namespace, then call `lc_client_open()`. Select local storage with an absolute
`pouch://` endpoint and [typed Pouch settings](pouch-open-settings-api.md).

For an authenticated remote connection, prefer `client_bundle_source` so a
combined PEM bundle can come from a file, memory, descriptor or callback source.
The source remains caller-owned: close it after `lc_client_open()` returns,
whether open succeeds or fails. `client_bundle_path` remains supported. The
returned client is owned and must be closed independently of its sources.

## Allocation tracking

Allocation tracking is **off by default**. To enable it for the process-wide
built-in allocator, call `lc_allocator_tracking_configure(1, &error)` once at
startup, before creating SDK objects or starting concurrent SDK use. Pass `0` to
explicitly keep it off; omitting the call has the same default. Successful
configuration cannot be repeated or changed. Custom allocators never participate
in tracking. Provide malloc/free hooks together; realloc is optional. A full
custom hook set is called directly with the requested sizes and original
pointers. Without a realloc hook, the SDK retains size-only metadata to emulate
resizing through your malloc/free pair.

The setting selects plain libc or tracking callbacks once. Disabled built-in
allocation has no tracking-flag test, header, counter update, lock, or lazy
initialization. When enabled, after closing all handles and cleaning up errors,
ordinary process exit is silent. Unreleased allocations produce a count and byte
total on stderr, for example:

```text
liblockdc allocator: 1 live allocations (37 bytes) at exit
```

Shared-library unload also reports outstanding allocations. This covers the
built-in allocator interfaces, excluding raw facade metadata and allocations
made directly by your application or dependencies; abrupt termination does not
run the report. Tracking uses an aligned header inside each allocation and a
fixed table of counters, with no separate metadata allocations or pointer
registry. Reported bytes count only the requested payload. Each tracked
operation updates counters; include this overhead when measuring
allocation-heavy workloads.

E2E enables this tracker for C tests/examples and Lua consumers, including the
PostgreSQL integration tests. A leak diagnostic fails the test even when its
consumer exits successfully. Dependency allocations made outside the built-in
allocator require the separate Valgrind lifetime checks: these exercise logger
ownership, failed opens, encrypted Pouch, repeated library unload/reload, idle
application threads, and static process shutdown. Close all SDK handles and
finish concurrent SDK calls before unloading the library. Library-owned fallback
loggers and thread runtimes are released before the allocator exit report.

## Streaming lease updates

Pass a file or callback source to `lc_lease_update()` or `lease->update()` to
stream a replacement JSON document. The caller closes the source after the
call returns. A callback signals a read failure by setting `error->code` to a
non-`LC_OK` value and returning zero. Zero with `LC_OK` signals end of stream.

On single-file Pouch, updates on a lease acquired without an explicit
`txn_id` are staged until release. A source read error leaves the committed
body and version intact, including for peers sharing an encrypted store.
While the lease is valid, retry with a new or successfully rewound source.
Release normally to commit a successful update, or set the `rollback` field
of `lc_release_req` to `1` when releasing to discard staged changes.

## Callback snapshots

For callback-style update flows, `lc_acquire_for_update()` acquires the lease,
captures the complete private snapshot in a temporary file, invokes the handler,
closes the snapshot, and always attempts to release the lease before returning.
The lease and snapshot reader are borrowed and valid only during the callback;
the helper owns the final release. Handler success commits staged changes;
handler failure releases with rollback so partial callback updates are not
published. The callback reads a file-backed snapshot after capture completes.
For direct transfer without snapshot staging, use `lc_acquire()` followed by
`lc_lease_get()` with a sink.

Use the [complete callback example](../examples/acquire_for_update.c) for
request initialization, error handling and cleanup. Queue APIs follow the same
handle model: dequeue or subscribe, operate on the returned `lc_message`, then
acknowledge, negatively acknowledge, or close the local handle explicitly.

## ABI and storage compatibility

The SDK uses core ABI **10** (`liblockdc.so.10` or
`liblockdc.10.dylib`) and optional PostgreSQL provider ABI **0**. The transition
from core ABI 9 to 10 occurred in v0.32.0, when `lc_pouch_settings` and the
client, lease, and sink receivers grew. Consumers built against ABI 9 need
to rebuild C applications, Lua native bindings, and the optional provider
against the matching core SDK. See the
[upgrade notes](../CHANGELOG.md#upgrading-a-multifile-pouch-root).
See [Pouch guards](pouch-storage.md#coordinate-application-sessions) for
ownership and contention behavior.

The release build pins three dependencies whose installed CMake packages
can also be supplied by the application. The minimum versions below apply
to `find_package(lockdc CONFIG)`.

| CMake package | Release build | Minimum | Shared ABI |
| --- | --- | --- | --- |
| `pslog` | 0.14.0 | 0.13.0 | 0 |
| `liblql` | 0.6.0 | 0.4.1 | 0 |
| `lonejson` | 0.54.0 | 0.50.0 | 29 |

The lonejson package must provide the `curl`, `oidc` and `openssl` components.
ABI 29 was introduced in lonejson 0.49.0 with `value_visitor_stream_open` on
the runtime receiver. Mapped-record init/reset/cleanup calls return status and
accept an optional error output. Check initialization/reset before using records;
on a cleanup workspace allocation failure, retain the record and retry. When
upgrading from ABI 28, rebuild lonejson consumers and Lua native modules against
the matching SDK. Liblockdc's mapped load/save signatures and lonejson map layouts
remain unchanged. See
[the dependency upgrade notes](../CHANGELOG.md#upgrading-from-030x).

Single-file Pouch imports an eligible multifile root on open under exclusive
ownership. Open also upgrades encrypted v0.32.0 containers to protect their
metadata. Close other clients before upgrading and retain the original
key outside the root. See [upgrading a multifile root](pouch-storage.md#upgrade-a-multifile-root)
and [upgrading an encrypted container](pouch-storage.md#upgrade-a-v0320-encrypted-container).
Shared-library ABI and on-disk format versions are independent. Earlier
source migrations remain documented in the [release notes](../CHANGELOG.md).

## Single-file Pouch archives

Use `lc_client_pouch_backup()` and `lc_client_pouch_restore()` or their client
methods. After cutover, keep using the same `lc_client` and acquire fresh
leases and delivery claims as needed. If you retain durable namespace history,
use `lc_client_new_history_consumer_with_rescan()` to supply the rebuild
callback for merges that invalidate its baseline. See
[backup and restore](pouch-backup.md) for options and recovery behavior.

## Runnable examples

These complete programs include configuration, logging, errors and cleanup:

| Example | Demonstrates |
| --- | --- |
| [Client and lease methods](../examples/client_and_lease_methods.c) | Client credentials, lease acquisition and state updates |
| [Acquire for update](../examples/acquire_for_update.c) | Callback-scoped snapshot and commit/rollback |
| [State stream roundtrip](../examples/state_stream_roundtrip.c) | Explicit byte sources and sinks |
| [Collection journal](../examples/collection_journal.c) | Ordered entries, selection and journal operations |
| [Pouch archive](../examples/pouch_archive.c) | Backup, merge or replacement restore, XA reports, and use of the same client after restore |
| [Outbox producer](../examples/outbox_producer.c) | Transactional messaging with an independent dispatcher |

The [Lua examples](../examples/lua/README.md) use the shipped `lockdc` facade.
Lua consumers run handlers serially on the calling Lua state; they do not expose
the native threaded C callback model to that VM.
