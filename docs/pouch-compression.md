# Pouch compression and conversion

Set `lc_pouch_settings.compression` in C or `pouch.compression` in Lua to
`"zlib"` or `"none"`. A new root defaults to `"none"`. Omit the setting to
inherit the mode of an existing root. C also accepts the endpoint query and the
older dedicated client field. See [settings precedence](pouch-open-settings-api.md#resolution-rules).

Pouch compresses body data before encryption. Conversion preserves the root's
encryption mode and requires its existing key. It preserves state bytes,
logical identities, collection positions, retry receipts and retention metadata.

## Change the mode of a single-file root

Close the root's active clients. Open it with the desired mode and exclusive
ownership, which is the ordinary `pouch://` default. Open performs the
conversion synchronously before returning the client. A conflicting exclusive
open returns a busy error. With shared-mode settings, Pouch first tries an
exclusive conversion. If another owner prevents a new conversion, opening in
shared mode can succeed using the stored mode.

Registered namespace history consumers pin history. Unregister them before
requesting a new codec conversion. A pinned conversion returns `LC_ERR_PENDING`
with `pouch_history_pinned`. This restriction is for changing the compression
mode of an existing container. Legacy migration preserves registered history.

## Space and recovery

The container records conversion progress inside the root and rewrites canonical
records through the streaming decoder and encoder. Live data and required
workspace coexist while a replacement is prepared. Allow headroom for the
working data, indexes and any growth needed by the target encoding. Conversion
keeps the same container and key file.

A later exclusive open resumes interrupted conversion even if it omits the
compression setting. Shared admission requires successful recovery of a pending
conversion. Correct I/O, capacity or key problems before retrying. The root's
stored mode advances after the replacement work is complete.

A `pouch://` open of a legacy directory follows the
[migration contract](pouch-storage.md#upgrade-a-multifile-root). The
`pouch+multifile://` receiver uses the
[legacy directory conversion protocol](https://github.com/c89systems/liblockdc/blob/trunk/docs/archive/pouch-multifile-compression.md).
