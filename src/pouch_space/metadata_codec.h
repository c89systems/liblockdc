#ifndef POUCH_SPACE_METADATA_CODEC_H
#define POUCH_SPACE_METADATA_CODEC_H

#include "lc_pouch_crypto.h"
#include <sys/uio.h>

#define PS_METADATA_ENVELOPE_BYTES LC_POUCH_METADATA_ENVELOPE_BYTES
#define PS_METADATA_KEY_BYTES 32U

typedef struct ps_metadata_codec ps_metadata_codec;

/* A codec belongs to one serialized reader or writer scope. It borrows no
 * buffers or root key and must not be shared by concurrent calls. */
int ps_metadata_codec_open(const lc_pouch_crypto *,
                           const unsigned char root_identity[16],
                           ps_metadata_codec **, lc_error *);
int ps_metadata_codec_from_key(const unsigned char key[PS_METADATA_KEY_BYTES],
                               ps_metadata_codec **, lc_error *);
void ps_metadata_codec_close(ps_metadata_codec *);

/* Seal bounded caller-owned metadata in place. The AAD binds its logical
 * purpose and identity. Only a successful transform may be published. */
int ps_metadata_seal(ps_metadata_codec *, unsigned char domain, const void *aad,
                     size_t aad_bytes, const struct iovec *parts, size_t count,
                     unsigned char envelope[PS_METADATA_ENVELOPE_BYTES],
                     lc_error *);

/* Open in place. Callers must wait for success before interpreting any
 * plaintext. Authentication failure clears all data parts. */
int ps_metadata_unseal(ps_metadata_codec *, unsigned char domain,
                       const void *aad, size_t aad_bytes,
                       const struct iovec *parts, size_t count,
                       const unsigned char envelope[PS_METADATA_ENVELOPE_BYTES],
                       lc_error *);

#endif
