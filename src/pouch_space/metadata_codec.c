#include "metadata_codec.h"
#include "lc_api_internal.h"
#include "wire.h"
#include <limits.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <string.h>

enum {
  EPOCH_BYTES = 16,
  COUNTER_BYTES = 4,
  NONCE_BYTES = 12,
  TAG_BYTES = 16,
  TAG_OFFSET = EPOCH_BYTES + COUNTER_BYTES,
  EPOCH_RECORDS = 1U << 20
};

typedef struct metadata_cipher {
  EVP_CIPHER_CTX *ctx;
  unsigned char epoch[EPOCH_BYTES];
  uint32_t next;
  int keyed;
} metadata_cipher;

struct ps_metadata_codec {
  metadata_cipher read, write;
  unsigned char key[PS_METADATA_KEY_BYTES];
};

static int failure(lc_error *e, int code, const char *detail) {
  return lc_error_set(e, code, 0, detail, NULL, NULL, "pouch-metadata");
}

int ps_metadata_codec_open(const lc_pouch_crypto *crypto,
                           const unsigned char root_identity[16],
                           ps_metadata_codec **out, lc_error *e) {
  unsigned char key[PS_METADATA_KEY_BYTES];
  int rc;
  if (!out)
    return failure(e, LC_ERR_INVALID, "Pouch metadata codec requires output");
  *out = NULL;
  rc = lc_pouch_crypto_metadata_key(crypto, root_identity, key, e);
  if (rc == LC_OK)
    rc = ps_metadata_codec_from_key(key, out, e);
  OPENSSL_cleanse(key, sizeof(key));
  return rc;
}

int ps_metadata_codec_from_key(const unsigned char key[PS_METADATA_KEY_BYTES],
                               ps_metadata_codec **out, lc_error *e) {
  ps_metadata_codec *codec;
  *out = NULL;
  codec = lc_calloc_with_allocator(NULL, 1, sizeof(*codec));
  if (!codec)
    return failure(e, LC_ERR_NOMEM, "cannot allocate Pouch metadata codec");
  memcpy(codec->key, key, sizeof(codec->key));
  *out = codec;
  return LC_OK;
}

void ps_metadata_codec_close(ps_metadata_codec *codec) {
  if (!codec)
    return;
  EVP_CIPHER_CTX_free(codec->read.ctx);
  EVP_CIPHER_CTX_free(codec->write.ctx);
  OPENSSL_cleanse(codec->key, sizeof(codec->key));
  lc_free_with_allocator(NULL, codec);
}

static int select_epoch(ps_metadata_codec *codec, metadata_cipher *cipher,
                        const unsigned char epoch[EPOCH_BYTES], int write,
                        lc_error *e) {
  unsigned char key[32];
  size_t size = 0;
  int ok;
  if (cipher->keyed && !memcmp(cipher->epoch, epoch, EPOCH_BYTES))
    return LC_OK;
  if (!cipher->ctx)
    cipher->ctx = EVP_CIPHER_CTX_new();
  if (!cipher->ctx)
    return failure(e, LC_ERR_NOMEM, "cannot allocate Pouch metadata cipher");
  cipher->keyed = 0;
  ok = EVP_Q_mac(NULL, "HMAC", NULL, "SHA256", NULL, codec->key,
                 sizeof(codec->key), epoch, EPOCH_BYTES, key, sizeof(key),
                 &size) != NULL &&
       size == sizeof(key) &&
       EVP_CipherInit_ex(cipher->ctx, EVP_aes_256_gcm(), NULL, key, NULL,
                         write) == 1;
  OPENSSL_cleanse(key, sizeof(key));
  if (!ok)
    return failure(e, LC_ERR_TRANSPORT,
                   "cannot initialize Pouch metadata cipher");
  memcpy(cipher->epoch, epoch, EPOCH_BYTES);
  cipher->keyed = 1;
  return LC_OK;
}

static int validate(ps_metadata_codec *codec, const void *aad, size_t aad_bytes,
                    const struct iovec *parts, size_t count,
                    const void *envelope, lc_error *e) {
  size_t i, total = 0;
  if (!codec || !envelope || (!aad && aad_bytes) || aad_bytes > INT_MAX ||
      !parts || !count)
    return failure(e, LC_ERR_INVALID, "invalid Pouch metadata transform");
  for (i = 0; i < count; ++i) {
    if ((!parts[i].iov_base && parts[i].iov_len) ||
        parts[i].iov_len > (size_t)INT_MAX - total)
      return failure(e, LC_ERR_INVALID, "Pouch metadata exceeds cipher bounds");
    total += parts[i].iov_len;
  }
  return LC_OK;
}

static int transform(metadata_cipher *cipher, unsigned char domain,
                     const void *aad, size_t aad_bytes,
                     const struct iovec *parts, size_t count,
                     const unsigned char envelope[PS_METADATA_ENVELOPE_BYTES],
                     unsigned char tag[TAG_BYTES], int write, lc_error *e) {
  unsigned char nonce[NONCE_BYTES] = {0}, associated[128], tail[16];
  EVP_CIPHER_CTX *ctx = cipher->ctx;
  size_t i;
  int n = 0, ok;

  memcpy(nonce + NONCE_BYTES - COUNTER_BYTES, envelope + EPOCH_BYTES,
         COUNTER_BYTES);
  ok = EVP_CipherInit_ex(ctx, NULL, NULL, NULL, nonce, write) == 1;
  if (ok && aad_bytes < sizeof(associated)) {
    associated[0] = domain;
    if (aad_bytes)
      memcpy(associated + 1, aad, aad_bytes);
    ok = EVP_CipherUpdate(ctx, NULL, &n, associated, (int)aad_bytes + 1) == 1;
  } else if (ok) {
    ok = EVP_CipherUpdate(ctx, NULL, &n, &domain, 1) == 1 &&
         EVP_CipherUpdate(ctx, NULL, &n, aad, (int)aad_bytes) == 1;
  }
  for (i = 0; ok && i < count; ++i) {
    if (parts[i].iov_len) {
      ok = EVP_CipherUpdate(ctx, parts[i].iov_base, &n, parts[i].iov_base,
                            (int)parts[i].iov_len) == 1 &&
           (size_t)n == parts[i].iov_len;
    }
  }
  if (!write && ok)
    ok = EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG, TAG_BYTES, tag) == 1;
  if (ok)
    ok = EVP_CipherFinal_ex(ctx, tail, &n) == 1 && n == 0;
  if (write && ok)
    ok = EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_GET_TAG, TAG_BYTES, tag) == 1;
  OPENSSL_cleanse(tail, sizeof(tail));
  if (!ok) {
    for (i = 0; i < count; ++i) {
      if (parts[i].iov_len)
        OPENSSL_cleanse(parts[i].iov_base, parts[i].iov_len);
    }
    return failure(e, write ? LC_ERR_TRANSPORT : LC_ERR_PROTOCOL,
                   write ? "cannot seal Pouch metadata"
                         : "Pouch metadata authentication failed");
  }
  return LC_OK;
}

int ps_metadata_seal(ps_metadata_codec *codec, unsigned char domain,
                     const void *aad, size_t aad_bytes,
                     const struct iovec *parts, size_t count,
                     unsigned char envelope[PS_METADATA_ENVELOPE_BYTES],
                     lc_error *e) {
  metadata_cipher *cipher;
  unsigned char epoch[EPOCH_BYTES];
  int rc = validate(codec, aad, aad_bytes, parts, count, envelope, e);
  if (rc != LC_OK)
    return rc;
  cipher = &codec->write;
  /* An independent writer epoch needs no coordination or durable nonce
   * storage. Reopening after a crash derives a fresh key before sealing. */
  if (!cipher->keyed || cipher->next == EPOCH_RECORDS) {
    do {
      if (RAND_bytes(epoch, sizeof(epoch)) != 1)
        return failure(e, LC_ERR_TRANSPORT,
                       "cannot generate Pouch metadata epoch");
    } while (cipher->keyed && !memcmp(epoch, cipher->epoch, sizeof(epoch)));
    rc = select_epoch(codec, cipher, epoch, 1, e);
    if (rc != LC_OK)
      return rc;
    cipher->next = 0;
  }
  memcpy(envelope, cipher->epoch, EPOCH_BYTES);
  ps_wire_put32(envelope + EPOCH_BYTES, cipher->next++);
  return transform(cipher, domain, aad, aad_bytes, parts, count, envelope,
                   envelope + TAG_OFFSET, 1, e);
}

int ps_metadata_unseal(ps_metadata_codec *codec, unsigned char domain,
                       const void *aad, size_t aad_bytes,
                       const struct iovec *parts, size_t count,
                       const unsigned char envelope[PS_METADATA_ENVELOPE_BYTES],
                       lc_error *e) {
  unsigned char tag[TAG_BYTES];
  int rc = validate(codec, aad, aad_bytes, parts, count, envelope, e);
  if (rc == LC_OK)
    rc = select_epoch(codec, &codec->read, envelope, 0, e);
  if (rc != LC_OK)
    return rc;
  memcpy(tag, envelope + TAG_OFFSET, TAG_BYTES);
  return transform(&codec->read, domain, aad, aad_bytes, parts, count, envelope,
                   tag, 0, e);
}
