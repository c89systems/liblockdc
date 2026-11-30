#ifndef LC_POUCH_RECORD_IO_H
#define LC_POUCH_RECORD_IO_H

#include "lc_pouch_crypto.h"
#include "lc_pouch_record.h"
#include <stdio.h>
#include <sys/uio.h>

typedef struct lc_pouch_record_protection {
  void *context;
  uint64_t owner, stream, incarnation;
  int (*transform)(void *, int write, const unsigned char *, size_t,
                   const struct iovec *, size_t, unsigned char *, lc_error *);
  /* An owner can admit the logical prefix before it is sealed. */
  int (*admit)(void *, const unsigned char *, const void *, const void *,
               lc_error *);
  /* Reserves a pending prefix in an already zeroed private suffix. */
  int (*reserve_pending)(void *, size_t, lc_error *);
} lc_pouch_record_protection;

/* Borrowed canonical-record byte access, not a pathname/filesystem interface.
 * The owner supplies append authority, captured read bounds, publication,
 * durability and lifetime. Methods consume each borrowed part before returning;
 * no body staging is permitted. Patch/rollback touch only private bytes.
 * A failed append/patch can have written a prefix; discard before reuse.
 * Container discard poisons its owner if suffix cleanup is uncertain. The
 * transitional file adapter retains the segmented owner's cleanup policy.
 * A NULL ops table selects hash-only collection validation. */
typedef struct lc_pouch_record_io_ops {
  int (*read)(void *, uint64_t, const struct iovec *, int, lc_error *);
  int (*append)(void *, const struct iovec *, int, lc_error *);
  int (*patch)(void *, uint64_t, const struct iovec *, int, lc_error *);
  int (*tail)(void *, uint64_t *, lc_error *);
  void (*discard)(void *, uint64_t);
  /* Optional protection for the metadata of records owned by this IO. */
  void (*protection)(void *, lc_pouch_record_protection *);
} lc_pouch_record_io_ops;
typedef struct lc_pouch_record_io {
  const lc_pouch_record_io_ops *ops;
  void *context;
} lc_pouch_record_io;

/* A bounded read-ahead view borrows the input and the caller's scratch. The
 * limit is the already captured end of the input. */
typedef struct lc_pouch_record_read_cache {
  lc_pouch_record_io input;
  uint64_t offset, end;
  unsigned char *bytes;
  size_t capacity, used;
} lc_pouch_record_read_cache;
lc_pouch_record_io lc_pouch_record_read_ahead(lc_pouch_record_read_cache *,
                                              lc_pouch_record_io, uint64_t end,
                                              void *, size_t);
int lc_pouch_record_io_protection(lc_pouch_record_io,
                                  lc_pouch_record_protection *);
/* Check the canonical metadata prefix against its byte owner's policy.
 * Structural collection records have their own format and bypass this check. */
int lc_pouch_record_check_protection(lc_pouch_record_io,
                                     const lc_pouch_record_header *,
                                     lc_pouch_record_protection *, lc_error *);
/* Bound the extra wire bytes on a record with a key or metadata. The legacy
 * shape of an empty prefix remains unchanged. */
size_t lc_pouch_record_metadata_extra(lc_pouch_record_io);
/* Bind a canonical header to the logical stream incarnation and byte offset. */
int lc_pouch_record_metadata_transform(const lc_pouch_record_protection *,
                                       int write, uint64_t,
                                       const unsigned char *,
                                       const struct iovec *, size_t,
                                       unsigned char *, lc_error *);
int lc_pouch_record_metadata_open(lc_pouch_record_io, uint64_t,
                                  const unsigned char *, const struct iovec *,
                                  size_t, unsigned char *, lc_error *);

/* Transitional native adapter for existing segmented Pouch owners. Borrows fd;
 * append uses its cursor, patch may move it, tail restores it to EOF. Discard
 * retains the existing owner's best-effort truncate semantics. fd==-1 returns
 * hash-only access. No descriptor or callback context allocation is required.
 */
lc_pouch_record_io lc_pouch_record_file_io(int fd);
/* Read-only borrowed stdio access preserves the segmented replay owner's
 * existing readahead. Reads leave its cursor immediately after the bytes. */
lc_pouch_record_io lc_pouch_record_stdio_io(FILE *);
int lc_pouch_record_io_read(lc_pouch_record_io, uint64_t, const struct iovec *,
                            int, lc_error *);
int lc_pouch_record_io_append(lc_pouch_record_io, const struct iovec *, int,
                              lc_error *);
int lc_pouch_record_io_patch(lc_pouch_record_io, uint64_t, const struct iovec *,
                             int, lc_error *);
int lc_pouch_record_io_tail(lc_pouch_record_io, uint64_t *, lc_error *);
/* Resettable borrowed encoded range for codec input. A bounded caller-owned
 * prefix may alias later output scratch: after consuming it, reset rereads
 * canonical bytes. Neither a body buffer nor a storage-lifetime owner. */
typedef struct lc_pouch_record_span {
  lc_source source;
  lc_pouch_record_io input;
  const unsigned char *prefix;
  size_t prefix_size, prefix_used;
  uint64_t start, offset, length;
} lc_pouch_record_span;
int lc_pouch_record_span_bind(lc_pouch_record_span *, lc_pouch_record_io,
                              uint64_t, uint64_t, const void *, size_t,
                              lc_error *);
int lc_pouch_record_write_prefix(lc_pouch_record_io, unsigned char,
                                 const void *, size_t, const void *, size_t,
                                 uint64_t, unsigned long, unsigned long,
                                 lc_error *);
/* Rewrites key/metadata first, then clears PENDING by writing the final header
 * last. Does not publish a container tail or synchronize storage. */
int lc_pouch_record_finalize(lc_pouch_record_io, uint64_t, unsigned char,
                             const void *, size_t, const void *, size_t,
                             uint64_t, unsigned long, lc_error *);

#endif
