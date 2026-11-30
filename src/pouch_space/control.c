#include "control.h"
#include "revision.h"
#include "space_internal.h"
#include "wire.h"
#include <zlib.h>

enum {
  COLLECTION_HEAD_DOMAIN = 5,
  HEAD_PROTECTED_BYTES = LC_COLLECTION_HEAD_BYTES - PS_METADATA_ENVELOPE_BYTES
};

static int protect_head(ps_space *space, uint64_t collection, const ps_ref *ref,
                        unsigned char *bytes, int write, lc_error *e) {
  ps_metadata_codec *codec = NULL;
  struct iovec part;
  unsigned char binding[16];
  int rc = ps_internal_metadata_borrow(space, &codec, e);
  if (rc != LC_OK)
    return rc;
  ps_wire_put64(binding, collection);
  ps_wire_put64(binding + 8, ref->incarnation);
  part.iov_base = bytes;
  part.iov_len = HEAD_PROTECTED_BYTES;
  if (write)
    rc = ps_metadata_seal(codec, COLLECTION_HEAD_DOMAIN, binding,
                          sizeof(binding), &part, 1,
                          bytes + HEAD_PROTECTED_BYTES, e);
  else {
    rc = ps_metadata_unseal(codec, COLLECTION_HEAD_DOMAIN, binding,
                            sizeof(binding), &part, 1,
                            bytes + HEAD_PROTECTED_BYTES, e);
    if (rc == LC_OK) {
      memset(bytes + HEAD_PROTECTED_BYTES, 0, PS_METADATA_ENVELOPE_BYTES);
      ps_wire_put32(bytes + LC_COLLECTION_HEAD_BYTES - 4,
                    (uint32_t)crc32(0L, bytes, LC_COLLECTION_HEAD_BYTES - 4));
    }
  }
  ps_internal_metadata_return(space, codec);
  return rc;
}

static ps_key head_key(uint64_t collection) {
  ps_key key;
  key.owner = collection;
  key.key = 1;
  key.kind = PS_CONTROL;
  return key;
}
static int invalid(lc_error *error) {
  return lc_error_set(error, LC_ERR_INVALID, 0L,
                      "container collection head requires an owner and value",
                      NULL, NULL, "pouch");
}
int ps_collection_head_store(ps_space *space, uint64_t collection,
                             const lc_collection_disk_head *head, ps_ref *ref,
                             lc_error *error) {
  unsigned char bytes[LC_COLLECTION_HEAD_BYTES];
  ps_writer *writer = NULL;
  ps_ref private_ref;
  uint64_t pending;
  int rc;
  if (!space || !collection || !head)
    return invalid(error);
  rc = lc_collection_head_encode(head, bytes, error);
  if (rc == LC_OK)
    rc = ps_begin(space, NULL, head_key(collection), &writer, error);
  if (rc == LC_OK && space->sealed_metadata) {
    rc = ps_revision_writer_info(writer, &private_ref, &pending, error);
    if (rc == LC_OK)
      rc = protect_head(space, collection, &private_ref, bytes, 1, error);
  }
  if (rc == LC_OK)
    rc = ps_write(writer, bytes, sizeof(bytes), error);
  if (rc == LC_OK)
    rc = ps_publish(writer, ref, error);
  ps_writer_close(writer);
  return rc;
}
static int head_read(ps_space *space, uint64_t collection, const ps_ref *ref,
                     ps_ref *selected, lc_collection_disk_head *head,
                     lc_error *error) {
  unsigned char bytes[LC_COLLECTION_HEAD_BYTES];
  ps_reader *reader = NULL;
  ps_ref private_ref;
  size_t got;
  int rc;
  if (!space || !collection || !head)
    return invalid(error);
  rc = ps_read_open(space, head_key(collection), ref, &reader, error);
  if (rc == LC_OK && ps_read_size(reader) != sizeof(bytes))
    rc = lc_error_set(error, LC_ERR_PROTOCOL, 0L,
                      "container collection head has invalid size", NULL,
                      "collection_corrupt", "pouch");
  if (rc == LC_OK)
    rc = ps_read(reader, bytes, sizeof(bytes), &got, error);
  if (rc == LC_OK && got != sizeof(bytes))
    rc = lc_error_set(error, LC_ERR_PROTOCOL, 0L,
                      "container collection head is truncated", NULL,
                      "collection_corrupt", "pouch");
  if (rc == LC_OK && space->sealed_metadata) {
    ps_read_reference(reader, &private_ref);
    rc = protect_head(space, collection, &private_ref, bytes, 0, error);
  }
  if (rc == LC_OK)
    rc = lc_collection_head_decode(bytes, head, error);
  if (rc == LC_OK && selected)
    ps_read_reference(reader, selected);
  ps_reader_close(reader);
  return rc;
}
int ps_collection_head_load(ps_space *space, uint64_t collection,
                            const ps_ref *ref, lc_collection_disk_head *head,
                            lc_error *error) {
  return head_read(space, collection, ref, NULL, head, error);
}
int ps_collection_head_select(ps_space *space, uint64_t collection, ps_ref *ref,
                              lc_collection_disk_head *head, lc_error *e) {
  return head_read(space, collection, NULL, ref, head, e);
}
int ps_collection_head_load_cached(ps_space *space, uint64_t collection,
                                   ps_collection_head_cache *cache,
                                   lc_collection_disk_head *head, lc_error *e) {
  ps_coordination_guard *guard;
  ps_ref selected;
  uint64_t prefix, incarnation = 0;
  int rc = LC_OK, current;
  if (!space || !collection || !cache || !head)
    return invalid(e);
  pthread_mutex_lock(&space->mutex);
  if (cache->incarnation) {
    rc = ps_internal_observe_begin(space, &guard, e);
    if (rc == LC_OK) {
      prefix = __atomic_load_n(&space->durable_sequence, __ATOMIC_ACQUIRE);
      rc = ps_internal_fixed_value(space, head_key(collection), prefix, NULL,
                                   LC_COLLECTION_HEAD_BYTES, cache->incarnation,
                                   &incarnation, &current, NULL, e);
    }
    rc = ps_internal_capture_end(space, guard, rc, e);
    if (rc == LC_OK && incarnation)
      *head = cache->head;
  }
  pthread_mutex_unlock(&space->mutex);
  if (rc != LC_OK || incarnation)
    return rc;
  /* The regular reader preserves the prior durable selection while a
   * replacement is pending. The cached value is always a decoded snapshot. */
  rc = head_read(space, collection, NULL, &selected, head, e);
  if (rc == LC_OK) {
    pthread_mutex_lock(&space->mutex);
    cache->head = *head;
    cache->incarnation = selected.incarnation;
    pthread_mutex_unlock(&space->mutex);
  }
  return rc;
}
