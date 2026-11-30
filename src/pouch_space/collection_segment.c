#include "collection_segment.h"
#include "lc_api_internal.h"
#include "lc_pouch_internal.h"
#include "record_io.h"
#include "wire.h"
#include <pthread.h>
#include <string.h>

struct ps_collection_segment {
  ps_space *space;
  ps_space *metadata_space;
  ps_key key;
  uint64_t incarnation;
  ps_owned_head *head;
  pthread_mutex_t mutex;
  ps_owned_mapping *runs;
  unsigned char *zero;
  size_t count, room;
  uint64_t tail, capacity, preferred;
  unsigned long references;
  int sealed, recovering, shared, editing, suffix_checked;
};

static int cs_error(lc_error *e, int code, const char *message) {
  return lc_error_set(e, code, 0L, message, NULL,
                      code == LC_ERR_PROTOCOL ? "collection_corrupt" : NULL,
                      "pouch");
}

static int cs_room(ps_collection_segment *s, lc_error *e) {
  size_t room;
  ps_owned_mapping *runs;
  if (s->count < s->room)
    return LC_OK;
  room = s->room ? s->room * 2U : 4U;
  if (room < s->room || room > (size_t)-1 / sizeof(*runs))
    return cs_error(e, LC_ERR_NOMEM, "collection range directory is too large");
  runs = lc_realloc_with_allocator(NULL, s->runs, room * sizeof(*runs));
  if (!runs)
    return cs_error(e, LC_ERR_NOMEM,
                    "cannot allocate collection range directory");
  s->runs = runs;
  s->room = room;
  return LC_OK;
}

static void cs_note_grant(ps_collection_segment *s, uint64_t capacity) {
  uint64_t bytes = (capacity + PS_RUN_HEADER) * 4U;
  if (bytes > PS_MIB)
    bytes = PS_MIB;
  if (s->preferred < bytes)
    s->preferred = bytes;
}
static void cs_add(ps_collection_segment *s, ps_owned_run *run) {
  ps_owned_mapping *mapping = &s->runs[s->count++];
  mapping->handle = run;
  mapping->base = ps_owned_run_base(run);
  mapping->capacity = ps_owned_run_capacity(run);
  if (s->capacity < mapping->base + mapping->capacity)
    s->capacity = mapping->base + mapping->capacity;
  cs_note_grant(s, mapping->capacity);
}

/* Copy immutable mapping facts while briefly holding the directory mutex.
 * The owner pin keeps each run alive after vector growth and during I/O. */
static int cs_mapping(ps_collection_segment *s, uint64_t at,
                      ps_owned_mapping *run, lc_error *e) {
  size_t lo = 0U, hi, mid;
  pthread_mutex_lock(&s->mutex);
  hi = s->count;
  while (lo < hi) {
    mid = lo + (hi - lo) / 2U;
    if (s->runs[mid].base + s->runs[mid].capacity <= at)
      lo = mid + 1U;
    else
      hi = mid;
  }
  if (lo == s->count || at < s->runs[lo].base) {
    pthread_mutex_unlock(&s->mutex);
    return cs_error(e, LC_ERR_PROTOCOL,
                    "collection canonical range has no physical owner");
  }
  *run = s->runs[lo];
  pthread_mutex_unlock(&s->mutex);
  return LC_OK;
}

enum cs_access { CS_READ, CS_WRITE, CS_SUFFIX_WRITE };

static int cs_transfer(ps_collection_segment *s, uint64_t at, void *bytes,
                       size_t n, enum cs_access access, lc_error *e) {
  ps_owned_mapping run = {0};
  unsigned char *p = bytes;
  size_t take;
  int rc;
  while (n) {
    rc = cs_mapping(s, at, &run, e);
    if (rc != LC_OK)
      return rc;
    take = run.capacity - (at - run.base) < (uint64_t)n
               ? (size_t)(run.capacity - (at - run.base))
               : n;
    if (access == CS_READ)
      rc = ps_owned_read(run.handle, at - run.base, p, take, e);
    else if (access == CS_SUFFIX_WRITE)
      rc =
          ps_owned_write_suffix(s->head, run.handle, at - run.base, p, take, e);
    else
      rc = ps_owned_write(run.handle, at - run.base, p, take, e);
    if (rc != LC_OK)
      return rc;
    at += take;
    p += take;
    n -= take;
  }
  return LC_OK;
}

static int cs_write_parts(ps_collection_segment *s, uint64_t at,
                          const struct iovec *parts, int count, uint64_t bytes,
                          enum cs_access access, lc_error *e) {
  unsigned char prefix[1024];
  int i, rc = LC_OK;
  /* Keep one small prefix together. The caller still writes a finalized
   * header separately, and large vectors keep their bounded direct writes. */
  if (count > 1 && bytes <= sizeof(prefix)) {
    size_t used = 0;
    for (i = 0; i < count; ++i) {
      if (!parts[i].iov_len)
        continue;
      memcpy(prefix + used, parts[i].iov_base, parts[i].iov_len);
      used += parts[i].iov_len;
    }
    return cs_transfer(s, at, prefix, used, access, e);
  }
  for (i = 0; i < count && rc == LC_OK; ++i) {
    rc = cs_transfer(s, at, parts[i].iov_base, parts[i].iov_len, access, e);
    at += parts[i].iov_len;
  }
  return rc;
}

/* Called with allocation/append authority; private payload writes do not
 * hold this mutex while performing physical I/O. */
static int cs_grant(ps_collection_segment *s, uint64_t end, lc_error *e) {
  ps_owned_run *run;
  int found, rc;
  while (s->capacity < end) {
    rc = cs_room(s, e);
    if (rc != LC_OK)
      return rc;
    run = NULL;
    rc = ps_owned_grant(s->head, NULL, s->capacity, s->preferred, &run, &found,
                        e);
    if (rc != LC_OK)
      return rc;
    if (!found || !run)
      return cs_error(e, LC_ERR_PROTOCOL,
                      "collection reservation returned no owned range");
    cs_add(s, run);
  }
  return LC_OK;
}

static int cs_clear(ps_collection_segment *s, uint64_t start, uint64_t end,
                    lc_error *e) {
  size_t i;
  uint64_t from, through;
  int rc = LC_OK;
  for (i = 0U; i < s->count && rc == LC_OK; ++i) {
    ps_owned_mapping *r = &s->runs[i];
    if (end <= r->base || start >= r->base + r->capacity)
      continue;
    from = start > r->base ? start - r->base : 0U;
    through = end < r->base + r->capacity ? end - r->base : r->capacity;
    rc = ps_owned_clear(r->handle, from, through - from, s->zero, e);
  }
  return rc;
}

/* Exclusive recovery owns the entire segment. Inspect the rejected suffix
 * before turning an already-clean range into a write and a durability fence. */
static int cs_suffix_dirty(ps_collection_segment *s, uint64_t at, int *dirty,
                           lc_error *e) {
  static const unsigned char zero[PS_CHUNK] = {0};
  int rc;
  size_t take;
  *dirty = 0;
  while (at < s->capacity) {
    take = s->capacity - at < sizeof(zero) ? (size_t)(s->capacity - at)
                                           : sizeof(zero);
    rc = cs_transfer(s, at, s->zero, take, CS_READ, e);
    if (rc != LC_OK)
      return rc;
    if (memcmp(s->zero, zero, take)) {
      *dirty = 1;
      break;
    }
    at += take;
  }
  return LC_OK;
}

static int cs_read(void *context, uint64_t at, const struct iovec *parts,
                   int count, lc_error *e) {
  ps_collection_segment *s = context;
  uint64_t limit, end = at;
  unsigned char bytes[2048];
  size_t copied;
  int i, rc = LC_OK;
  pthread_mutex_lock(&s->mutex);
  limit = s->recovering ? s->capacity : s->tail;
  pthread_mutex_unlock(&s->mutex);
  for (i = 0; i < count; ++i) {
    if (end > limit || (uint64_t)parts[i].iov_len > limit - end)
      return cs_error(e, LC_ERR_PROTOCOL,
                      "collection read exceeds its captured canonical range");
    end += parts[i].iov_len;
  }
  /* Small metadata/body pairs normally fit in one physical read. Larger
   * payload vectors still go directly to the caller's buffers. */
  if (count > 1 && end - at <= sizeof(bytes)) {
    rc = cs_transfer(s, at, bytes, (size_t)(end - at), CS_READ, e);
    copied = 0;
    for (i = 0; rc == LC_OK && i < count; ++i) {
      if (parts[i].iov_len)
        memcpy(parts[i].iov_base, bytes + copied, parts[i].iov_len);
      copied += parts[i].iov_len;
    }
    return rc;
  }
  for (i = 0; i < count && rc == LC_OK; ++i) {
    rc = cs_transfer(s, at, parts[i].iov_base, parts[i].iov_len, CS_READ, e);
    at += parts[i].iov_len;
  }
  return rc;
}

static int cs_patch_at(ps_collection_segment *s, uint64_t at,
                       const struct iovec *parts, int count,
                       enum cs_access access, lc_error *e) {
  uint64_t limit, end = at;
  int i;
  pthread_mutex_lock(&s->mutex);
  limit = s->tail;
  pthread_mutex_unlock(&s->mutex);
  for (i = 0; i < count; ++i) {
    if (end > limit || (uint64_t)parts[i].iov_len > limit - end)
      return cs_error(e, LC_ERR_INVALID,
                      "collection patch exceeds its private canonical range");
    end += parts[i].iov_len;
  }
  return cs_write_parts(s, at, parts, count, end - at, access, e);
}

static int cs_patch(void *context, uint64_t at, const struct iovec *parts,
                    int count, lc_error *e) {
  return cs_patch_at(context, at, parts, count, CS_WRITE, e);
}

static int cs_retention_patch(void *context, uint64_t at,
                              const struct iovec *parts, int count,
                              lc_error *e) {
  return cs_patch_at(context, at, parts, count, CS_SUFFIX_WRITE, e);
}

static int cs_tail(void *context, uint64_t *tail, lc_error *e) {
  ps_collection_segment *s = context;
  (void)e;
  pthread_mutex_lock(&s->mutex);
  *tail = s->tail;
  pthread_mutex_unlock(&s->mutex);
  return LC_OK;
}

static int cs_append_at_tail(ps_collection_segment *s,
                             const struct iovec *parts, int count,
                             enum cs_access access, int reserve_only,
                             lc_error *e) {
  uint64_t end, at;
  int i, rc;
  pthread_mutex_lock(&s->mutex);
  at = end = s->tail;
  for (i = 0; i < count; ++i) {
    if ((uint64_t)parts[i].iov_len > (uint64_t)LC_I64_MAX - end) {
      pthread_mutex_unlock(&s->mutex);
      return cs_error(e, LC_ERR_INVALID,
                      "collection canonical segment exceeds its offset range");
    }
    end += parts[i].iov_len;
  }
  rc = s->sealed ? cs_error(e, LC_ERR_INVALID,
                            "cannot append to a sealed collection segment")
                 : LC_OK;
  if (rc == LC_OK && s->shared && !s->editing) {
    rc = ps_owned_mark_edit(s->head, e);
    s->editing = rc == LC_OK;
  }
  if (end > s->capacity)
    access = CS_WRITE;
  if (rc == LC_OK)
    rc = cs_grant(s, end, e);
  if (rc == LC_OK)
    s->tail = end;
  pthread_mutex_unlock(&s->mutex);
  /* Logical append authority excludes other appenders. Mapping capture and
   * private range writes remain independent of this bounded metadata append. */
  return rc == LC_OK && !reserve_only
             ? cs_write_parts(s, at, parts, count, end - at, access, e)
             : rc;
}

static int cs_append(void *context, const struct iovec *parts, int count,
                     lc_error *e) {
  return cs_append_at_tail(context, parts, count, CS_WRITE, 0, e);
}

static int cs_retention_append(void *context, const struct iovec *parts,
                               int count, lc_error *e) {
  return cs_append_at_tail(context, parts, count, CS_SUFFIX_WRITE, 0, e);
}

static int cs_reserve_pending(void *context, size_t bytes, lc_error *e) {
  struct iovec span;
  span.iov_base = NULL;
  span.iov_len = bytes;
  return cs_append_at_tail(context, &span, 1, CS_WRITE, 1, e);
}

static void cs_discard(void *context, uint64_t at) {
  lc_error e;
  lc_error_init(&e);
  (void)ps_collection_segment_truncate(context, at, &e);
  lc_error_cleanup(&e);
}

static void cs_protection(void *context, lc_pouch_record_protection *out) {
  ps_collection_segment *segment = context;
  ps_record_stream_protection(segment->metadata_space, segment->key,
                              segment->incarnation, out);
}
static void cs_write_protection(void *context,
                                lc_pouch_record_protection *out) {
  ps_collection_segment *segment = context;
  cs_protection(context, out);
  /* The exclusive owner's discarded suffix is cleared before reuse. Leave
   * the header absent until finalization writes the authenticated record. */
  if (out->transform && !segment->shared)
    out->reserve_pending = cs_reserve_pending;
}
void ps_collection_segment_metadata_scope(ps_collection_segment *segment,
                                          ps_space *space) {
  segment->metadata_space = space;
}
static int identity_transform(lc_pouch_record_protection *protection,
                              uint64_t owner, unsigned char *bytes, int write,
                              lc_error *e) {
  unsigned char binding[16] = "LCPSNAME";
  struct iovec part;
  ps_wire_put64(binding + 8, owner);
  part.iov_base = bytes;
  part.iov_len = LC_COLLECTION_CATALOG_BYTES;
  return protection->transform(protection->context, write, binding,
                               sizeof(binding), &part, 1,
                               bytes + LC_COLLECTION_CATALOG_BYTES, e);
}

int ps_collection_identity_write(ps_collection_segment *segment, uint64_t owner,
                                 const char *id, const char *name,
                                 lc_error *e) {
  unsigned char
      bytes[LC_COLLECTION_CATALOG_BYTES + LC_POUCH_METADATA_ENVELOPE_BYTES];
  struct iovec part;
  lc_pouch_record_io io = ps_collection_segment_io(segment);
  lc_pouch_record_protection protection;
  int sealed = lc_pouch_record_io_protection(io, &protection);
  int rc = lc_collection_catalog_encode(id, name, bytes, e);
  if (rc == LC_OK && sealed)
    rc = identity_transform(&protection, owner, bytes, 1, e);
  part.iov_base = bytes;
  part.iov_len = sealed ? sizeof(bytes) : LC_COLLECTION_CATALOG_BYTES;
  if (rc == LC_OK)
    rc = lc_pouch_record_io_append(io, &part, 1, e);
  return rc;
}

int ps_collection_identity_read(ps_collection_segment *segment, uint64_t owner,
                                char *id, char *name, lc_error *e) {
  unsigned char
      bytes[LC_COLLECTION_CATALOG_BYTES + LC_POUCH_METADATA_ENVELOPE_BYTES];
  struct iovec part;
  lc_pouch_record_io io = ps_collection_segment_io(segment);
  lc_pouch_record_protection protection;
  int sealed = lc_pouch_record_io_protection(io, &protection);
  uint64_t tail;
  int rc = lc_pouch_record_io_tail(io, &tail, e);
  part.iov_base = bytes;
  part.iov_len = sealed ? sizeof(bytes) : LC_COLLECTION_CATALOG_BYTES;
  if (rc == LC_OK && tail != part.iov_len)
    rc = cs_error(e, LC_ERR_PROTOCOL,
                  "collection catalog identity is incomplete");
  if (rc == LC_OK)
    rc = lc_pouch_record_io_read(io, 0, &part, 1, e);
  if (rc == LC_OK && sealed)
    rc = identity_transform(&protection, owner, bytes, 0, e);
  if (rc == LC_OK)
    rc = lc_collection_catalog_decode(bytes, id, name, e);
  return rc;
}
static const lc_pouch_record_io_ops cs_ops = {
    cs_read, cs_append, cs_patch, cs_tail, cs_discard, cs_write_protection};
static const lc_pouch_record_io_ops cs_retention_ops = {
    NULL,    cs_retention_append, cs_retention_patch,
    cs_tail, cs_discard,          cs_protection};
static const lc_pouch_record_io_ops cs_view_ops = {
    cs_read, NULL, NULL, cs_tail, NULL, cs_protection};

lc_pouch_record_io ps_collection_segment_io(ps_collection_segment *s) {
  lc_pouch_record_io io;
  io.ops = s ? (s->head ? &cs_ops : &cs_view_ops) : NULL;
  io.context = s;
  return io;
}

static int cs_new(ps_space *space, ps_key key, int writable,
                  ps_collection_segment **out, lc_error *e) {
  ps_collection_segment *s;
  s = lc_calloc_with_allocator(NULL, 1U, sizeof(*s));
  if (!s)
    return cs_error(e, LC_ERR_NOMEM, "cannot allocate collection segment");
  if (writable)
    s->zero = lc_calloc_with_allocator(NULL, 1U, PS_CHUNK);
  if (writable && !s->zero) {
    lc_free_with_allocator(NULL, s->zero);
    lc_free_with_allocator(NULL, s);
    return cs_error(e, LC_ERR_NOMEM,
                    "cannot allocate collection recovery scratch");
  }
  if (pthread_mutex_init(&s->mutex, NULL) != 0) {
    lc_free_with_allocator(NULL, s->zero);
    lc_free_with_allocator(NULL, s);
    return cs_error(e, LC_ERR_TRANSPORT,
                    "cannot initialize collection canonical owner");
  }
  s->preferred = PS_PAGE;
  s->space = space;
  s->key = key;
  s->metadata_space = space;
  s->shared = ps_coordination_shared(ps_space_coordination(space));
  s->references = 1UL;
  *out = s;
  return LC_OK;
}

static int cs_install_mappings(ps_collection_segment *s,
                               const ps_owned_status *status,
                               ps_owned_mapping *captured, size_t count,
                               lc_error *e) {
  uint64_t capacity = 0;
  size_t i;
  int rc = LC_OK;
  for (i = 0U; rc == LC_OK && i < count; ++i) {
    const ps_owned_mapping *mapping = &captured[i];
    if ((!status->sealed && mapping->base != capacity) ||
        mapping->base < capacity || mapping->base > status->capacity ||
        mapping->capacity > status->capacity - mapping->base)
      rc = cs_error(e, LC_ERR_PROTOCOL,
                    "collection segment has an invalid owned range");
    else {
      capacity = mapping->base + mapping->capacity;
      cs_note_grant(s, mapping->capacity);
    }
  }
  if (rc == LC_OK && ((!status->sealed && capacity != status->capacity) ||
                      count != status->runs))
    rc = cs_error(e, LC_ERR_PROTOCOL,
                  "collection owned range directory is inconsistent");
  if (rc == LC_OK) {
    s->runs = captured;
    s->count = s->room = count;
    s->capacity = status->capacity;
    s->tail = status->tail;
    s->incarnation = status->ref.incarnation;
    s->sealed = status->sealed;
  } else
    ps_owned_runs_close(captured, count);
  return rc;
}
static int cs_load(ps_collection_segment *s, ps_key key, const ps_ref *ref,
                   ps_owned_status *status, lc_error *e) {
  ps_owned_mapping *captured;
  size_t count;
  int rc = s->head ? ps_owned_runs_capture_status(s->head, status, &captured,
                                                  &count, e)
                   : ps_owned_runs_key_status(s->space, key, ref, status,
                                              &captured, &count, e);
  return rc == LC_OK ? cs_install_mappings(s, status, captured, count, e) : rc;
}

static int cs_recover(ps_collection_segment *s, const ps_owned_status *status,
                      ps_collection_segment_recover_fn recover, void *context,
                      lc_error *e) {
  uint64_t accepted = status->tail;
  lc_pouch_record_read_cache cache;
  lc_pouch_record_io input;
  int rc, dirty = s->shared;
  pthread_mutex_lock(&s->mutex);
  s->recovering = 1;
  pthread_mutex_unlock(&s->mutex);
  input = lc_pouch_record_read_ahead(&cache, ps_collection_segment_io(s),
                                     status->capacity, s->zero, PS_CHUNK);
  rc = recover(input, status->tail, status->capacity, &accepted, context, e);
  pthread_mutex_lock(&s->mutex);
  s->recovering = 0;
  pthread_mutex_unlock(&s->mutex);
  if (rc == LC_OK && (accepted < status->tail || accepted > status->capacity))
    rc = cs_error(e, LC_ERR_PROTOCOL,
                  "collection recovery returned an invalid boundary");
  if (rc == LC_OK && !s->shared)
    rc = cs_suffix_dirty(s, accepted, &dirty, e);
  if (rc == LC_OK && dirty && accepted < status->capacity)
    rc = cs_clear(s, accepted, status->capacity, e);
  if (rc == LC_OK)
    rc = dirty ? ps_owned_recovered(s->head, accepted, e)
               : ps_owned_restore_tail(s->head, accepted,
                                       accepted > status->tail, 0, e);
  if (rc == LC_OK && s->shared)
    rc = ps_owned_commit_canonical(s->head, accepted, PS_COMMIT_DEFER_SYNC,
                                   NULL, NULL, e);
  if (rc == LC_OK) {
    pthread_mutex_lock(&s->mutex);
    s->tail = accepted;
    s->suffix_checked = !dirty;
    pthread_mutex_unlock(&s->mutex);
  }
  return rc;
}

int ps_collection_segment_open(ps_space *space, ps_key key, int create,
                               const ps_ref *expected,
                               ps_collection_segment_recover_fn recover,
                               void *context, ps_collection_segment **out,
                               lc_error *e) {
  ps_collection_segment *s = NULL;
  ps_owned_status status;
  ps_owned_initial capture;
  int rc, capture_head;
  if (out)
    *out = NULL;
  if (!space || !out)
    return cs_error(e, LC_ERR_INVALID,
                    "collection canonical owner requires a space and output");
  rc = cs_new(space, key, 1, &s, e);
  capture_head = rc == LC_OK && s->shared && (create || expected);
  if (rc == LC_OK && !create && !expected)
    rc = ps_owned_open_prepared(space, key, &s->head, &status, e);
  else if (capture_head)
    rc = ps_owned_open_guarded(space, NULL, key, create, expected, &s->head,
                               &status, &capture, e);
  else if (rc == LC_OK)
    rc =
        ps_owned_open(space, NULL, key, create, expected, &s->head, &status, e);
  if (rc == LC_OK && capture_head)
    rc = cs_install_mappings(s, &status, capture.runs, capture.count, e);
  else if (rc == LC_OK)
    rc = cs_load(s, key, expected, &status, e);
  if (rc == LC_OK && s->shared && recover && status.sealed)
    rc = cs_error(e, LC_ERR_PROTOCOL, "selected collection writer is sealed");
  /* Admission follows the live cohort across checkpoints. An edit revokes
   * it before writing canonical bytes, and a cold cohort discards it. */
  if (rc == LC_OK && !create && !status.sealed && recover &&
      (!s->shared || (status.capacity && !status.admitted)))
    rc = cs_recover(s, &status, recover, context, e);
  if (rc != LC_OK) {
    ps_collection_segment_close(s);
    return rc;
  }
  *out = s;
  return LC_OK;
}

int ps_collection_segment_view(ps_space *space, ps_key key, const ps_ref *ref,
                               ps_collection_segment **out, lc_error *e) {
  ps_collection_segment *view = NULL;
  ps_owned_status status;
  int rc = cs_new(space, key, 0, &view, e);
  if (rc == LC_OK)
    rc = cs_load(view, key, ref, &status, e);
  if (rc != LC_OK) {
    ps_collection_segment_close(view);
    return rc;
  }
  *out = view;
  return LC_OK;
}

void ps_collection_segment_retain(ps_collection_segment *s) {
  if (s)
    (void)__atomic_add_fetch(&s->references, 1UL, __ATOMIC_RELAXED);
}

void ps_collection_segment_close(ps_collection_segment *s) {
  if (!s || __atomic_sub_fetch(&s->references, 1UL, __ATOMIC_ACQ_REL))
    return;
  ps_owned_runs_close(s->runs, s->count);
  ps_owned_close(s->head);
  pthread_mutex_destroy(&s->mutex);
  lc_free_with_allocator(NULL, s->zero);
  lc_free_with_allocator(NULL, s);
}

int ps_collection_segment_status(ps_collection_segment *s,
                                 ps_owned_status *status, uint64_t *tail,
                                 lc_error *e) {
  int rc = s->shared ? ps_owned_status_capture(s->head, status, e)
                     : ps_owned_status_get(s->head, status, e);
  if (rc == LC_OK && tail)
    rc = cs_tail(s, tail, e);
  return rc;
}

int ps_collection_segment_reserve(ps_collection_segment *s, uint64_t end,
                                  lc_error *e) {
  int rc;
  pthread_mutex_lock(&s->mutex);
  rc = end < s->tail || end > (uint64_t)LC_I64_MAX || s->sealed
           ? cs_error(e, LC_ERR_INVALID,
                      "invalid collection canonical reservation")
           : cs_grant(s, end, e);
  if (rc == LC_OK)
    s->tail = end;
  pthread_mutex_unlock(&s->mutex);
  return rc;
}

int ps_collection_segment_truncate(ps_collection_segment *s, uint64_t end,
                                   lc_error *e) {
  ps_owned_status status;
  int rc;
  pthread_mutex_lock(&s->mutex);
  rc = ps_owned_status_get(s->head, &status, e);
  if (rc == LC_OK && (end < status.tail || end > s->tail || s->sealed))
    rc = cs_error(e, LC_ERR_INVALID,
                  "cannot truncate a published collection canonical range");
  if (rc == LC_OK && end < s->tail)
    rc = cs_clear(s, end, s->tail, e);
  if (rc == LC_OK && end < s->tail)
    rc = ps_owned_barrier(s->head, e);
  if (rc == LC_OK)
    s->tail = end;
  pthread_mutex_unlock(&s->mutex);
  return rc;
}

int ps_collection_segment_publish(ps_collection_segment *s,
                                  enum ps_commit_mode mode, lc_error *e) {
  uint64_t tail;
  int rc;
  (void)cs_tail(s, &tail, e);
  if (!s->shared)
    return ps_owned_commit(s->head, tail, mode, NULL, NULL, e);
  rc = ps_owned_commit_canonical(s->head, tail, mode, NULL, NULL, e);
  if (rc == LC_OK) {
    pthread_mutex_lock(&s->mutex);
    s->editing = 0;
    pthread_mutex_unlock(&s->mutex);
  }
  return rc;
}

int ps_collection_segment_sync(ps_collection_segment *s, lc_error *e) {
  return ps_owned_barrier(s->head, e);
}

int ps_collection_segment_seal(ps_collection_segment *s, lc_error *e) {
  int rc = ps_collection_segment_publish(s, PS_COMMIT_DEFER_SYNC, e);
  if (rc == LC_OK)
    rc = ps_owned_seal(s->head, e);
  if (rc == LC_OK) {
    pthread_mutex_lock(&s->mutex);
    s->sealed = 1;
    pthread_mutex_unlock(&s->mutex);
  }
  return rc;
}

int ps_collection_segment_claim_orphan(ps_collection_segment *s, lc_error *e) {
  return ps_owned_claim_orphan(s->head, e);
}
int ps_collection_segment_retire(ps_collection_segment *s, lc_error *e) {
  return ps_owned_retire(s->head, e);
}

int ps_collection_segment_discard_prefix(ps_collection_segment *s,
                                         uint64_t through,
                                         ps_piece_select_fn select,
                                         void *context, uint64_t *removed,
                                         lc_error *e) {
  ps_owned_run *replacement = NULL;
  ps_owned_mapping *r;
  uint64_t bytes = 0U;
  size_t i = 0U;
  int rc;
  if (!s || !removed || !select || !s->sealed || through > s->tail)
    return cs_error(e, LC_ERR_INVALID,
                    "collection prefix disposal requires sealed liveness");
  while (i < s->count) {
    r = &s->runs[i];
    if (through < s->tail && r->base + r->capacity > through)
      break;
    rc = ps_owned_run_repack(s->head, r->handle, NULL, NULL, 0U, select,
                             context, &replacement, e);
    if (rc != LC_OK)
      return rc;
    bytes += ps_owned_run_storage(r->handle);
    ps_owned_run_close(r->handle);
    memmove(r, r + 1U, (s->count - i - 1U) * sizeof(*r));
    --s->count;
  }
  *removed = bytes;
  return LC_OK;
}

static int cs_owner_clone(void *context, lc_collection_segment *out,
                          lc_error *e) {
  (void)e;
  ps_collection_segment_bind(context, out);
  return LC_OK;
}
static void cs_owner_close(void *context) {
  ps_collection_segment_close(context);
}
static int cs_owner_reserve(void *context, lc_u64 end, lc_error *e) {
  return ps_collection_segment_reserve(context, end, e);
}
static int cs_owner_truncate(void *context, lc_u64 end, lc_error *e) {
  return ps_collection_segment_truncate(context, end, e);
}
static int cs_owner_patch(void *context, lc_u64 at, const void *bytes,
                          size_t count, lc_error *e) {
  struct iovec part;
  part.iov_base = (void *)bytes;
  part.iov_len = count;
  return lc_pouch_record_io_patch(ps_collection_segment_io(context), at, &part,
                                  1, e);
}
static int cs_owner_sync(void *context, lc_error *e) {
  return ps_collection_segment_sync(context, e);
}
static int cs_owner_publish(void *context, lc_pouch *pouch, lc_error *e) {
  ps_collection_segment *s = context;
  return pouch->durable_sync ? ps_flush(s->space, e) : ps_check(s->space, e);
}
static int cs_owner_ready(void *context, lc_error *e) {
  return ps_collection_segment_publish(context, PS_COMMIT_DEFER_SYNC, e);
}
static int cs_owner_seal(void *context, lc_error *e) {
  int rc = ps_collection_segment_publish(context, PS_COMMIT_DEFAULT, e);
  return rc == LC_OK ? ps_collection_segment_seal(context, e) : rc;
}
void ps_collection_segment_bind(ps_collection_segment *segment,
                                lc_collection_segment *out) {
  static const lc_collection_segment_ops ops = {
      cs_owner_clone, cs_owner_close, cs_owner_reserve, cs_owner_truncate,
      cs_owner_patch, cs_owner_sync,  cs_owner_ready,   cs_owner_publish,
      cs_owner_sync,  cs_owner_seal};
  static const lc_collection_segment_ops view_ops = {
      cs_owner_clone, cs_owner_close, NULL, NULL, NULL,
      NULL,           NULL,           NULL, NULL, NULL};
  memset(out, 0, sizeof(*out));
  if (!segment)
    return;
  out->ops = segment->head ? &ops : &view_ops;
  out->context = segment;
  out->io = out->unit_io = ps_collection_segment_io(segment);
  if (segment->suffix_checked) {
    out->retention_io.ops = &cs_retention_ops;
    out->retention_io.context = segment;
  }
  ps_collection_segment_retain(segment);
}
