#define _GNU_SOURCE
#include "../support/lc_test_pouch_locks.h"
#include "../support/lc_test_tmp.h"
#include "budget.h"
#include "checkpoint_record.h"
#include "collections.h"
#include "coordination.h"
#include "fixture_barriers.h"
#include "frame.h"
#include "lc_api_internal.h"
#include "lc_collection_internal.h"
#include "lc_pouch_internal.h"
#include "lc_pouch_namespace.h"
#include "migration.h"
#include "namespace.h"
#include "namespace_work.h"
#include "pouch.h"
#include "pouch_internal.h"
#include "readiness.h"
#include "root_internal.h"
#include "space_internal.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <openssl/crypto.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include <zlib.h>

static size_t checks, allocation, fail_at;
static int armed;
static char *crypto_key;
static int fail_crypto_init;
static const char *executable_path;
static int fail_shared_view;
static int shared_state_fcntl(void *context, int fd, int cmd,
                              struct flock *lock) {
  (void)context;
  if (fail_shared_view && cmd == F_OFD_SETLK && lock->l_type == F_RDLCK &&
      lock->l_start >= (off_t)(PS_METADATA_START - PS_PAGE / 2) &&
      lock->l_start < (off_t)PS_METADATA_START) {
    fail_shared_view = 0;
    errno = EIO;
    return -1;
  }
  return fcntl(fd, cmd, lock);
}
#define REQUIRE(x)                                                             \
  do {                                                                         \
    __atomic_add_fetch(&checks, 1, __ATOMIC_RELAXED);                          \
    if (!(x)) {                                                                \
      fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #x);                  \
      abort();                                                                 \
    }                                                                          \
  } while (0)
static int fails(void) {
  return __atomic_load_n(&armed, __ATOMIC_ACQUIRE) &&
         __atomic_add_fetch(&allocation, 1, __ATOMIC_RELAXED) == fail_at;
}
void *__real_lc_alloc_with_allocator(const lc_allocator *, size_t);
void *__real_lc_calloc_with_allocator(const lc_allocator *, size_t, size_t);
void *__real_lc_realloc_with_allocator(const lc_allocator *, void *, size_t);
char *__real_lc_strdup_with_allocator(const lc_allocator *, const char *);
void *__wrap_lc_alloc_with_allocator(const lc_allocator *a, size_t n) {
  return fails() ? NULL : __real_lc_alloc_with_allocator(a, n);
}
void *__wrap_lc_calloc_with_allocator(const lc_allocator *a, size_t n,
                                      size_t s) {
  return fails() ? NULL : __real_lc_calloc_with_allocator(a, n, s);
}
void *__wrap_lc_realloc_with_allocator(const lc_allocator *a, void *p,
                                       size_t n) {
  return fails() ? NULL : __real_lc_realloc_with_allocator(a, p, n);
}
char *__wrap_lc_strdup_with_allocator(const lc_allocator *a, const char *p) {
  return fails() ? NULL : __real_lc_strdup_with_allocator(a, p);
}
int __real_OPENSSL_init_crypto(uint64_t, const OPENSSL_INIT_SETTINGS *);
int __wrap_OPENSSL_init_crypto(uint64_t options,
                               const OPENSSL_INIT_SETTINGS *settings) {
  if (__atomic_load_n(&fail_crypto_init, __ATOMIC_ACQUIRE))
    return 0;
  return __real_OPENSSL_init_crypto(options, settings);
}
typedef union header {
  long double alignment;
  struct {
    uintptr_t cookie;
    size_t size;
  } value;
} header;
static size_t live, measured_max;
static int measure;
static void *allocate(void *context, size_t size) {
  header *h = malloc(sizeof(*h) + size);
  (void)context;
  if (__atomic_load_n(&measure, __ATOMIC_RELAXED)) {
    size_t old = __atomic_load_n(&measured_max, __ATOMIC_RELAXED);
    while (size > old &&
           !__atomic_compare_exchange_n(&measured_max, &old, size, 0,
                                        __ATOMIC_RELAXED, __ATOMIC_RELAXED)) {
    }
  }
  if (!h)
    return NULL;
  h->value.cookie = (uintptr_t)h ^ (uintptr_t)UINT64_C(0x721d9629abcd1234);
  h->value.size = size;
  __atomic_add_fetch(&live, 1, __ATOMIC_RELAXED);
  return h + 1;
}
static void deallocate(void *context, void *p) {
  header *h;
  (void)context;
  if (!p)
    return;
  h = (header *)p - 1;
  REQUIRE(h->value.cookie ==
          ((uintptr_t)h ^ (uintptr_t)UINT64_C(0x721d9629abcd1234)));
  h->value.cookie = 0;
  __atomic_sub_fetch(&live, 1, __ATOMIC_RELAXED);
  free(h);
}
static void *resize(void *context, void *p, size_t size) {
  void *next = allocate(context, size);
  if (next && p) {
    header *h = (header *)p - 1;
    memcpy(next, p, h->value.size < size ? h->value.size : size);
    deallocate(context, p);
  }
  return next;
}
static lc_allocator allocator = {allocate, resize, deallocate, NULL};
static void ok(int rc, lc_error *e) {
  if (rc != LC_OK)
    fprintf(stderr, "pouch %d: %s\n", rc, e->message ? e->message : "?");
  REQUIRE(rc == LC_OK);
}
static void clear(lc_error *e) {
  lc_error_cleanup(e);
  lc_error_init(e);
}
static ps_pouch_state_options options(int crypto, int sync) {
  ps_pouch_state_options o = {0};
  o.logical.background_compaction_enabled_set = 1;
  o.logical.query_indexing_enabled_set = 1;
  o.logical.segment_target_bytes = 32768;
  o.logical.durable_sync = sync;
  o.logical.crypto_key = crypto & 1 ? crypto_key : NULL;
  o.logical.compression = crypto & 2 ? "zlib" : "none";
  return o;
}
static ps_pouch_state_options shared_options(int crypto, int sync) {
  static const ps_coordination_io io = {NULL, shared_state_fcntl};
  ps_pouch_state_options o = options(crypto, sync);
  o.logical.single_writer_set = 1;
  o.logical.single_writer = 0;
  o.coordination_io = &io;
  return o;
}
typedef struct input {
  lc_source pub;
  size_t length, offset, calls, fail_after;
  unsigned char seed;
} input;
static unsigned char byte_at(size_t at, unsigned char seed) {
  return (unsigned char)((at * 97 + at / 251 + seed) & 255);
}
static size_t input_read(lc_source *pub, void *bytes, size_t size,
                         lc_error *e) {
  input *in = pub->impl;
  unsigned char *p = bytes;
  ++in->calls;
  if (in->fail_after && in->offset >= in->fail_after) {
    (void)lc_error_set(e, LC_ERR_TRANSPORT, 0, "injected producer failure",
                       NULL, NULL, "test");
    return 0;
  }
  if (size > 4096)
    size = 4096;
  if (size > in->length - in->offset)
    size = in->length - in->offset;
  for (size_t i = 0; i < size; ++i)
    p[i] = byte_at(in->offset + i, in->seed);
  in->offset += size;
  return size;
}
static input source(size_t bytes, unsigned char seed) {
  input in = {0};
  in.pub.read = input_read;
  in.length = bytes;
  in.seed = seed;
  return in;
}
static int put(lc_pouch *p, const char *ns, const char *key, input *in,
               const lc_pouch_state_write_options *o,
               lc_pouch_state_write_result *out, lc_error *e) {
  in->pub.impl = in;
  return lc_pouch_state_write(p, ns, key, &in->pub, o, out, e);
}
static void drain(lc_source *src, size_t length, unsigned char seed,
                  lc_error *e) {
  unsigned char bytes[997];
  size_t at = 0, got;
  while ((got = src->read(src, bytes, sizeof(bytes), e)) != 0) {
    REQUIRE(at + got <= length);
    for (size_t i = 0; i < got; ++i)
      REQUIRE(bytes[i] == byte_at(at + i, seed));
    at += got;
  }
  ok(e->code, e);
  REQUIRE(at == length);
}
static void read_value(lc_pouch *p, const char *ns, const char *key,
                       size_t length, unsigned char seed, uint64_t version,
                       lc_error *e) {
  lc_pouch_state_read_result r = {0};
  ok(lc_pouch_state_read(p, ns, key, &r, e), e);
  if (!r.found || !r.has_body || r.version != version || r.bytes != length)
    fprintf(stderr,
            "read %s/%s: found=%d body=%d version=%lu bytes=%lu; "
            "expected version=%lu bytes=%lu\n",
            ns, key, r.found, r.has_body, (unsigned long)r.version,
            (unsigned long)r.bytes, (unsigned long)version,
            (unsigned long)length);
  REQUIRE(r.found && r.has_body && r.version == version && r.bytes == length);
  drain(r.body, length, seed, e);
  ok(r.body->reset(r.body, e), e);
  drain(r.body, length, seed, e);
  lc_pouch_state_read_result_cleanup(&allocator, &r);
}
static void one_file(const char *directory) {
  DIR *dir = opendir(directory);
  struct dirent *ent;
  size_t count = 0;
  REQUIRE(dir != NULL);
  while ((ent = readdir(dir)) != NULL) {
    if (!strcmp(ent->d_name, ".") || !strcmp(ent->d_name, ".."))
      continue;
    if (!strcmp(ent->d_name, ".liblockdc-test-tmp-owner"))
      continue;
    REQUIRE(!strcmp(ent->d_name, "store"));
    ++count;
  }
  REQUIRE(count == 1 && closedir(dir) == 0);
}
typedef struct output {
  size_t offset, length;
  unsigned char seed;
} output;
static int output_write(lc_sink *sink, const void *bytes, size_t length,
                        lc_error *e) {
  output *out = sink->impl;
  const unsigned char *p = bytes;
  (void)e;
  REQUIRE(length <= out->length - out->offset);
  for (size_t i = 0; i < length; ++i)
    REQUIRE(p[i] == byte_at(out->offset + i, out->seed));
  out->offset += length;
  return 1;
}
static void lifecycle(const char *path, const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int crypto = 0; crypto < 4; ++crypto)
    for (int sync = 0; sync < 2; ++sync) {
      ps_pouch_state_options o = options(crypto, sync);
      lc_pouch *p = NULL;
      lc_pouch_state_write_result w = {0};
      lc_pouch_state_read_result r = {0};
      lc_pouch_state_write_options write = {0};
      input in = source(1048601, 19);
      struct stat st;
      ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
      REQUIRE(stat(path, &st) == 0 && st.st_size == PS_DEFAULT_CAPACITY);
      ok(lc_pouch_state_read(p, "a/b", "missing", &r, &e), &e);
      REQUIRE(!r.found);
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      write.has_expected_version = 1;
      write.has_metadata = 1;
      write.metadata = (const unsigned char *)"metadata";
      write.metadata_length = 8;
      write.has_query_hidden = 1;
      write.query_hidden = 1;
      write.content_type = "application/test";
      ok(put(p, "a/b", "key", &in, &write, &w, &e), &e);
      REQUIRE(in.calls > 1 && w.version == 1 && w.index_seq == 1 &&
              w.bytes == in.length);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      read_value(p, "a/b", "key", in.length, 19, 1, &e);
      /* This version's read pin and crypto binding survive replacement and
       * rotation while the same key acquires a new body and version. */
      ok(lc_pouch_state_read(p, "a/b", "key", &r, &e), &e);
      in = source(70, 2);
      REQUIRE(put(p, "a/b", "key", &in, &write, &w, &e) == LC_ERR_INVALID);
      REQUIRE(in.calls == 0);
      clear(&e);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      write.expected_version = 1;
      write.has_metadata = 0;
      write.has_query_hidden = 0;
      for (int diagnostics = 0; diagnostics < 2; ++diagnostics) {
        in = source(150001, 3);
        in.fail_after = 100000;
        REQUIRE(put(p, "a/b", "key", &in, &write, &w,
                    diagnostics ? &e : NULL) == LC_ERR_TRANSPORT);
        REQUIRE(in.offset >= in.fail_after && !w.version && !w.etag);
        if (diagnostics)
          REQUIRE(e.message && !strcmp(e.message, "injected producer failure"));
        clear(&e);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        read_value(p, "a/b", "key", 1048601, 19, 1, &e);
      }
      in = source(70001, 7);
      ok(put(p, "a/b", "key", &in, &write, &w, &e), &e);
      REQUIRE(w.version == 2 && w.has_query_hidden && w.query_hidden &&
              w.metadata_length == 8 && !memcmp(w.metadata, "metadata", 8));
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      REQUIRE(r.version == 1);
      drain(r.body, 1048601, 19, &e);
      ok(r.body->reset(r.body, &e), &e);
      drain(r.body, 1048601, 19, &e);
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      ok(lc_pouch_state_read_metadata(p, "a/b", "key", &r, &e), &e);
      REQUIRE(r.found && !r.body && r.version == 2 && r.metadata_length == 8);
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      /* Caller-owned small memory bodies retain the production optimized path.
       */
      {
        unsigned char bytes[31];
        lc_source *memory = NULL;
        for (size_t i = 0; i < sizeof(bytes); ++i)
          bytes[i] = byte_at(i, 11);
        ok(lc_source_from_memory(bytes, sizeof(bytes), &memory, &e), &e);
        ok(lc_pouch_state_write(p, "a/b", "small", memory, NULL, &w, &e), &e);
        lc_source_close(memory);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
      }
      one_file(directory);
      lc_pouch_close(p);
      REQUIRE(live == 0);
      /* Reopen a populated root, inheriting compression policy. */
      o.logical.compression = NULL;
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      read_value(p, "a/b", "key", 70001, 7, 2, &e);
      {
        output out = {0, 70001, 7};
        lc_sink sink = {0};
        sink.write = output_write;
        sink.impl = &out;
        ok(lc_pouch_state_copy(p, "a/b", "key", &sink, &r, &e), &e);
        REQUIRE(out.offset == out.length && r.found && !r.body &&
                r.version == 2);
        lc_pouch_state_read_result_cleanup(&allocator, &r);
      }
      read_value(p, "a/b", "small", 31, 11, 1, &e);
      in = source(0, 0);
      ok(put(p, "a/b", "empty", &in, NULL, &w, &e), &e);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      read_value(p, "a/b", "empty", 0, 0, 1, &e);
      ok(lc_pouch_state_read(p, "a/b", "key", &r, &e), &e);
      lc_pouch_close(p);
      REQUIRE(live > 0);
      {
        lc_pouch *other = NULL;
        REQUIRE(ps_pouch_state_open(path, 0, &allocator, &o, &other, &e) ==
                LC_ERR_INVALID);
        REQUIRE(other == NULL);
        clear(&e);
      }
      drain(r.body, 70001, 7, &e);
      ok(r.body->reset(r.body, &e), &e);
      drain(r.body, 70001, 7, &e);
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      REQUIRE(live == 0);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      lc_pouch_close(p);
      REQUIRE(live == 0);
      one_file(directory);
      REQUIRE(unlink(path) == 0);
    }
  lc_error_cleanup(&e);
}

static size_t fault_case(const char *path, size_t nth, int phase, int transform,
                         int sync) {
  ps_pouch_state_options o = options(transform, sync);
  lc_pouch *p = NULL;
  lc_error e;
  lc_pouch_state_write_result w = {0};
  lc_pouch_state_read_result r = {0};
  lc_pouch_state_write_options write = {0};
  input in = source(1009, 31);
  size_t observed;
  int rc;
  lc_error_init(&e);
  if (phase != 0) {
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
    ok(put(p, "test", "anchor", &in, NULL, &w, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    in = source(42, 10);
    ok(put(p, "test", "key", &in, NULL, &w, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    if (phase == 3) {
      lc_pouch_close(p);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
    }
  }
  allocation = 0;
  write.has_metadata = 1;
  write.metadata = (const unsigned char *)"fault metadata";
  write.metadata_length = 14;
  fail_at = nth;
  __atomic_store_n(&armed, 1, __ATOMIC_RELEASE);
  if (phase == 0) {
    rc = ps_pouch_state_open(path, 1, &allocator, &o, &p, &e);
  } else if (phase <= 2) {
    if (phase == 1) {
      in = source(65569, 12);
      rc = put(p, "test", "key", &in, &write, &w, &e);
    } else {
      unsigned char bytes[31];
      lc_source *memory = NULL;
      for (size_t i = 0; i < sizeof(bytes); ++i)
        bytes[i] = byte_at(i, 12);
      rc = lc_source_from_memory(bytes, sizeof(bytes), &memory, &e);
      if (rc == LC_OK)
        rc = lc_pouch_state_write(p, "test", "key", memory, &write, &w, &e);
      lc_source_close(memory);
    }
  } else {
    rc = lc_pouch_state_read(p, "test", "anchor", &r, &e);
  }
  __atomic_store_n(&armed, 0, __ATOMIC_RELEASE);
  observed = allocation;
  if (nth == SIZE_MAX)
    ok(rc, &e);
  else
    REQUIRE(rc == LC_OK || rc == LC_ERR_NOMEM);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  clear(&e);
  if (phase >= 3)
    read_value(p, "test", "anchor", 1009, 31, 1, &e);
  lc_pouch_close(p);
  if (live)
    fprintf(stderr,
            "leak at allocation %lu phase %d transform %d sync %d: %lu live\n",
            (unsigned long)nth, phase, transform, sync, (unsigned long)live);
  REQUIRE(live == 0);
  if (phase != 0) {
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
    read_value(p, "test", "anchor", 1009, 31, 1, &e);
    ok(lc_pouch_state_read(p, "test", "key", &r, &e), &e);
    REQUIRE(r.found && (r.version == 1 || r.version == 2));
    if (r.version == 1)
      drain(r.body, 42, 10, &e);
    else {
      REQUIRE(r.metadata_length == 14 &&
              !memcmp(r.metadata, "fault metadata", 14));
      drain(r.body, phase == 2 ? 31 : 65569, 12, &e);
    }
    lc_pouch_state_read_result_cleanup(&allocator, &r);
    lc_pouch_close(p);
    REQUIRE(live == 0);
  }
  if (access(path, F_OK) == 0)
    REQUIRE(unlink(path) == 0);
  lc_error_cleanup(&e);
  return observed;
}
static void faults(const char *path) {
  size_t count = 0;
  fixture_barriers_model(1);
  for (int transform = 0; transform <= 3; transform += 3)
    for (int sync = 0; sync < 2; ++sync)
      for (int phase = 0; phase < 5; ++phase) {
        size_t total = fault_case(path, SIZE_MAX, phase, transform, sync);
        for (size_t n = 1; n <= total; ++n)
          (void)fault_case(path, n, phase, transform, sync);
        count += total;
      }
  fixture_barriers_model(0);
  printf("production state allocation failure sites: %lu\n",
         (unsigned long)count);
}

typedef struct io_fault {
  size_t calls, fail;
  size_t read_bytes;
  int armed, partial;
} io_fault;
static int io_fails(io_fault *f) {
  if (f->armed && ++f->calls == f->fail) {
    errno = EIO;
    return 1;
  }
  return 0;
}
static ssize_t io_read(void *context, int fd, void *p, size_t n, off_t at) {
  io_fault *f = context;
  f->read_bytes += n;
  return pread(fd, p, n, at);
}
static ssize_t io_write(void *context, int fd, const void *p, size_t n,
                        off_t at) {
  io_fault *f = context;
  if (io_fails(f)) {
    /* Some failed operations have already persisted a prefix. */
    if (f->partial && n > 1)
      REQUIRE(pwrite(fd, p, n / 2, at) == (ssize_t)(n / 2));
    errno = EIO;
    return -1;
  }
  return pwrite(fd, p, n, at);
}
static int io_sync(void *context, int fd) {
  return io_fails(context) ? -1 : fdatasync(fd);
}
static int io_reserve(void *context, int fd, off_t at, off_t n) {
  return io_fails(context) ? -1 : fallocate(fd, 0, at, n);
}

static uint64_t scope_syncs(lc_pouch *p, lc_error *e) {
  ps_stats stats;
  ok(ps_status(ps_root_space(ps_pouch_state_root(p)), &stats, e), e);
  return stats.syncs;
}
typedef struct append_hint_io {
  io_fault ordinary;
  int fail_sync;
} append_hint_io;
static int append_hint_sync(void *context, int fd) {
  append_hint_io *io = context;
  if (io->fail_sync) {
    io->fail_sync = 0;
    errno = EIO;
    return -1;
  }
  return fdatasync(fd);
}
static void append_hint(const char *path) {
  lc_error e = {0};
  for (int shared = 0; shared < 2; ++shared)
    for (int fail = 0; fail < 2; ++fail) {
      ps_pouch_state_options o = shared ? shared_options(0, 0) : options(0, 0);
      append_hint_io model = {0};
      ps_io io = {&model,           io_read,    io_write,
                  append_hint_sync, io_reserve, NULL};
      lc_pouch *p = NULL;
      void *ns = NULL;
      lc_pouch_storage_append append = {0};
      lc_pouch_state_read_result absent = {0};
      lc_pouch_state_write_result result = {0};
      input in = source(47, 13);
      int present;
      o.io = &io;
      ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
      ok(p->storage.ops->namespace_open(p->storage.context, "hint", 1, &ns, &e),
         &e);
      ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_ORDINARY, &present,
                               &e),
         &e);
      REQUIRE(!present);
      uint64_t before = scope_syncs(p, &e);
      if (!fail) {
        REQUIRE(
            p->storage.ops->append_begin(p->storage.context, ns, 0, UINT64_MAX,
                                         LC_POUCH_STORAGE_APPEND_COMPLETE, NULL,
                                         &append, &e) == LC_ERR_INVALID &&
            !append.handle);
        clear(&e);
        ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_ORDINARY, &present,
                                 &e),
           &e);
        REQUIRE(!present && scope_syncs(p, &e) == before);
      }
      model.fail_sync = fail;
      int rc = p->storage.ops->append_begin(p->storage.context, ns, 0, 48,
                                            LC_POUCH_STORAGE_APPEND_COMPLETE,
                                            NULL, &append, &e);
      if (fail && shared) {
        REQUIRE(rc == LC_ERR_TRANSPORT && !append.handle && !model.fail_sync);
        clear(&e);
      } else {
        ok(rc, &e);
        /* A fresh shared append certifies its preparation immediately. An
         * exclusive NoSync append leaves it for the next barrier. */
        uint64_t synced = scope_syncs(p, &e) - before;
        if (synced != (uint64_t)shared)
          fprintf(stderr, "first append shared=%d barriers=%llu\n", shared,
                  (unsigned long long)synced);
        REQUIRE(append.handle && synced == (uint64_t)shared);
        ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_ORDINARY, &present,
                                 &e),
           &e);
        REQUIRE(present == shared);
        p->storage.ops->append_close(p->storage.context, &append);
        if (fail) {
          REQUIRE(ps_flush(ps_root_space(ps_pouch_state_root(p)), &e) ==
                      LC_ERR_TRANSPORT &&
                  !model.fail_sync);
          clear(&e);
        }
      }
      p->storage.ops->namespace_close(p->storage.context, ns);
      lc_pouch_close(p);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      ok(lc_pouch_state_read_metadata(p, "hint", "key", &absent, &e), &e);
      REQUIRE(!absent.found);
      lc_pouch_state_read_result_cleanup(&allocator, &absent);
      ok(put(p, "hint", "key", &in, NULL, &result, &e), &e);
      lc_pouch_state_write_result_cleanup(&allocator, &result);
      ok(lc_pouch_state_sync_namespace(p, "hint", &e), &e);
      ok(p->storage.ops->namespace_open(p->storage.context, "hint", 0, &ns, &e),
         &e);
      ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_ORDINARY, &present,
                               &e),
         &e);
      REQUIRE(present);
      p->storage.ops->namespace_close(p->storage.context, ns);
      read_value(p, "hint", "key", 47, 13, 1, &e);
      lc_pouch_close(p);
      REQUIRE(!live && !unlink(path));
    }
  lc_error_cleanup(&e);
}
static void metadata_hint_expect(lc_pouch *p, int expected, lc_error *e) {
  ps_root *root = ps_pouch_state_root(p);
  char *name = NULL, *cursor = NULL;
  ok(ps_namespace_work_next(root, &allocator, LC_POUCH_STORAGE_WORK_ORDINARY,
                            NULL, &name, &cursor, e),
     e);
  if (expected)
    REQUIRE(name && cursor && !strcmp(name, "metadata") &&
            !strcmp(cursor, "metadata"));
  else
    REQUIRE(!name && !cursor);
  lc_free_with_allocator(&allocator, name);
  lc_free_with_allocator(&allocator, cursor);
}
static void metadata_hint(const char *path) {
  lc_error e = {0};
  for (int shared = 0; shared < 2; ++shared) {
    ps_pouch_state_options o = shared ? shared_options(0, 0) : options(0, 0);
    lc_pouch *p = NULL, *peer = NULL;
    void *ns = NULL;
    lc_pouch_state_write_options write = {0};
    lc_pouch_state_write_result result = {0};
    lc_pouch_state_read_result read = {0};
    int explicit_hint;
    const unsigned char value[] = "ordinary work";
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
    ok(p->storage.ops->namespace_open(p->storage.context, "metadata", 1, &ns,
                                      &e),
       &e);
    metadata_hint_expect(p, 0, &e);
    if (shared) {
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &peer, &e), &e);
      metadata_hint_expect(peer, 0, &e);
    }
    uint64_t before = scope_syncs(p, &e);
    write.has_metadata = 1;
    write.metadata = value;
    write.metadata_length = sizeof(value) - 1;
    ok(lc_pouch_state_update_metadata(p, "metadata", "key", &write, &result,
                                      &e),
       &e);
    lc_pouch_state_write_result_cleanup(&allocator, &result);
    REQUIRE(scope_syncs(p, &e) == before);
    ok(ps_namespace_work_get(ns, LC_POUCH_STORAGE_WORK_ORDINARY, &explicit_hint,
                             &e),
       &e);
    REQUIRE(!explicit_hint);
    metadata_hint_expect(p, 1, &e);
    if (peer)
      metadata_hint_expect(peer, 1, &e);
    ok(lc_pouch_state_sync_namespace(p, "metadata", &e), &e);
    if (peer)
      lc_pouch_close(peer);
    p->storage.ops->namespace_close(p->storage.context, ns);
    lc_pouch_close(p);
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
    metadata_hint_expect(p, 1, &e);
    ok(lc_pouch_state_read_metadata(p, "metadata", "key", &read, &e), &e);
    REQUIRE(read.found && read.metadata_length == sizeof(value) - 1 &&
            !memcmp(read.metadata, value, read.metadata_length));
    lc_pouch_state_read_result_cleanup(&allocator, &read);
    lc_pouch_close(p);
    REQUIRE(!live && !unlink(path));
  }
  lc_error_cleanup(&e);
}
static void scope_put(lc_pouch *p, const char *ns, unsigned char seed,
                      lc_error *e) {
  input in = source(17, seed);
  lc_pouch_state_write_result w = {0};
  ok(put(p, ns, "key", &in, NULL, &w, e), e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
}
static void crypto_initialization(const char *path) {
  ps_pouch_state_options o = options(0, 0);
  lc_pouch *p = NULL;
  lc_error e;
  lc_error_init(&e);
  for (int container = 0; container < 2; ++container) {
    int rc;
    __atomic_store_n(&fail_crypto_init, 1, __ATOMIC_RELEASE);
    if (container)
      rc = ps_pouch_state_open(path, 1, &allocator, &o, &p, &e);
    else
      rc = lc_pouch_open(path, &allocator, &o.logical, &p, &e);
    __atomic_store_n(&fail_crypto_init, 0, __ATOMIC_RELEASE);
    REQUIRE(rc == LC_ERR_TRANSPORT && p == NULL && live == 0);
    REQUIRE(access(path, F_OK) != 0 && errno == ENOENT);
    clear(&e);
  }
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  scope_put(p, "initialized", 1, &e);
  lc_pouch_close(p);
  REQUIRE(live == 0);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  read_value(p, "initialized", "key", 17, 1, 1, &e);
  lc_pouch_close(p);
  REQUIRE(live == 0 && unlink(path) == 0);
  lc_error_cleanup(&e);
}
typedef struct scope_include {
  lc_pouch *pouch;
  const char *name;
} scope_include;
static int scope_include_locked(void *context, lc_error *e) {
  scope_include *include = context;
  return lc_pouch_state_durable_scope_include_namespace_locked(
      include->pouch, include->name, e);
}
typedef struct scope_peer {
  lc_pouch *pouch;
  int rc;
} scope_peer;
static void *scope_peer_write(void *context) {
  scope_peer *peer = context;
  input in = source(17, 9);
  lc_pouch_state_write_result w = {0};
  lc_error e;
  lc_error_init(&e);
  peer->rc = put(peer->pouch, "peer", "key", &in, NULL, &w, &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  lc_error_cleanup(&e);
  return NULL;
}
static void durable_scope(const char *path, const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int transform = 0; transform < 4; ++transform)
    for (int durable = 0; durable < 2; ++durable) {
      ps_pouch_state_options o = options(transform, durable);
      lc_pouch *p = NULL;
      lc_pouch_state_commit_group *scope = NULL, *nested = NULL;
      ps_namespace *held = NULL;
      ps_namespace_append *private = NULL;
      ps_namespace_status before, after;
      lc_pouch_state_write_options metadata = {0};
      lc_pouch_state_write_result w = {0};
      lc_pouch_state_read_result r = {0};
      lc_pouch_state_read_result pinned = {0};
      scope_peer peer;
      pthread_t thread;
      scope_include include;
      uint64_t syncs;
      struct iovec parts[4];
      ps_checkpoint_record unfinished = {0};
      lc_pouch_state_entry pending = {0};
      lc_pouch_record_header header;
      unsigned char header_bytes[32];
      o.logical.segment_target_bytes = 8 * PS_MIB;
      ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
      scope_put(p, "one", 1, &e);
      scope_put(p, "two", 1, &e);
      scope_put(p, "three", 1, &e);
      scope_put(p, "peer", 1, &e);
      scope_put(p, "held", 1, &e);
      ok(ps_root_namespace_acquire(ps_pouch_state_root(p), "held", 0, &held,
                                   &e),
         &e);
      ok(ps_namespace_status_get(held, &before, &e), &e);
      pending.key = "unfinished";
      pending.seen = pending.found = 1;
      pending.record_type = LC_POUCH_STATE_RECORD_STATE_META;
      pending.index_seq = pending.lifetime = 2;
      pending.version = 1;
      pending.content_type = "application/test";
      pending.etag = "unfinished";
      ok(ps_checkpoint_record_encode(NULL, &pending, &unfinished, &e), &e);
      ok(lc_pouch_record_header_decode(unfinished.bytes, &header, &e), &e);
      header.type = LC_POUCH_STATE_RECORD_STATE_PUT;
      header.flags = LC_POUCH_RECORD_FLAG_PENDING;
      lc_pouch_record_header_encode(&header, header_bytes);
      parts[0] = (struct iovec){header_bytes, 32};
      parts[1] = (struct iovec){unfinished.bytes + 32, header.key_len};
      parts[2] = (struct iovec){unfinished.bytes + 32 + header.key_len,
                                header.meta_len};
      parts[3] = (struct iovec){(void *)"unfinished", 10};
      ok(ps_namespace_append_begin(held, 0, unfinished.length + 10,
                                   PS_APPEND_PREFIX, NULL, &private, &e),
         &e);
      REQUIRE(ps_namespace_append_commit(private, (enum ps_commit_mode)2, &e) ==
              LC_ERR_INVALID);
      clear(&e);
      ok(lc_pouch_record_io_append(ps_namespace_append_output(private), parts,
                                   4, &e),
         &e);
      ps_checkpoint_record_close(&unfinished);
      ok(ps_flush(ps_root_space(ps_pouch_state_root(p)), &e), &e);
      syncs = scope_syncs(p, &e);
      scope_put(p, "one", 2, &e);
      REQUIRE(scope_syncs(p, &e) == syncs + durable);
      /* Include a completed mutation from before this scope. The caller's
       * namespace authority is mandatory, but no pathname is opened. */
      REQUIRE(lc_pouch_state_durable_scope_include_namespace_locked(
                  p, "one", &e) == LC_ERR_INVALID);
      clear(&e);
      ok(lc_pouch_state_durable_scope_begin(p, &scope, &e), &e);
      REQUIRE(lc_pouch_state_durable_scope_begin(p, &nested, &e) ==
                  LC_ERR_INVALID &&
              nested == NULL);
      clear(&e);
      include = (scope_include){p, "one"};
      ok(lc_pouch_state_with_namespace_lock(p, "one", scope_include_locked,
                                            &include, &e),
         &e);
      syncs = scope_syncs(p, &e);
      ok(lc_pouch_state_durable_scope_barrier(scope, &e), &e);
      REQUIRE(scope_syncs(p, &e) == syncs + !durable);
      syncs = scope_syncs(p, &e);
      ok(lc_pouch_state_durable_scope_barrier(scope, &e), &e);
      ok(lc_pouch_state_durable_scope_end(scope, LC_OK, &e), &e);
      REQUIRE(scope_syncs(p, &e) == syncs);
      /* One forced barrier covers complete PUT, META and DELETE records in
       * different namespaces, while another producer remains unfinished. */
      ok(lc_pouch_state_durable_scope_begin(p, &scope, &e), &e);
      scope_put(p, "one", 3, &e);
      scope_put(p, "two", 4, &e);
      read_value(p, "one", "key", 17, 3, 3, &e);
      read_value(p, "two", "key", 17, 4, 2, &e);
      metadata.has_metadata = 1;
      metadata.metadata = (const unsigned char *)"scope";
      metadata.metadata_length = 5;
      ok(lc_pouch_state_update_metadata(p, "one", "key", &metadata, &w, &e),
         &e);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      ok(lc_pouch_state_delete(p, "two", "key", NULL, &w, &e), &e);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      REQUIRE(scope_syncs(p, &e) == syncs);
      ok(lc_pouch_state_read_metadata(p, "two", "key", &r, &e), &e);
      REQUIRE(!r.found);
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      syncs = scope_syncs(p, &e);
      allocation = 0;
      fail_at = 1;
      __atomic_store_n(&armed, 1, __ATOMIC_RELEASE);
      int rc = lc_pouch_state_durable_scope_barrier(scope, &e);
      __atomic_store_n(&armed, 0, __ATOMIC_RELEASE);
      ok(rc, &e);
      REQUIRE(allocation == 0 && scope_syncs(p, &e) == syncs + 1);
      syncs = scope_syncs(p, &e);
      ok(lc_pouch_state_durable_scope_end(scope, LC_OK, &e), &e);
      REQUIRE(scope_syncs(p, &e) == syncs);
      /* End supplies the barrier even when the caller already has an error.
       * That error takes precedence over a later cleanup failure. */
      ok(lc_pouch_state_durable_scope_begin(p, &scope, &e), &e);
      scope_put(p, "three", 5, &e);
      syncs = scope_syncs(p, &e);
      lc_error_set(&e, LC_ERR_INVALID, 0, "original operation error", NULL,
                   NULL, "test");
      REQUIRE(lc_pouch_state_durable_scope_end(scope, LC_ERR_INVALID, &e) ==
                  LC_ERR_INVALID &&
              e.code == LC_ERR_INVALID &&
              !strcmp(e.message, "original operation error"));
      REQUIRE(scope_syncs(p, NULL) == syncs + 1);
      clear(&e);
      allocation = 0;
      fail_at = 1;
      __atomic_store_n(&armed, 1, __ATOMIC_RELEASE);
      rc = lc_pouch_state_durable_scope_begin(p, &scope, &e);
      __atomic_store_n(&armed, 0, __ATOMIC_RELEASE);
      REQUIRE(rc == LC_ERR_NOMEM && scope == NULL);
      clear(&e);
      ok(lc_pouch_state_durable_scope_begin(p, &scope, &e), &e);
      scope_put(p, "one", 6, &e);
      syncs = scope_syncs(p, &e);
      ok(lc_pouch_state_durable_scope_end(scope, LC_OK, &e), &e);
      REQUIRE(scope_syncs(p, &e) == syncs + 1);
      /* The active scope belongs to this thread. A normal peer must finish
       * its durable write while this scope stays open. Its file barrier may
       * cover our completed prefix too; the captured old body stays pinned. */
      ok(lc_pouch_state_read(p, "one", "key", &pinned, &e), &e);
      ok(lc_pouch_state_durable_scope_begin(p, &scope, &e), &e);
      syncs = scope_syncs(p, &e);
      scope_put(p, "one", 7, &e);
      REQUIRE(scope_syncs(p, &e) == syncs);
      peer = (scope_peer){p, 0};
      REQUIRE(pthread_create(&thread, NULL, scope_peer_write, &peer) == 0);
      REQUIRE(pthread_join(thread, NULL) == 0 && peer.rc == LC_OK);
      REQUIRE(scope_syncs(p, &e) == syncs + durable);
      syncs = scope_syncs(p, &e);
      ok(lc_pouch_state_durable_scope_barrier(scope, &e), &e);
      REQUIRE(scope_syncs(p, &e) == syncs + !durable);
      syncs = scope_syncs(p, &e);
      ok(lc_pouch_state_durable_scope_end(scope, LC_OK, &e), &e);
      REQUIRE(scope_syncs(p, &e) == syncs);
      drain(pinned.body, 17, 6, &e);
      lc_pouch_state_read_result_cleanup(&allocator, &pinned);
      /* A later producer failure does not roll back prior complete appends.
       * Scope end must stabilize those appends and retain the source error. */
      ok(lc_pouch_state_durable_scope_begin(p, &scope, &e), &e);
      scope_put(p, "one", 8, &e);
      input broken = source(65569, 10);
      broken.fail_after = 4096;
      REQUIRE(put(p, "three", "key", &broken, NULL, &w, &e) ==
              LC_ERR_TRANSPORT);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      REQUIRE(p->storage.ops->check(p->storage.context, NULL) == LC_OK);
      syncs = scope_syncs(p, NULL);
      REQUIRE(lc_pouch_state_durable_scope_end(scope, LC_ERR_TRANSPORT, &e) ==
                  LC_ERR_TRANSPORT &&
              e.code == LC_ERR_TRANSPORT &&
              !strcmp(e.message, "injected producer failure"));
      REQUIRE(scope_syncs(p, NULL) == syncs + 1);
      clear(&e);
      read_value(p, "three", "key", 17, 5, 2, &e);
      ok(ps_namespace_status_get(held, &after, &e), &e);
      REQUIRE(after.tail == before.tail &&
              after.active_segment == before.active_segment);
      read_value(p, "held", "key", 17, 1, 1, &e);
      ps_namespace_append_close(private);
      ps_namespace_release(held);
      lc_pouch_close(p);
      REQUIRE(live == 0);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      read_value(p, "one", "key", 17, 8, 6, &e);
      read_value(p, "peer", "key", 17, 9, 2, &e);
      read_value(p, "three", "key", 17, 5, 2, &e);
      ok(lc_pouch_state_read_metadata(p, "two", "key", &r, &e), &e);
      REQUIRE(!r.found);
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      read_value(p, "held", "key", 17, 1, 1, &e);
      ok(lc_pouch_state_read_metadata(p, "one", "key", &r, &e), &e);
      REQUIRE(r.metadata_length == 5 && !memcmp(r.metadata, "scope", 5));
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      one_file(directory);
      lc_pouch_close(p);
      REQUIRE(live == 0 && unlink(path) == 0);
    }
  lc_error_cleanup(&e);
}
static void durable_scope_faults(const char *path) {
  lc_error e;
  lc_error_init(&e);
  for (int variant = 0; variant < 24; ++variant) {
    int phase = variant % 3;
    io_fault f = {0};
    ps_io io = {&f, io_read, io_write, io_sync, io_reserve, NULL};
    ps_pouch_state_options o = options(variant / 6, (variant / 3) % 2);
    lc_pouch *p = NULL;
    lc_pouch_state_commit_group *scope = NULL;
    lc_pouch_state_read_result r = {0};
    o.logical.segment_target_bytes = 8 * PS_MIB;
    o.io = &io;
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
    scope_put(p, "one", 1, &e);
    ok(ps_flush(ps_root_space(ps_pouch_state_root(p)), &e), &e);
    ok(lc_pouch_state_durable_scope_begin(p, &scope, &e), &e);
    scope_put(p, "one", 2, &e);
    f.armed = 1;
    f.fail = 1;
    if (phase == 0) {
      REQUIRE(lc_pouch_state_durable_scope_barrier(scope, &e) ==
              LC_ERR_TRANSPORT);
      REQUIRE(lc_pouch_state_durable_scope_end(scope, LC_ERR_TRANSPORT, &e) ==
              LC_ERR_TRANSPORT);
    } else if (phase == 1)
      REQUIRE(lc_pouch_state_durable_scope_end(scope, LC_OK, &e) ==
              LC_ERR_TRANSPORT);
    else {
      lc_error_set(&e, LC_ERR_PENDING, 0, "original pending operation", NULL,
                   NULL, "test");
      REQUIRE(lc_pouch_state_durable_scope_end(scope, LC_ERR_PENDING, &e) ==
                  LC_ERR_PENDING &&
              e.code == LC_ERR_PENDING &&
              !strcmp(e.message, "original pending operation"));
    }
    REQUIRE(f.calls == 1);
    f.armed = 0;
    clear(&e);
    REQUIRE(p->storage.ops->check(p->storage.context, &e) != LC_OK);
    clear(&e);
    lc_pouch_close(p);
    REQUIRE(live == 0);
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
    ok(lc_pouch_state_read(p, "one", "key", &r, &e), &e);
    REQUIRE(r.found && (r.version == 1 || r.version == 2));
    drain(r.body, 17, r.version == 1 ? 1 : 2, &e);
    lc_pouch_state_read_result_cleanup(&allocator, &r);
    /* Both an error and an uncertain flush must have released the TLS scope. */
    ok(lc_pouch_state_durable_scope_begin(p, &scope, &e), &e);
    ok(lc_pouch_state_durable_scope_end(scope, LC_OK, &e), &e);
    lc_pouch_close(p);
    REQUIRE(live == 0 && unlink(path) == 0);
  }
  lc_error_cleanup(&e);
}
typedef struct scope_image {
  io_fault fault;
  int fd, fail_sync;
  unsigned char *scratch;
} scope_image;
/* The test image changes only at successful root sync calls. Reopening it
 * models loss of unsynced writes instead of relying on surviving page cache. */
static int scope_image_sync(void *context, int fd) {
  scope_image *image = context;
  struct stat st;
  off_t at = 0;
  if (image->fail_sync) {
    errno = EIO;
    return -1;
  }
  if (fdatasync(fd) != 0 || fstat(fd, &st) != 0 ||
      ftruncate(image->fd, st.st_size) != 0)
    return -1;
  while (at < st.st_size) {
    size_t want = (uint64_t)(st.st_size - at) < PS_PAGE
                      ? (size_t)(st.st_size - at)
                      : PS_PAGE;
    ssize_t got, written;
    size_t done = 0;
    do {
      got = pread(fd, image->scratch, want, at);
    } while (got < 0 && errno == EINTR);
    if (got <= 0) {
      if (!got)
        errno = EIO;
      return -1;
    }
    while (done < (size_t)got) {
      do {
        written = pwrite(image->fd, image->scratch + done, (size_t)got - done,
                         at + (off_t)done);
      } while (written < 0 && errno == EINTR);
      if (written <= 0) {
        if (!written)
          errno = EIO;
        return -1;
      }
      done += (size_t)written;
    }
    at += got;
  }
  return fdatasync(image->fd);
}
static void durable_scope_crash(const char *path) {
  char image_path[1400];
  lc_error e;
  lc_error_init(&e);
  REQUIRE(snprintf(image_path, sizeof(image_path), "%s-image", path) <
          (int)sizeof(image_path));
  for (int variant = 0; variant < 24; ++variant) {
    int phase = variant % 3, status;
    scope_image image = {0};
    ps_io io = {&image, io_read, io_write, scope_image_sync, io_reserve, NULL};
    ps_pouch_state_options o = options(variant / 6, (variant / 3) % 2);
    lc_pouch *p = NULL;
    lc_pouch_state_read_result r = {0};
    pid_t child;
    image.scratch = lc_alloc_with_allocator(&allocator, PS_PAGE);
    REQUIRE(image.scratch != NULL);
    image.fd = open(image_path, O_RDWR | O_CREAT | O_EXCL, 0600);
    REQUIRE(image.fd >= 0);
    o.initial_capacity = o.maximum_capacity = PS_MIB;
    o.logical.segment_target_bytes = 8 * PS_MIB;
    o.io = &io;
    /* This fixture forks on the main thread before starting any test worker.
     * The child opens its own storage handles and dies without closing them. */
    child = fork();
    REQUIRE(child >= 0);
    if (!child) {
      lc_pouch_state_commit_group *scope = NULL;
      lc_pouch_state_write_options metadata = {0};
      lc_pouch_state_write_result w = {0};
      ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
      scope_put(p, "one", 1, &e);
      scope_put(p, "two", 1, &e);
      ok(ps_flush(ps_root_space(ps_pouch_state_root(p)), &e), &e);
      uint64_t syncs = scope_syncs(p, &e);
      ok(lc_pouch_state_durable_scope_begin(p, &scope, &e), &e);
      scope_put(p, "one", 2, &e);
      metadata.has_metadata = 1;
      metadata.metadata = (const unsigned char *)"after";
      metadata.metadata_length = 5;
      ok(lc_pouch_state_update_metadata(p, "one", "key", &metadata, &w, &e),
         &e);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      ok(lc_pouch_state_delete(p, "two", "key", NULL, &w, &e), &e);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      REQUIRE(scope_syncs(p, &e) == syncs);
      if (phase == 1)
        ok(lc_pouch_state_durable_scope_barrier(scope, &e), &e);
      else if (phase == 2)
        ok(lc_pouch_state_durable_scope_end(scope, LC_OK, &e), &e);
      _exit(0);
    }
    REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
            WEXITSTATUS(status) == 0);
    REQUIRE(close(image.fd) == 0);
    lc_free_with_allocator(&allocator, image.scratch);
    REQUIRE(live == 0);
    o.io = NULL;
    ok(ps_pouch_state_open(image_path, 0, &allocator, &o, &p, &e), &e);
    read_value(p, "one", "key", 17, phase ? 2 : 1, phase ? 2 : 1, &e);
    ok(lc_pouch_state_read_metadata(p, "one", "key", &r, &e), &e);
    REQUIRE(r.metadata_length == (phase ? 5 : 0));
    if (phase)
      REQUIRE(!memcmp(r.metadata, "after", 5) && r.index_seq == 3);
    lc_pouch_state_read_result_cleanup(&allocator, &r);
    if (!phase)
      read_value(p, "two", "key", 17, 1, 1, &e);
    else {
      ok(lc_pouch_state_read_metadata(p, "two", "key", &r, &e), &e);
      REQUIRE(!r.found);
      lc_pouch_state_read_result_cleanup(&allocator, &r);
    }
    scope_put(p, "continued", 3, &e);
    lc_pouch_close(p);
    REQUIRE(live == 0 && unlink(image_path) == 0 && unlink(path) == 0);
  }
  lc_error_cleanup(&e);
}

static void nosync_mutation_checkpoint(const char *path) {
  const char *names[] = {"one", "two"};
  const unsigned char updated[] = "updated";
  const int rows = 96;
  char image_path[1400], key[32];
  lc_error e = {0};
  REQUIRE(snprintf(image_path, sizeof(image_path), "%s-image", path) <
          (int)sizeof(image_path));
  for (int acknowledge = 0; acknowledge < 2; ++acknowledge) {
    scope_image image = {0};
    ps_io io = {&image, io_read, io_write, scope_image_sync, io_reserve, NULL};
    ps_pouch_state_options o = options(0, 0);
    lc_pouch *p = NULL;
    int status;
    image.scratch = lc_alloc_with_allocator(&allocator, PS_PAGE);
    image.fd = open(image_path, O_RDWR | O_CREAT | O_EXCL, 0600);
    REQUIRE(image.scratch && image.fd >= 0);
    o.initial_capacity = o.maximum_capacity = PS_DEFAULT_CAPACITY;
    o.logical.segment_target_bytes = PS_MIB;
    o.io = &io;
    pid_t child = fork();
    REQUIRE(child >= 0);
    if (!child) {
      lc_pouch_state_write_options metadata = {0};
      ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
      ps_space *space = ps_root_space(ps_pouch_state_root(p));
      for (int ns = 0; ns < 2; ++ns)
        for (int row = 0; row < rows; ++row) {
          lc_pouch_state_write_result w = {0};
          input in = source(4096, (unsigned char)row);
          snprintf(key, sizeof(key), "key-%d", row);
          ok(put(p, names[ns], key, &in, NULL, &w, &e), &e);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
        }
      ok(ps_flush(space, &e), &e);
      uint64_t syncs = scope_syncs(p, &e);
      metadata.has_metadata = 1;
      metadata.metadata = updated;
      metadata.metadata_length = sizeof(updated) - 1;
      for (int row = 0; row < rows; ++row) {
        lc_pouch_state_write_result w = {0};
        snprintf(key, sizeof(key), "key-%d", row);
        ok(lc_pouch_state_update_metadata(p, names[0], key, &metadata, &w, &e),
           &e);
        REQUIRE(w.version == 1 && w.index_seq == (unsigned)(rows + row + 1));
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        ok(lc_pouch_state_delete(p, names[1], key, NULL, &w, &e), &e);
        REQUIRE(w.version == 2 && w.index_seq == (unsigned)(rows + row + 1));
        lc_pouch_state_write_result_cleanup(&allocator, &w);
      }
      REQUIRE(scope_syncs(p, &e) == syncs);
      if (acknowledge)
        ok(ps_flush(space, &e), &e);
      _exit(0);
    }
    REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
            WEXITSTATUS(status) == 0);
    REQUIRE(close(image.fd) == 0);
    lc_free_with_allocator(&allocator, image.scratch);
    o.io = NULL;
    ok(ps_pouch_state_open(image_path, 0, &allocator, &o, &p, &e), &e);
    for (int row = 0; row < rows; ++row) {
      lc_pouch_state_read_result r = {0};
      snprintf(key, sizeof(key), "key-%d", row);
      ok(lc_pouch_state_read(p, names[0], key, &r, &e), &e);
      REQUIRE(r.found && r.version == 1 &&
              r.index_seq == (unsigned)(row + 1 + (acknowledge ? rows : 0)));
      REQUIRE(r.metadata_length == (acknowledge ? sizeof(updated) - 1 : 0));
      if (acknowledge)
        REQUIRE(!memcmp(r.metadata, updated, r.metadata_length));
      drain(r.body, 4096, (unsigned char)row, &e);
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      ok(lc_pouch_state_read_metadata(p, names[1], key, &r, &e), &e);
      REQUIRE(r.found == !acknowledge);
      lc_pouch_state_read_result_cleanup(&allocator, &r);
    }
    lc_pouch_close(p);
    REQUIRE(live == 0 && unlink(image_path) == 0 && unlink(path) == 0);
  }
  lc_error_cleanup(&e);
}

static void cold_append_crash(const char *path) {
  char image_path[1400];
  lc_error e = {0};
  REQUIRE(snprintf(image_path, sizeof(image_path), "%s-image", path) <
          (int)sizeof(image_path));
  for (int codec = 0; codec <= 3; codec += 3)
    for (int phase = 0; phase < 3; ++phase) {
      /* The plaintext record spans multiple recovery read-ahead chunks. */
      size_t bytes = codec ? 17 : 2 * PS_CHUNK + 17;
      scope_image image = {0};
      ps_io io = {&image,           io_read,    io_write,
                  scope_image_sync, io_reserve, NULL};
      ps_pouch_state_options o = options(codec, 0);
      lc_pouch *p = NULL;
      lc_pouch_state_read_result r = {0};
      int status;
      image.scratch = lc_alloc_with_allocator(&allocator, PS_PAGE);
      image.fd = open(image_path, O_RDWR | O_CREAT | O_EXCL, 0600);
      REQUIRE(image.scratch && image.fd >= 0);
      o.initial_capacity = o.maximum_capacity = PS_MIB;
      o.io = &io;
      pid_t child = fork();
      REQUIRE(child >= 0);
      if (!child) {
        ps_namespace *ns = NULL;
        lc_pouch_state_write_result w = {0};
        input in = source(bytes, 7);
        ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
        ok(ps_root_namespace_acquire(ps_pouch_state_root(p), "metadata", 1, &ns,
                                     &e),
           &e);
        ps_namespace_release(ns);
        metadata_hint_expect(p, 0, &e);
        uint64_t syncs = scope_syncs(p, &e);
        ok(put(p, "metadata", "key", &in, NULL, &w, &e), &e);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        read_value(p, "metadata", "key", bytes, 7, 1, &e);
        metadata_hint_expect(p, 1, &e);
        REQUIRE(scope_syncs(p, &e) == syncs);
        if (phase) {
          image.fail_sync = phase == 2;
          int rc = lc_pouch_state_sync_namespace(p, "metadata", &e);
          if (image.fail_sync)
            REQUIRE(rc == LC_ERR_TRANSPORT);
          else
            ok(rc, &e);
        }
        _exit(0);
      }
      REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
              WEXITSTATUS(status) == 0);
      REQUIRE(close(image.fd) == 0);
      lc_free_with_allocator(&allocator, image.scratch);
      o.io = NULL;
      ok(ps_pouch_state_open(image_path, 0, &allocator, &o, &p, &e), &e);
      metadata_hint_expect(p, phase == 1, &e);
      if (phase == 1)
        read_value(p, "metadata", "key", bytes, 7, 1, &e);
      else {
        ok(lc_pouch_state_read_metadata(p, "metadata", "key", &r, &e), &e);
        REQUIRE(!r.found);
        lc_pouch_state_read_result_cleanup(&allocator, &r);
        scope_put(p, "metadata", 9, &e);
        read_value(p, "metadata", "key", 17, 9, 1, &e);
      }
      lc_pouch_close(p);
      REQUIRE(!live && !unlink(image_path) && !unlink(path));
    }
  lc_error_cleanup(&e);
}

static void cold_append_crc_mismatch(const char *path) {
  static const char marker[] = "cold recovery payload marker";
  ps_pouch_state_options o = options(0, 0);
  lc_pouch *p = NULL;
  lc_error e = {0};
  o.initial_capacity = o.maximum_capacity = PS_MIB;
  o.logical.segment_target_bytes = PS_MIB;
  pid_t child = fork();
  REQUIRE(child >= 0);
  if (!child) {
    lc_pouch_state_write_result w = {0};
    lc_source *body = NULL;
    unsigned char payload[2 * PS_CHUNK + PS_PAGE];
    memset(payload, 0x5a, sizeof(payload));
    /* Place the marker well into the third recovery read-ahead window. */
    memcpy(payload + 2 * PS_CHUNK + 256, marker, sizeof(marker));
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
    scope_put(p, "metadata", 7, &e);
    ok(ps_flush(ps_root_space(ps_pouch_state_root(p)), &e), &e);
    uint64_t syncs = scope_syncs(p, &e);
    ok(lc_source_from_memory(payload, sizeof(payload), &body, &e), &e);
    ok(lc_pouch_state_write(p, "metadata", "key", body, NULL, &w, &e), &e);
    REQUIRE(w.version == 2);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    lc_source_close(body);
    input following = source(17, 8);
    ok(put(p, "metadata", "following", &following, NULL, &w, &e), &e);
    REQUIRE(w.version == 1 && scope_syncs(p, &e) == syncs);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    _exit(0);
  }
  int status;
  REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
          WEXITSTATUS(status) == 0);
  int fd = open(path, O_RDWR | O_CLOEXEC);
  REQUIRE(fd >= 0);
  const unsigned char *map = mmap(NULL, PS_MIB, PROT_READ, MAP_SHARED, fd, 0);
  REQUIRE(map != MAP_FAILED);
  const unsigned char *at = memmem(map, PS_MIB, marker, sizeof(marker));
  REQUIRE(
      at && at >= map + PS_DATA &&
      !memmem(at + 1, PS_MIB - (size_t)(at + 1 - map), marker, sizeof(marker)));
  unsigned char damaged = *at ^ 1;
  REQUIRE(pwrite(fd, &damaged, 1, (off_t)(at - map)) == 1);
  REQUIRE(munmap((void *)map, PS_MIB) == 0 && close(fd) == 0);

  for (int reopen = 0; reopen < 2; ++reopen) {
    lc_pouch_state_read_result r = {0};
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
    read_value(p, "metadata", "key", 17, reopen ? 9 : 7, reopen ? 2 : 1, &e);
    ok(lc_pouch_state_read_metadata(p, "metadata", "following", &r, &e), &e);
    REQUIRE(!r.found);
    lc_pouch_state_read_result_cleanup(&allocator, &r);
    if (!reopen)
      scope_put(p, "metadata", 9, &e);
    lc_pouch_close(p);
    REQUIRE(!live);
  }
  REQUIRE(!unlink(path));
  lc_error_cleanup(&e);
}

static lc_client *open_durable_queue(const char *path, int create, int shared,
                                     const ps_io *io, lc_error *e) {
  char endpoint[1600];
  const char *endpoints[] = {endpoint};
  lc_client_config cfg;
  lc_pouch_settings settings;
  ps_pouch_client_options options = {0};
  lc_client *client = NULL;
  REQUIRE(snprintf(endpoint, sizeof(endpoint),
                   "pouch://%s?single_writer=%s&background_compaction=false&"
                   "query_indexing=false&queue_watch=true",
                   path, shared ? "false" : "true") < (int)sizeof(endpoint));
  lc_client_config_init(&cfg);
  lc_pouch_settings_init(&settings);
  settings.set_mask = LC_POUCH_SETTING_DURABLE_SYNC;
  settings.durable_sync = 1;
  cfg.endpoints = endpoints;
  cfg.endpoint_count = 1;
  cfg.default_namespace = "journal";
  cfg.pouch_settings = &settings;
  options.initial_capacity = options.maximum_capacity = PS_MIB;
  options.io = io;
  ok(ps_pouch_client_open(&cfg, create, &options, &client, e), e);
  return client;
}

static void queue_enqueue_crash(const char *path) {
  static const char body[] = "durable queue body";
  char image_path[1400];
  lc_error e;
  lc_error_init(&e);
  REQUIRE(snprintf(image_path, sizeof(image_path), "%s-image", path) <
          (int)sizeof(image_path));
  for (int variant = 0; variant < 8; ++variant) {
    int shared = (variant / 2) % 2, fail_sync = variant % 2, status;
    int acknowledge = variant >= 4;
    scope_image image = {0};
    ps_io io = {&image, io_read, io_write, scope_image_sync, io_reserve, NULL};
    image.fd = open(image_path, O_RDWR | O_CREAT | O_EXCL, 0600);
    image.scratch = malloc(PS_PAGE);
    REQUIRE(image.fd >= 0 && image.scratch);
    pid_t child = fork();
    REQUIRE(child >= 0);
    if (!child) {
      lc_client *client = open_durable_queue(path, 1, shared, &io, &e);
      lc_pouch *pouch = ((lc_client_handle *)client)->pouch;
      lc_enqueue_req req = {0};
      lc_enqueue_res result = {0};
      lc_source *input = NULL;
      req.queue = "warm";
      ok(lc_source_from_memory(body, sizeof(body) - 1, &input, &e), &e);
      ok(lc_enqueue(client, &req, input, &result, &e), &e);
      lc_source_close(input);
      lc_enqueue_res_cleanup(&result);
      req.queue = "test";
      if (acknowledge) {
        lc_dequeue_req delivery = {0};
        lc_message *message = NULL;
        ok(lc_source_from_memory(body, sizeof(body) - 1, &input, &e), &e);
        ok(lc_enqueue(client, &req, input, &result, &e), &e);
        lc_source_close(input);
        lc_enqueue_res_cleanup(&result);
        delivery.queue = req.queue;
        delivery.owner = "reader";
        delivery.visibility_timeout_seconds = 120;
        ok(lc_dequeue(client, &delivery, &message, &e), &e);
        REQUIRE(message);
        uint64_t synced = scope_syncs(pouch, &e);
        image.fail_sync = fail_sync;
        int rc = lc_message_ack(message, &e);
        if (fail_sync)
          REQUIRE(rc == LC_ERR_TRANSPORT);
        else {
          ok(rc, &e);
          REQUIRE(scope_syncs(pouch, &e) == synced + 1);
        }
        _exit(0);
      }
      uint64_t synced = scope_syncs(pouch, &e);
      uint32_t notice = lc_pouch_queue_watch_observe(pouch);
      image.fail_sync = fail_sync;
      ok(lc_source_from_memory(body, sizeof(body) - 1, &input, &e), &e);
      int rc = lc_enqueue(client, &req, input, &result, &e);
      if (fail_sync) {
        REQUIRE(rc == LC_ERR_TRANSPORT && !result.message_id);
        REQUIRE(lc_pouch_queue_watch_observe(pouch) == notice);
      } else {
        ok(rc, &e);
        REQUIRE(result.message_id && scope_syncs(pouch, &e) == synced + 1);
      }
      _exit(0);
    }
    REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
            WEXITSTATUS(status) == 0);
    REQUIRE(close(image.fd) == 0);
    free(image.scratch);
    lc_client *client = open_durable_queue(image_path, 0, shared, NULL, &e);
    lc_dequeue_req req = {0};
    lc_message *message = NULL;
    req.queue = "test";
    req.owner = "reader";
    if (acknowledge) {
      lc_queue_stats_req stats = {0};
      lc_queue_stats_res depth = {0};
      stats.queue = req.queue;
      ok(lc_queue_stats(client, &stats, &depth, &e), &e);
      REQUIRE(depth.pending_candidates == fail_sync && !depth.available);
      lc_queue_stats_res_cleanup(&depth);
    }
    ok(lc_dequeue(client, &req, &message, &e), &e);
    REQUIRE((message != NULL) == (!acknowledge && !fail_sync));
    if (message) {
      lc_source *payload = message->payload_reader(message);
      char copy[sizeof(body)];
      REQUIRE(payload && payload->read(payload, copy, sizeof(copy), &e) ==
                             sizeof(body) - 1U);
      REQUIRE(!memcmp(copy, body, sizeof(body) - 1U));
      REQUIRE(payload->read(payload, copy, sizeof(copy), &e) == 0 &&
              e.code == LC_OK);
      message->close(message);
    }
    lc_client_close(client);
    REQUIRE(unlink(image_path) == 0 && unlink(path) == 0);
  }
  lc_error_cleanup(&e);
}
static size_t io_case(const char *path, size_t nth, int sync, int partial) {
  io_fault f = {0};
  ps_io io = {&f, io_read, io_write, io_sync, io_reserve, NULL};
  ps_pouch_state_options o = options(1, sync);
  lc_pouch *p = NULL;
  lc_error e;
  lc_pouch_state_write_result w = {0};
  lc_pouch_state_read_result r = {0};
  input in = source(1009, 31);
  size_t count;
  int rc;
  o.io = &io;
  lc_error_init(&e);
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  ok(put(p, "test", "anchor", &in, NULL, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  f.armed = 1;
  f.fail = nth;
  f.partial = partial;
  in = source(65569, 12);
  rc = put(p, "test", "key", &in, NULL, &w, &e);
  f.armed = 0;
  count = f.calls;
  if (nth == SIZE_MAX)
    ok(rc, &e);
  else
    REQUIRE(rc == LC_OK || rc == LC_ERR_TRANSPORT);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  clear(&e);
  {
    /* The fault seam can poison physical ownership. Even a cached metadata
     * lookup must then fail admission instead of returning its old projection.
     * A healthy rollback continues to expose the unchanged anchor. */
    int health = p->storage.ops->check(p->storage.context, &e);
    clear(&e);
    rc = lc_pouch_state_read_metadata(p, "test", "anchor", &r, &e);
    if (health != LC_OK)
      REQUIRE(rc == health);
    else {
      ok(rc, &e);
      REQUIRE(r.found && r.version == 1 && r.bytes == 1009 && !r.body);
    }
    lc_pouch_state_read_result_cleanup(&allocator, &r);
    clear(&e);
  }
  lc_pouch_close(p);
  REQUIRE(live == 0);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  read_value(p, "test", "anchor", 1009, 31, 1, &e);
  ok(lc_pouch_state_read(p, "test", "key", &r, &e), &e);
  if (r.found) {
    REQUIRE(r.version == 1);
    drain(r.body, 65569, 12, &e);
  }
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  in = source(31, 7);
  ok(put(p, "test", "retry", &in, NULL, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  read_value(p, "test", "retry", 31, 7, 1, &e);
  lc_pouch_close(p);
  REQUIRE(live == 0 && unlink(path) == 0);
  lc_error_cleanup(&e);
  return count;
}
static void io_faults(const char *path) {
  size_t count = 0;
  fixture_barriers_model(1);
  for (int sync = 0; sync < 2; ++sync)
    for (int partial = 0; partial < 2; ++partial) {
      size_t total = io_case(path, SIZE_MAX, sync, partial);
      for (size_t n = 1; n <= total; ++n)
        (void)io_case(path, n, sync, partial);
      count += total;
    }
  fixture_barriers_model(0);
  printf("production state I/O failure sites: %lu\n", (unsigned long)count);
}

typedef struct gate {
  pthread_mutex_t mutex;
  pthread_cond_t changed;
  int entered, released;
} gate;
typedef struct root_init_cut {
  io_fault io;
  gate held;
  const char *path;
  ps_pouch_state_options options;
  lc_pouch *pouch;
  lc_error error;
  int rc;
} root_init_cut;
static ssize_t root_init_write(void *context, int fd, const void *bytes,
                               size_t length, off_t offset) {
  root_init_cut *cut = context;
  if (length >= 8U && !memcmp(bytes, "LCPSROOT", 8U)) {
    pthread_mutex_lock(&cut->held.mutex);
    cut->held.entered = 1;
    pthread_cond_signal(&cut->held.changed);
    while (!cut->held.released)
      pthread_cond_wait(&cut->held.changed, &cut->held.mutex);
    pthread_mutex_unlock(&cut->held.mutex);
  }
  return io_write(&cut->io, fd, bytes, length, offset);
}
static void *root_init_create(void *context) {
  root_init_cut *cut = context;
  cut->rc = ps_pouch_state_open(cut->path, 1, &allocator, &cut->options,
                                &cut->pouch, &cut->error);
  return NULL;
}
static void shared_admission(const char *path) {
  for (int sync = 0; sync <= 1; ++sync) {
    root_init_cut cut = {0};
    ps_io io = {&cut, io_read, root_init_write, io_sync, io_reserve, NULL};
    ps_pouch_state_options shared = shared_options(sync ? 3 : 0, sync);
    ps_pouch_state_options exclusive = shared;
    lc_pouch *peer = NULL;
    lc_error e = {0};
    pthread_t creator;
    cut.path = path;
    cut.options = shared;
    cut.options.io = &io;
    exclusive.logical.single_writer = 1;
    REQUIRE(!pthread_mutex_init(&cut.held.mutex, NULL));
    REQUIRE(!pthread_cond_init(&cut.held.changed, NULL));
    REQUIRE(!pthread_create(&creator, NULL, root_init_create, &cut));
    pthread_mutex_lock(&cut.held.mutex);
    while (!cut.held.entered)
      pthread_cond_wait(&cut.held.changed, &cut.held.mutex);
    pthread_mutex_unlock(&cut.held.mutex);
    REQUIRE(ps_pouch_state_open(path, 0, &allocator, &shared, &peer, &e) ==
                LC_ERR_PENDING &&
            !peer);
    clear(&e);
    pthread_mutex_lock(&cut.held.mutex);
    cut.held.released = 1;
    pthread_cond_signal(&cut.held.changed);
    pthread_mutex_unlock(&cut.held.mutex);
    REQUIRE(!pthread_join(creator, NULL));
    ok(cut.rc, &cut.error);
    clear(&cut.error);
    REQUIRE(lc_pouch_supports_concurrent_writes(cut.pouch));
    REQUIRE(ps_pouch_state_open(path, 0, &allocator, &exclusive, &peer, &e) ==
                LC_ERR_INVALID &&
            !peer);
    clear(&e);
    ok(lc_pouch_set_single_writer(cut.pouch, 0, &e), &e);
    REQUIRE(lc_pouch_set_single_writer(cut.pouch, 1, &e) == LC_ERR_UNSUPPORTED);
    clear(&e);
    ok(ps_pouch_state_open(path, 0, &allocator, &shared, &peer, &e), &e);
    input in = source(87, 42);
    lc_pouch_state_write_result result = {0};
    ok(put(peer, "admission", "value", &in, NULL, &result, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &result);
    read_value(cut.pouch, "admission", "value", 87, 42, 1, &e);
    lc_pouch_close(peer);
    peer = NULL;

    shared.logical.compression = exclusive.logical.compression =
        sync ? "none" : "zlib";
    REQUIRE(ps_pouch_state_open(path, 0, &allocator, &shared, &peer, &e) ==
                LC_ERR_UNSUPPORTED &&
            !peer && e.server_code &&
            !strcmp(e.server_code, "pouch_root_conversion_exclusive"));
    clear(&e);
    read_value(cut.pouch, "admission", "value", 87, 42, 1, &e);
    lc_pouch_close(cut.pouch);
    ok(ps_pouch_state_open(path, 0, &allocator, &exclusive, &peer, &e), &e);
    REQUIRE(!lc_pouch_supports_concurrent_writes(peer));
    read_value(peer, "admission", "value", 87, 42, 1, &e);
    REQUIRE(lc_pouch_set_single_writer(peer, 0, &e) == LC_ERR_UNSUPPORTED);
    clear(&e);
    lc_pouch_close(peer);
    peer = NULL;
    ok(ps_pouch_state_open(path, 0, &allocator, &shared, &peer, &e), &e);
    read_value(peer, "admission", "value", 87, 42, 1, &e);
    lc_pouch_close(peer);
    REQUIRE(!live && !unlink(path));
    REQUIRE(!pthread_cond_destroy(&cut.held.changed));
    REQUIRE(!pthread_mutex_destroy(&cut.held.mutex));
    clear(&e);
  }
}
typedef struct job {
  lc_pouch *pouch;
  gate *held;
  int rc, started, staged;
  size_t calls;
} job;
static size_t held_read(lc_source *pub, void *bytes, size_t length,
                        lc_error *e) {
  job *j = pub->impl;
  gate *g = j->held;
  (void)bytes;
  (void)length;
  (void)e;
  pthread_mutex_lock(&g->mutex);
  g->entered = 1;
  pthread_cond_broadcast(&g->changed);
  while (!g->released)
    pthread_cond_wait(&g->changed, &g->mutex);
  pthread_mutex_unlock(&g->mutex);
  return 0;
}
static void *held_writer(void *context) {
  job *j = context;
  lc_error e;
  lc_source body = {0};
  lc_pouch_state_write_result w = {0};
  lc_pouch_state_write_options options = {0};
  input in = source(31, 9);
  options.has_expected_version = 1;
  options.expected_version = 1;
  body.read = held_read;
  body.impl = j;
  lc_error_init(&e);
  __atomic_store_n(&j->started, 1, __ATOMIC_RELEASE);
  if (j->staged) {
    in.pub.impl = &in;
    j->rc =
        lc_pouch_state_stage_write(j->pouch, "held", "key", "attempt",
                                   j->held ? &body : &in.pub, &options, &w, &e);
    j->calls = in.calls;
  } else if (j->held)
    j->rc =
        lc_pouch_state_write(j->pouch, "held", "key", &body, &options, &w, &e);
  else {
    j->rc = put(j->pouch, "held", "key", &in, &options, &w, &e);
    j->calls = in.calls;
  }
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  lc_error_cleanup(&e);
  return NULL;
}
static void concurrency(const char *path, const char *directory, int staged) {
  for (int sync = 0; sync < 2; ++sync) {
    ps_pouch_state_options o = options(3, sync);
    lc_pouch *p = NULL;
    lc_error e;
    lc_pouch_state_write_result w = {0};
    gate g;
    job j = {0}, contender = {0};
    pthread_t producer, competing;
    input in = source(1009, 31);
    memset(&g, 0, sizeof(g));
    REQUIRE(pthread_mutex_init(&g.mutex, NULL) == 0);
    REQUIRE(pthread_cond_init(&g.changed, NULL) == 0);
    lc_error_init(&e);
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
    ok(put(p, "held", "anchor", &in, NULL, &w, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    in = source(42, 10);
    ok(put(p, "held", "key", &in, NULL, &w, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    if (staged) {
      in = source(42, 10);
      in.pub.impl = &in;
      ok(lc_pouch_state_stage_write(p, "held", "key", "attempt", &in.pub, NULL,
                                    &w, &e),
         &e);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
    }
    j.pouch = p;
    j.staged = staged;
    j.held = &g;
    j.rc = -1;
    REQUIRE(pthread_create(&producer, NULL, held_writer, &j) == 0);
    pthread_mutex_lock(&g.mutex);
    while (!g.entered)
      pthread_cond_wait(&g.changed, &g.mutex);
    pthread_mutex_unlock(&g.mutex);
    contender.pouch = p;
    contender.staged = staged;
    REQUIRE(pthread_create(&competing, NULL, held_writer, &contender) == 0);
    while (!__atomic_load_n(&contender.started, __ATOMIC_ACQUIRE))
      sched_yield();
    /* Same-namespace reads and another namespace's write finish before the
     * held producer can return. No timeout or scheduling sleep proves this. */
    read_value(p, "held", "anchor", 1009, 31, 1, &e);
    in = source(65569, 12);
    if (staged) {
      in.pub.impl = &in;
      ok(lc_pouch_state_stage_write(p, "independent", "key", "attempt", &in.pub,
                                    NULL, &w, &e),
         &e);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      ok(lc_pouch_state_commit_staged(p, "independent", "key", "attempt", &w,
                                      &e),
         &e);
    } else
      ok(put(p, "independent", "key", &in, NULL, &w, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    read_value(p, "independent", "key", 65569, 12, 1, &e);
    one_file(directory);
    pthread_mutex_lock(&g.mutex);
    REQUIRE(!g.released);
    g.released = 1;
    pthread_cond_broadcast(&g.changed);
    pthread_mutex_unlock(&g.mutex);
    REQUIRE(pthread_join(producer, NULL) == 0 && j.rc == LC_OK);
    REQUIRE(pthread_join(competing, NULL) == 0 &&
            contender.rc == LC_ERR_INVALID && contender.calls == 0);
    if (staged) {
      ok(lc_pouch_state_commit_staged(p, "held", "key", "attempt", &w, &e), &e);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
    }
    read_value(p, "held", "key", 0, 0, 2, &e);
    lc_pouch_close(p);
    REQUIRE(live == 0);
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
    read_value(p, "held", "anchor", 1009, 31, 1, &e);
    read_value(p, "held", "key", 0, 0, 2, &e);
    read_value(p, "independent", "key", 65569, 12, 1, &e);
    lc_pouch_close(p);
    REQUIRE(live == 0 && unlink(path) == 0);
    pthread_cond_destroy(&g.changed);
    pthread_mutex_destroy(&g.mutex);
    lc_error_cleanup(&e);
  }
}
static int reject_view(const lc_pouch_state_precondition_view *view,
                       void *context, lc_error *e) {
  size_t *calls = context;
  ++*calls;
  REQUIRE(view->found && view->has_body && view->version == 1);
  return lc_error_set(e, LC_ERR_INVALID, 0, "rejected by test view", NULL, NULL,
                      "test");
}
static void metadata_read(lc_pouch *p, const char *key, const char *value,
                          uint64_t version, int has_body, lc_error *e) {
  lc_pouch_state_read_result r = {0};
  ok(lc_pouch_state_read_metadata(p, "mutation/ns", key, &r, e), e);
  REQUIRE(r.found && r.version == version && r.has_body == has_body && !r.body);
  REQUIRE(
      r.metadata_length == strlen(value) &&
      (!r.metadata_length || !memcmp(r.metadata, value, r.metadata_length)));
  lc_pouch_state_read_result_cleanup(&allocator, &r);
}
static int hint(lc_pouch *p, const char *name, lc_error *e) {
  void *ns = NULL;
  int present = -1;
  ok(p->storage.ops->namespace_open(p->storage.context, name, 0, &ns, e), e);
  ok(ps_namespace_retention_hint_get(ns, &present, e), e);
  p->storage.ops->namespace_close(p->storage.context, ns);
  return present;
}
static void mutations(const char *path, const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int transform = 0; transform < 4; ++transform)
    for (int sync = 0; sync < 2; ++sync) {
      ps_pouch_state_options o = options(transform, sync);
      lc_pouch_state_write_options wopts = {0}, meta = {0};
      lc_pouch_state_write_result w = {0};
      lc_pouch_state_read_result r = {0}, pinned = {0};
      lc_pouch *p = NULL;
      input in = source(65569, 31);
      size_t rejected = 0;
      uint64_t seq;
      char *etag;
      o.logical.segment_target_bytes = 1;
      ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
      wopts.has_metadata = 1;
      wopts.metadata = (const unsigned char *)"before";
      wopts.metadata_length = 6;
      ok(put(p, "mutation/ns", "key", &in, &wopts, &w, &e), &e);
      REQUIRE(w.index_seq == 1 && w.version == 1);
      etag = lc_strdup_with_allocator(&allocator, w.etag);
      REQUIRE(etag != NULL);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      ok(lc_pouch_state_read(p, "mutation/ns", "key", &pinned, &e), &e);
      meta.has_metadata = 1;
      meta.metadata = (const unsigned char *)"after";
      meta.metadata_length = 5;
      meta.has_expected_version = 1;
      meta.expected_version = 99;
      REQUIRE(lc_pouch_state_update_metadata(p, "mutation/ns", "key", &meta, &w,
                                             &e) == LC_ERR_INVALID);
      clear(&e);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      meta.expected_version = 1;
      meta.view_precondition = reject_view;
      meta.view_precondition_context = &rejected;
      REQUIRE(lc_pouch_state_update_metadata(p, "mutation/ns", "key", &meta, &w,
                                             &e) == LC_ERR_INVALID);
      REQUIRE(rejected == 1);
      clear(&e);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      meta.view_precondition = NULL;
      meta.has_query_hidden = 1;
      meta.query_hidden = 1;
      meta.has_retention = 1;
      meta.retention = 4102444800LL;
      ok(lc_pouch_state_update_metadata(p, "mutation/ns", "key", &meta, &w, &e),
         &e);
      REQUIRE(w.version == 1 && w.index_seq == 2 && !strcmp(w.etag, etag) &&
              w.bytes == 65569 && w.retention == meta.retention &&
              w.has_query_hidden && w.query_hidden);
      seq = w.index_seq;
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      metadata_read(p, "key", "after", 1, 1, &e);
      REQUIRE(hint(p, "mutation/ns", &e) == 1);
      read_value(p, "mutation/ns", "key", 65569, 31, 1, &e);
      lc_pouch_close(p);
      drain(pinned.body, 65569, 31, &e);
      lc_pouch_state_read_result_cleanup(&allocator, &pinned);
      REQUIRE(live == 1); /* The caller still owns its etag copy. */
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      metadata_read(p, "key", "after", 1, 1, &e);
      REQUIRE(hint(p, "mutation/ns", &e) == 1);
      ok(lc_pouch_state_read(p, "mutation/ns", "key", &pinned, &e), &e);
      REQUIRE(pinned.index_seq == seq && pinned.retention == meta.retention &&
              pinned.has_query_hidden && pinned.query_hidden &&
              !strcmp(pinned.etag, etag));
      memset(&meta, 0, sizeof(meta));
      meta.has_expected_version = 1;
      meta.expected_version = 99;
      REQUIRE(lc_pouch_state_delete(p, "mutation/ns", "key", &meta, &w, &e) ==
              LC_ERR_INVALID);
      clear(&e);
      meta.expected_version = 1;
      meta.expected_etag = "wrong";
      REQUIRE(lc_pouch_state_delete(p, "mutation/ns", "key", &meta, &w, &e) ==
              LC_ERR_INVALID);
      clear(&e);
      meta.expected_etag = etag;
      ok(lc_pouch_state_delete(p, "mutation/ns", "key", &meta, &w, &e), &e);
      REQUIRE(w.version == 2 && w.index_seq == seq + 1);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      ok(lc_pouch_state_read(p, "mutation/ns", "key", &r, &e), &e);
      REQUIRE(!r.found && !r.body);
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      drain(pinned.body, 65569, 31, &e);
      lc_pouch_state_read_result_cleanup(&allocator, &pinned);
      ok(lc_pouch_state_delete(p, "mutation/ns", "key", NULL, &w, &e), &e);
      REQUIRE(w.version == 0);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      lc_pouch_close(p);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      ok(lc_pouch_state_read_metadata(p, "mutation/ns", "key", &r, &e), &e);
      REQUIRE(!r.found);
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      in = source(31, 9);
      ok(put(p, "mutation/ns", "key", &in, NULL, &w, &e), &e);
      REQUIRE(w.version == 1 && w.index_seq == seq + 2);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      memset(&meta, 0, sizeof(meta));
      meta.has_metadata = 1;
      meta.metadata = (const unsigned char *)"placeholder";
      meta.metadata_length = 11;
      meta.has_expected_version = 1;
      meta.has_query_hidden = meta.query_hidden = 1;
      ok(lc_pouch_state_update_metadata(p, "mutation/ns", "empty", &meta, &w,
                                        &e),
         &e);
      REQUIRE(w.version == 0 && !w.has_body);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      metadata_read(p, "empty", "placeholder", 0, 0, &e);
      ok(lc_pouch_state_delete(p, "mutation/ns", "empty", NULL, &w, &e), &e);
      REQUIRE(w.version == 0);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      metadata_read(p, "empty", "placeholder", 0, 0, &e);
      in = source(31, 7);
      ok(put(p, "mutation/ns", "empty", &in, NULL, &w, &e), &e);
      REQUIRE(w.version == 1 && !w.query_hidden);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      metadata_read(p, "empty", "placeholder", 1, 1, &e);
      /* Disabled indexing ignores operation guards, as native Pouch does. */
      meta.has_expected_version = 0;
      meta.query_index_operation_active = 1;
      ok(lc_pouch_state_update_metadata(p, "mutation/ns", "empty", &meta, &w,
                                        &e),
         &e);
      REQUIRE(!w.query_index_operation_guard_started);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      ok(lc_pouch_state_delete(p, "mutation/ns", "empty", &meta, &w, &e), &e);
      REQUIRE(!w.query_index_operation_guard_started);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      one_file(directory);
      lc_pouch_close(p);
      lc_free_with_allocator(&allocator, etag);
      REQUIRE(live == 0 && unlink(path) == 0);
    }
  lc_error_cleanup(&e);
}

static lc_pouch_storage_namespace_info storage_info(lc_pouch *, const char *,
                                                    lc_error *);

static unsigned char mutation_metadata[20001];
static size_t mutation_fault_case(const char *path, size_t nth, int operation,
                                  int transform, int sync, int use_io,
                                  uint64_t segment_target) {
  io_fault f = {0};
  ps_io io = {&f, io_read, io_write, io_sync, io_reserve, NULL};
  ps_pouch_state_options o = options(transform, sync);
  lc_pouch *p = NULL;
  lc_error e;
  lc_pouch_state_write_options write = {0}, change = {0};
  lc_pouch_state_write_result w = {0};
  lc_pouch_state_read_result r = {0};
  input in = source(1009, 31);
  size_t count;
  int rc, applied = 0, health;
  lc_pouch_storage_namespace_info stream_before = {0};
  const char *key = operation == 2 ? "empty" : "key";
  lc_error_init(&e);
  o.logical.segment_target_bytes = segment_target;
  if (use_io)
    o.io = &io;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  ok(put(p, "mutation/ns", "anchor", &in, NULL, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  in = source(65569, 12);
  write.has_metadata = 1;
  write.metadata = (const unsigned char *)"before";
  write.metadata_length = 6;
  ok(put(p, "mutation/ns", "key", &in, &write, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  if (nth == SIZE_MAX && segment_target == PS_MIB)
    stream_before = storage_info(p, "mutation/ns", &e);
  change.has_metadata = 1;
  change.metadata = mutation_metadata;
  change.metadata_length = sizeof(mutation_metadata);
  change.has_expected_version = 1;
  change.expected_version = operation == 2 ? 0 : 1;
  change.has_retention = operation == 0;
  change.retention = 4102444800LL;
  change.has_query_hidden = change.query_hidden = 1;
  allocation = 0;
  fail_at = nth;
  if (use_io) {
    f.armed = 1;
    f.fail = nth;
    f.partial = 1;
  } else
    __atomic_store_n(&armed, 1, __ATOMIC_RELEASE);
  if (operation == 1)
    rc = lc_pouch_state_delete(p, "mutation/ns", key, &change, &w, &e);
  else
    rc = lc_pouch_state_update_metadata(p, "mutation/ns", key, &change, &w, &e);
  __atomic_store_n(&armed, 0, __ATOMIC_RELEASE);
  f.armed = 0;
  count = use_io ? f.calls : allocation;
  if (rc != LC_OK && rc != LC_ERR_NOMEM && !(use_io && rc == LC_ERR_TRANSPORT))
    fprintf(stderr,
            "mutation failure %lu op %d transform %d sync %d IO %d rc %d: %s\n",
            (unsigned long)nth, operation, transform, sync, use_io, rc,
            e.message ? e.message : "?");
  if (nth == SIZE_MAX) {
    ok(rc, &e);
    if (segment_target == PS_MIB) {
      lc_pouch_storage_namespace_info after =
          storage_info(p, "mutation/ns", &e);
      REQUIRE(after.active_segment == stream_before.active_segment &&
              after.tail > stream_before.tail);
    }
  } else
    REQUIRE(rc == LC_OK || rc == LC_ERR_NOMEM ||
            (use_io && rc == LC_ERR_TRANSPORT));
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  clear(&e);
  health = p->storage.ops->check(p->storage.context, &e);
  clear(&e);
  rc = lc_pouch_state_read_metadata(p, "mutation/ns", "anchor", &r, &e);
  if (health != LC_OK)
    REQUIRE(rc == health);
  else {
    ok(rc, &e);
    REQUIRE(r.found && r.version == 1 && r.bytes == 1009);
  }
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  clear(&e);
  lc_pouch_close(p);
  if (live)
    fprintf(stderr, "mutation leak %lu op %d transform %d sync %d IO %d: %lu\n",
            (unsigned long)nth, operation, transform, sync, use_io,
            (unsigned long)live);
  REQUIRE(live == 0);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  read_value(p, "mutation/ns", "anchor", 1009, 31, 1, &e);
  ok(lc_pouch_state_read_metadata(p, "mutation/ns", key, &r, &e), &e);
  if (operation == 1) {
    if (r.found) {
      REQUIRE(r.version == 1 && r.metadata_length == 6 &&
              !memcmp(r.metadata, "before", 6));
      read_value(p, "mutation/ns", key, 65569, 12, 1, &e);
    } else
      applied = 1;
  } else if (r.found) {
    REQUIRE(r.version == (operation == 2 ? 0 : 1) &&
            r.has_body == (operation == 0));
    if (r.metadata_length == sizeof(mutation_metadata)) {
      REQUIRE(
          !memcmp(r.metadata, mutation_metadata, sizeof(mutation_metadata)) &&
          r.query_hidden);
      applied = 1;
      if (operation == 0) {
        REQUIRE(r.retention == change.retention &&
                hint(p, "mutation/ns", &e) == 1);
      }
    } else
      REQUIRE(operation == 0 && r.metadata_length == 6 &&
              !memcmp(r.metadata, "before", 6));
    if (operation == 0)
      read_value(p, "mutation/ns", key, 65569, 12, 1, &e);
  } else
    REQUIRE(operation == 2);
  if (nth == SIZE_MAX)
    REQUIRE(applied);
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  change.has_retention = 0;
  change.expected_version = 0;
  ok(lc_pouch_state_update_metadata(p, "mutation/ns", "retry", &change, &w, &e),
     &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  lc_pouch_close(p);
  REQUIRE(live == 0 && unlink(path) == 0);
  lc_error_cleanup(&e);
  return count;
}
static void mutation_faults(const char *path, int use_io) {
  size_t count = 0;
  fixture_barriers_model(1);
  for (int transform = 0; transform <= 3; transform += 3)
    for (int sync = 0; sync < 2; ++sync)
      for (int operation = 0; operation < 3; ++operation) {
        size_t total = mutation_fault_case(path, SIZE_MAX, operation, transform,
                                           sync, use_io, 4096);
        for (size_t n = 1; n <= total; ++n)
          (void)mutation_fault_case(path, n, operation, transform, sync, use_io,
                                    4096);
        count += total;
      }
  fixture_barriers_model(0);
  printf("metadata/delete %s failure sites: %lu\n",
         use_io ? "I/O" : "allocation", (unsigned long)count);
}

static void mutation_stream_faults(const char *path) {
  size_t count = 0;
  fixture_barriers_model(1);
  for (int transform = 0; transform <= 3; transform += 3)
    for (int operation = 0; operation < 2; ++operation)
      for (int use_io = 0; use_io < 2; ++use_io) {
        size_t total = mutation_fault_case(path, SIZE_MAX, operation, transform,
                                           0, use_io, PS_MIB);
        for (size_t n = 1; n <= total; ++n)
          (void)mutation_fault_case(path, n, operation, transform, 0, use_io,
                                    PS_MIB);
        count += total;
      }
  fixture_barriers_model(0);
  printf("canonical metadata/delete failure sites: %lu\n",
         (unsigned long)count);
}

static void hint_checksum(unsigned char bytes[32]) {
  uint64_t sum = crc32(0L, bytes, 24);
  for (size_t i = 0; i < 8; ++i)
    bytes[24 + i] = (unsigned char)(sum >> (i * 8));
}
static void hint_store(const char *path, ps_key key, const void *bytes,
                       size_t length, lc_error *e) {
  ps_space *space = NULL;
  ps_writer *writer = NULL;
  ok(ps_open(path, 0, NULL, &space, e), e);
  ok(ps_begin(space, NULL, key, &writer, e), e);
  ok(ps_write(writer, bytes, length, e), e);
  ok(ps_publish(writer, NULL, e), e);
  ps_writer_close(writer);
  ok(ps_close(space, e), e);
}
static void retention_hint(const char *path, const char *directory) {
  io_fault f = {0};
  ps_io io = {&f, io_read, io_write, io_sync, io_reserve, NULL};
  ps_pouch_state_options o = options(0, 0);
  ps_root_options raw_options = {0};
  lc_pouch *p = NULL;
  ps_root *root = NULL;
  ps_namespace *ns = NULL;
  ps_namespace_info identity;
  ps_key key = {0, 2, PS_CONTROL};
  lc_pouch_state_write_options write = {0};
  lc_pouch_state_write_result w = {0};
  lc_error e;
  input in = source(1048601, 9);
  unsigned char valid[32] = {0}, bytes[33];
  int present;
  lc_error_init(&e);
  o.io = &io;
  write.has_retention = 1;
  write.retention = 4102444800LL;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  ok(put(p, "hint", "key", &in, &write, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  REQUIRE(hint(p, "hint", &e) == 1);
  lc_pouch_close(p);
  REQUIRE(live == 0);
  raw_options.storage.io = &io;
  ok(ps_root_open(path, 0, &raw_options, &root, &e), &e);
  ok(ps_root_namespace_acquire(root, "hint", 0, &ns, &e), &e);
  ok(ps_namespace_identity(ns, &identity, &e), &e);
  f.read_bytes = 0;
  ok(ps_namespace_retention_hint_get(ns, &present, &e), &e);
  REQUIRE(present == 1 && f.read_bytes <= PS_CHUNK);
  ps_namespace_release(ns);
  ok(ps_root_close(root, &e), &e);
  memcpy(valid, "LCPSRETN", 8);
  key.owner = identity.owner;
  for (size_t i = 0; i < 8; ++i)
    valid[8 + i] = (unsigned char)(key.owner >> (i * 8));
  valid[16] = 1;
  hint_checksum(valid);
  /* Valid outer storage checksums do not excuse a corrupt typed marker. */
  for (size_t bad = 0; bad < 37; ++bad) {
    size_t length = sizeof(valid);
    memset(bytes, 0, sizeof(bytes));
    memcpy(bytes, valid, sizeof(valid));
    if (bad < 32)
      bytes[bad] ^= 1;
    else if (bad == 32)
      length = 31;
    else if (bad == 33)
      length = 33;
    else {
      bytes[bad == 34 ? 8 : bad == 35 ? 16 : 17] ^= 1;
      hint_checksum(bytes);
    }
    hint_store(path, key, bytes, length, &e);
    ok(ps_root_open(path, 0, &raw_options, &root, &e), &e);
    ok(ps_root_namespace_acquire(root, "hint", 0, &ns, &e), &e);
    REQUIRE(ps_namespace_retention_hint_get(ns, &present, &e) ==
            LC_ERR_PROTOCOL);
    clear(&e);
    REQUIRE(ps_namespace_retention_hint_ensure(ns, &e) == LC_ERR_PROTOCOL);
    clear(&e);
    ps_namespace_release(ns);
    ok(ps_root_close(root, &e), &e);
  }
  hint_store(path, key, valid, sizeof(valid), &e);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  REQUIRE(hint(p, "hint", &e) == 1);
  read_value(p, "hint", "key", 1048601, 9, 1, &e);
  one_file(directory);
  lc_pouch_close(p);
  REQUIRE(live == 0 && unlink(path) == 0);
  lc_error_cleanup(&e);
}

typedef struct metadata_job {
  lc_pouch *p;
  gate *start;
  size_t id;
  uint64_t sequence[8];
} metadata_job;
static void *metadata_writer(void *context) {
  metadata_job *j = context;
  lc_pouch_state_write_options change = {0};
  lc_pouch_state_write_result w = {0};
  lc_error e;
  char key[32], value[32];
  lc_error_init(&e);
  snprintf(key, sizeof(key), "key-%lu", (unsigned long)j->id);
  change.has_expected_version = 1;
  change.expected_version = 1;
  change.has_metadata = 1;
  pthread_mutex_lock(&j->start->mutex);
  while (!j->start->released)
    pthread_cond_wait(&j->start->changed, &j->start->mutex);
  pthread_mutex_unlock(&j->start->mutex);
  for (size_t n = 0; n < 8; ++n) {
    snprintf(value, sizeof(value), "%lu/%lu", (unsigned long)j->id,
             (unsigned long)n);
    change.metadata = (const unsigned char *)value;
    change.metadata_length = strlen(value);
    ok(lc_pouch_state_update_metadata(j->p, "batch", key, &change, &w, &e), &e);
    REQUIRE(w.version == 1 && w.bytes == 1009);
    j->sequence[n] = w.index_seq;
    lc_pouch_state_write_result_cleanup(&allocator, &w);
  }
  lc_error_cleanup(&e);
  return NULL;
}
static void mutation_concurrency(const char *path, const char *directory) {
  for (int sync = 0; sync < 2; ++sync) {
    ps_pouch_state_options o = options(3, sync);
    lc_pouch *p = NULL;
    lc_pouch_state_write_result w = {0};
    lc_pouch_state_read_result r = {0};
    lc_error e;
    gate g = {0};
    metadata_job jobs[8] = {0};
    pthread_t threads[8];
    int seen[73] = {0};
    char key[32], value[32];
    o.logical.segment_target_bytes = 4096;
    lc_error_init(&e);
    REQUIRE(pthread_mutex_init(&g.mutex, NULL) == 0);
    REQUIRE(pthread_cond_init(&g.changed, NULL) == 0);
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
    for (size_t i = 0; i < 8; ++i) {
      input in = source(1009, (unsigned char)i);
      snprintf(key, sizeof(key), "key-%lu", (unsigned long)i);
      ok(put(p, "batch", key, &in, NULL, &w, &e), &e);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      jobs[i].p = p;
      jobs[i].start = &g;
      jobs[i].id = i;
      REQUIRE(pthread_create(&threads[i], NULL, metadata_writer, &jobs[i]) ==
              0);
    }
    pthread_mutex_lock(&g.mutex);
    g.released = 1;
    pthread_cond_broadcast(&g.changed);
    pthread_mutex_unlock(&g.mutex);
    for (size_t i = 0; i < 8; ++i) {
      REQUIRE(pthread_join(threads[i], NULL) == 0);
      for (size_t n = 0; n < 8; ++n) {
        uint64_t seq = jobs[i].sequence[n];
        REQUIRE(seq > 8 && seq <= 72 && !seen[seq]);
        seen[seq] = 1;
      }
    }
    lc_pouch_close(p);
    REQUIRE(live == 0);
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
    for (size_t i = 0; i < 8; ++i) {
      snprintf(key, sizeof(key), "key-%lu", (unsigned long)i);
      snprintf(value, sizeof(value), "%lu/7", (unsigned long)i);
      ok(lc_pouch_state_read_metadata(p, "batch", key, &r, &e), &e);
      REQUIRE(r.found && r.version == 1 && r.index_seq == jobs[i].sequence[7] &&
              r.metadata_length == strlen(value) &&
              !memcmp(r.metadata, value, r.metadata_length));
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      read_value(p, "batch", key, 1009, (unsigned char)i, 1, &e);
    }
    one_file(directory);
    lc_pouch_close(p);
    REQUIRE(live == 0 && unlink(path) == 0);
    pthread_cond_destroy(&g.changed);
    pthread_mutex_destroy(&g.mutex);
    lc_error_cleanup(&e);
  }
}

static lc_pouch_storage_namespace_info
storage_info(lc_pouch *p, const char *name, lc_error *e) {
  lc_pouch_storage_namespace_info info = {0};
  void *ns = NULL;
  ok(p->storage.ops->namespace_open(p->storage.context, name, 0, &ns, e), e);
  ok(p->storage.ops->namespace_info(p->storage.context, ns, &info, e), e);
  p->storage.ops->namespace_close(p->storage.context, ns);
  return info;
}
static void mutation_capacity(const char *path, const char *directory) {
  ps_pouch_state_options o = options(0, 0);
  lc_pouch *p = NULL;
  lc_pouch_state_write_result w = {0};
  lc_pouch_state_read_result r = {0};
  lc_error e;
  size_t count;
  char key[32];
  int rc;
  lc_pouch_storage_namespace_info full_before, full_after, peer_before,
      peer_after, reopened;
  o.logical.segment_target_bytes = 1;
  lc_error_init(&e);
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  {
    input victim = source(65569, 99);
    ok(put(p, "victim", "key", &victim, NULL, &w, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
  }
  for (count = 0; count < 256; ++count) {
    input in = source(65569, (unsigned char)count);
    snprintf(key, sizeof(key), "key-%lu", (unsigned long)count);
    rc = put(p, "full", key, &in, NULL, &w, &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    if (rc != LC_OK) {
      REQUIRE(rc == LC_ERR_INVALID && e.message &&
              strstr(e.message, "capacity"));
      clear(&e);
      break;
    }
  }
  REQUIRE(count > 0 && count < 256);
  full_before = storage_info(p, "full", &e);
  peer_before = storage_info(p, "victim", &e);
  read_value(p, "full", "key-0", 65569, 0, 1, &e);
  /* Native tombstones spend the standing reserve through metadata revision,
   * even with no ordinary headroom for a successor stream. */
  ok(lc_pouch_state_delete(p, "full", "key-0", NULL, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  full_after = storage_info(p, "full", &e);
  REQUIRE(full_after.active_segment == full_before.active_segment &&
          full_after.tail == full_before.tail);
  ok(lc_pouch_state_read_metadata(p, "full", "key-0", &r, &e), &e);
  REQUIRE(!r.found);
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  ok(lc_pouch_state_delete(p, "victim", "key", NULL, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  peer_after = storage_info(p, "victim", &e);
  REQUIRE(peer_after.active_segment == peer_before.active_segment &&
          peer_after.tail == peer_before.tail);
  lc_pouch_close(p);
  REQUIRE(live == 0);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  reopened = storage_info(p, "full", &e);
  REQUIRE(reopened.active_segment == full_after.active_segment &&
          reopened.tail == full_after.tail);
  reopened = storage_info(p, "victim", &e);
  REQUIRE(reopened.active_segment == peer_after.active_segment &&
          reopened.tail == peer_after.tail);
  ok(lc_pouch_state_read_metadata(p, "full", "key-0", &r, &e), &e);
  REQUIRE(!r.found);
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  ok(lc_pouch_state_read_metadata(p, "victim", "key", &r, &e), &e);
  REQUIRE(!r.found);
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  one_file(directory);
  lc_pouch_close(p);
  REQUIRE(live == 0 && unlink(path) == 0);
  printf("capacity probe: %lu live keys; bounded-key deletion and peer "
         "deletion committed and recovered\n",
         (unsigned long)count);
  lc_error_cleanup(&e);
}

static int bounds_failed;
static void key_bounds(const char *directory) {
  char path[1400];
  const size_t body_key_bytes = 60U * 1024U;
  char *key = lc_alloc_with_allocator(&allocator, PS_MIB + 2);
  lc_error e;
  REQUIRE(key != NULL);
  memset(key, 'k', PS_MIB + 1);
  key[PS_MIB + 1] = 0;
  lc_error_init(&e);
  for (int container = 1; container >= 0; --container)
    for (int transform = 0; transform <= 3; transform += 3)
      for (int sync = 1; sync >= 0; --sync) {
        ps_pouch_state_options o = options(transform, sync);
        lc_pouch *p = NULL;
        lc_pouch_state_write_result w = {0};
        lc_pouch_state_write_options change = {0};
        lc_pouch_state_read_result r = {0};
        input in = source(17, 12);
        int rc;
        REQUIRE(snprintf(path, sizeof(path), "%s/bounds-%d-%d-%d", directory,
                         container, transform, sync) < (int)sizeof(path));
        if (container)
          ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
        else
          ok(lc_pouch_open(path, &allocator, &o.logical, &p, &e), &e);
        key[PS_MIB] = 'k';
        rc = put(p, "bounds", key, &in, NULL, &w, &e);
        if (rc != LC_ERR_INVALID || in.calls) {
          fprintf(stderr,
                  "oversized key admitted/consumed source: container=%d "
                  "transform=%d sync=%d rc=%d calls=%lu\n",
                  container, transform, sync, rc, (unsigned long)in.calls);
          bounds_failed = 1;
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          lc_pouch_close(p);
          lc_free_with_allocator(&allocator, key);
          lc_error_cleanup(&e);
          return; /* Let main remove the owned fixture before failing. */
        }
        clear(&e);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        change.has_metadata = 1;
        change.metadata = (const unsigned char *)"bound";
        change.metadata_length = 5;
        rc = lc_pouch_state_update_metadata(p, "bounds", key, &change, &w, &e);
        if (rc != LC_ERR_INVALID) {
          fprintf(stderr,
                  "oversized metadata key: container=%d sync=%d rc=%d\n",
                  container, sync, rc);
          bounds_failed = 1;
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          lc_pouch_close(p);
          if (container && rc == LC_OK) {
            ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
            rc = lc_pouch_state_read_metadata(p, "bounds", key, &r, &e);
            fprintf(stderr, "oversized key after reopen: rc=%d found=%d\n", rc,
                    r.found);
            lc_pouch_state_read_result_cleanup(&allocator, &r);
            lc_pouch_close(p);
          }
          lc_free_with_allocator(&allocator, key);
          lc_error_cleanup(&e);
          return;
        }
        clear(&e);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        REQUIRE(lc_pouch_state_delete(p, "bounds", key, NULL, &w, &e) ==
                LC_ERR_INVALID);
        clear(&e);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        key[PS_MIB] = 0;
        /* Metadata-only keys reach the decoder limit. Body keys also occupy
         * the existing 16-bit payload-context field, so exercise 60 KiB. */
        ok(lc_pouch_state_update_metadata(p, "bounds", key, &change, &w, &e),
           &e);
        REQUIRE(w.version == 0 && w.index_seq == 1);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        lc_pouch_close(p);
        if (container)
          ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
        else
          ok(lc_pouch_open(path, &allocator, &o.logical, &p, &e), &e);
        ok(lc_pouch_state_read_metadata(p, "bounds", key, &r, &e), &e);
        REQUIRE(r.found && !r.has_body && r.version == 0 && r.index_seq == 1 &&
                r.metadata_length == 5 && !memcmp(r.metadata, "bound", 5));
        lc_pouch_state_read_result_cleanup(&allocator, &r);
        key[body_key_bytes] = 0;
        in = source(17, 12);
        ok(put(p, "bounds", key, &in, NULL, &w, &e), &e);
        REQUIRE(w.version == 1 && w.index_seq == 2);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        ok(lc_pouch_state_update_metadata(p, "bounds", key, &change, &w, &e),
           &e);
        REQUIRE(w.version == 1 && w.index_seq == 3);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        lc_pouch_close(p);
        REQUIRE(live == 1); /* Caller-owned key. */
        if (container)
          ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
        else
          ok(lc_pouch_open(path, &allocator, &o.logical, &p, &e), &e);
        read_value(p, "bounds", key, 17, 12, 1, &e);
        ok(lc_pouch_state_read_metadata(p, "bounds", key, &r, &e), &e);
        REQUIRE(r.index_seq == 3 && r.metadata_length == 5 &&
                !memcmp(r.metadata, "bound", 5));
        lc_pouch_state_read_result_cleanup(&allocator, &r);
        ok(lc_pouch_state_delete(p, "bounds", key, NULL, &w, &e), &e);
        REQUIRE(w.version == 2 && w.index_seq == 4);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        lc_pouch_close(p);
        if (container)
          ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
        else
          ok(lc_pouch_open(path, &allocator, &o.logical, &p, &e), &e);
        ok(lc_pouch_state_read_metadata(p, "bounds", key, &r, &e), &e);
        REQUIRE(!r.found);
        lc_pouch_state_read_result_cleanup(&allocator, &r);
        key[body_key_bytes] = 'k';
        ok(lc_pouch_state_read_metadata(p, "bounds", key, &r, &e), &e);
        REQUIRE(r.found && r.version == 0 && r.index_seq == 1 &&
                r.metadata_length == 5 && !memcmp(r.metadata, "bound", 5));
        lc_pouch_state_read_result_cleanup(&allocator, &r);
        /* Deleting a metadata-only placeholder is a no-op even at the key
         * limit. It must survive maintenance, while the shorter body's
         * tombstone must continue to hide that distinct key. */
        ok(lc_pouch_state_delete(p, "bounds", key, NULL, &w, &e), &e);
        REQUIRE(w.version == 0 && w.index_seq == 4);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        for (int pass = 0; pass < 2; ++pass) {
          if (container) {
            ps_pouch_compaction_result result;
            ok(ps_pouch_state_compact(p, "bounds", &result, &e), &e);
            REQUIRE(!result.skipped && result.snapshot && result.records == 2 &&
                    (!pass || !result.metadata_bytes) && !result.body_bytes &&
                    !result.copied_bytes && !result.pending_sources);
          }
          lc_pouch_close(p);
          REQUIRE(live == 1);
          if (container)
            ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
          else
            ok(lc_pouch_open(path, &allocator, &o.logical, &p, &e), &e);
          ok(lc_pouch_state_read_metadata(p, "bounds", key, &r, &e), &e);
          REQUIRE(r.found && !r.has_body && r.version == 0 &&
                  r.index_seq == 1 && r.metadata_length == 5 &&
                  !memcmp(r.metadata, "bound", 5));
          lc_pouch_state_read_result_cleanup(&allocator, &r);
          key[body_key_bytes] = 0;
          ok(lc_pouch_state_read_metadata(p, "bounds", key, &r, &e), &e);
          REQUIRE(!r.found);
          lc_pouch_state_read_result_cleanup(&allocator, &r);
          key[body_key_bytes] = 'k';
        }
        lc_pouch_close(p);
        REQUIRE(live == 1);
      }
  lc_free_with_allocator(&allocator, key);
  REQUIRE(live == 0);
  lc_error_cleanup(&e);
}
static size_t read_length(unsigned index) {
  return index == 0 ? 0 : index == 1 ? 65569 : 17 + index;
}
static void seed_reads(lc_pouch *p, size_t count, lc_error *e) {
  lc_pouch_state_write_options o = {0};
  lc_pouch_state_write_result w = {0};
  char key[16];
  o.has_metadata = 1;
  o.metadata = (const unsigned char *)"before";
  o.metadata_length = 6;
  o.content_type = "application/test";
  for (size_t i = 0; i < count; ++i) {
    input in = source(read_length((unsigned)i), (unsigned char)(10 + i));
    snprintf(key, sizeof(key), "k%02u", (unsigned)i);
    ok(put(p, "reads", key, &in, &o, &w, e), e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
  }
}
typedef struct read_view {
  lc_pouch *pouch;
  const char *const *keys;
  size_t count, calls;
  unsigned seen;
  int bodies, mutate, repeated, stop;
  lc_source *saved;
} read_view;
static unsigned read_index(const char *key) {
  char *end;
  unsigned long index;
  REQUIRE(key[0] == 'k');
  index = strtoul(key + 1, &end, 10);
  REQUIRE(!*end && index < 12);
  return (unsigned)index;
}
static void mutate_reads(read_view *view, lc_error *e) {
  lc_pouch_state_write_result w = {0};
  input in = source(97, 201);
  ok(put(view->pouch, "reads", "k05", &in, NULL, &w, e), e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  ok(lc_pouch_state_delete(view->pouch, "reads", "k11", NULL, &w, e), e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  in = source(31, 99);
  ok(put(view->pouch, "reads", "k12", &in, NULL, &w, e), e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
}
static int read_many_visit(const char *key, const lc_pouch_state_read_result *r,
                           void *context, lc_error *e) {
  read_view *view = context;
  REQUIRE(view->calls < view->count && !strcmp(key, view->keys[view->calls]));
  if (!view->calls && view->mutate)
    mutate_reads(view, e);
  ++view->calls;
  if (strcmp(key, "missing") && strcmp(key, "meta") && strcmp(key, "k03")) {
    unsigned index = read_index(key);
    REQUIRE(r->found && r->has_body && r->body && r->version == 1 &&
            r->bytes == read_length(index) && r->metadata_length == 6 &&
            !memcmp(r->metadata, "before", 6) && r->content_type &&
            !strcmp(r->content_type, "application/test"));
    drain(r->body, read_length(index), (unsigned char)(10 + index), e);
    ok(r->body->reset(r->body, e), e);
    drain(r->body, read_length(index), (unsigned char)(10 + index), e);
  } else
    REQUIRE(!r->found && !r->body && !r->has_body);
  return view->stop ? LC_POUCH_STATE_READ_MANY_STOP : LC_OK;
}
static int read_summary(const lc_pouch_state_scan_summary_entry *entry,
                        void *context, lc_error *e) {
  read_view *view = context;
  unsigned index = read_index(entry->key);
  REQUIRE(!(view->seen & (1U << index)) && index != 3 && entry->version == 1 &&
          entry->bytes == read_length(index) && entry->content_type &&
          !strcmp(entry->content_type, "application/test") && entry->etag);
  if (view->seen)
    REQUIRE(view->seen < (1U << index));
  view->seen |= 1U << index;
  if (!view->calls && view->mutate)
    mutate_reads(view, e);
  ++view->calls;
  if (view->bodies)
    for (int repeat = 0; repeat <= view->repeated; ++repeat) {
      lc_pouch_state_read_result r = {0};
      ok(lc_pouch_state_scan_summary_read_body(view->pouch, "reads", entry,
                                               repeat, &r, e),
         e);
      REQUIRE(r.found && r.has_body && r.version == 1 &&
              r.bytes == read_length(index) && r.metadata_length == 6 &&
              !memcmp(r.metadata, "before", 6));
      if (index == 11 && !view->saved && view->mutate) {
        view->saved = r.body;
        r.body = NULL;
      } else {
        drain(r.body, read_length(index), (unsigned char)(10 + index), e);
        ok(r.body->reset(r.body, e), e);
        drain(r.body, read_length(index), (unsigned char)(10 + index), e);
      }
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      /* The row remains borrowed for the complete visitor, including after
       * body-result cleanup and a second independent body open. */
      REQUIRE(!strcmp(entry->content_type, "application/test") &&
              strlen(entry->etag) == 64 &&
              (entry->descriptor == NULL || entry->descriptor[0]));
    }
  return view->stop;
}
static int read_metadata_visit(const lc_pouch_state_visit_entry *entry,
                               void *context, lc_error *e) {
  read_view *view = context;
  (void)e;
  REQUIRE(entry->metadata_length == 6 && !memcmp(entry->metadata, "before", 6));
  if (!strcmp(entry->key, "meta"))
    REQUIRE(!entry->has_payload && entry->version == 0);
  else {
    unsigned index = read_index(entry->key);
    REQUIRE(index != 3 && entry->has_payload && entry->version == 1);
  }
  ++view->calls;
  return LC_OK;
}
static void reads(const char *path, const char *directory) {
  static const char *const keys[] = {"k01",  "missing", "k00", "k05", "k03",
                                     "meta", "k01",     "k11", "k10", "k09",
                                     "k08",  "k07",     "k06", "k04"};
  lc_error e;
  lc_error_init(&e);
  for (int multifile = 0; multifile < 2; ++multifile)
    for (int transform = 0; transform < 4; ++transform)
      for (int sync = 0; sync < 2; ++sync)
        for (int phase = 0; phase < 3; ++phase) {
          ps_pouch_state_options o = options(transform, sync);
          io_fault f = {0};
          ps_io io = {&f, io_read, io_write, io_sync, io_reserve, NULL};
          lc_pouch *p = NULL;
          lc_pouch_state_write_options metadata = {0};
          lc_pouch_state_write_result w = {0};
          lc_pouch_state_scan_summaries_result page = {0};
          lc_pouch_state_scan_summaries_result next_page = {0};
          read_view view = {0};
          char native[1400];
          const char *store = path;
          o.logical.segment_target_bytes = 1;
          o.io = &io;
          if (multifile) {
            snprintf(native, sizeof(native), "%s/native-%d-%d-%d", directory,
                     transform, sync, phase);
            store = native;
            ok(lc_pouch_open(store, &allocator, &o.logical, &p, &e), &e);
          } else
            ok(ps_pouch_state_open(store, 1, &allocator, &o, &p, &e), &e);
          seed_reads(p, 12, &e);
          ok(lc_pouch_state_delete(p, "reads", "k03", NULL, &w, &e), &e);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          metadata.has_metadata = 1;
          metadata.metadata = (const unsigned char *)"before";
          metadata.metadata_length = 6;
          ok(lc_pouch_state_update_metadata(p, "reads", "meta", &metadata, &w,
                                            &e),
             &e);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          view.pouch = p;
          view.keys = keys;
          view.count = sizeof(keys) / sizeof(keys[0]);
          if (phase == 0) {
            ok(lc_pouch_state_read_many(p, "reads", keys, view.count,
                                        read_many_visit, &view, &e),
               &e);
            REQUIRE(view.calls == view.count);
            view.calls = 0;
            view.stop = 1;
            ok(lc_pouch_state_read_many_cached(p, "reads", keys, view.count,
                                               read_many_visit, &view, &e),
               &e);
            REQUIRE(view.calls == 1);
            view.calls = 0;
            view.stop = 0;
            view.mutate = 1;
            ok(lc_pouch_state_read_many_cached(p, "reads", keys, view.count,
                                               read_many_visit, &view, &e),
               &e);
            REQUIRE(view.calls == view.count);
          } else if (phase == 1) {
            view.mutate = view.bodies = view.repeated = 1;
            ok(lc_pouch_state_scan_summaries(p, "reads", NULL, 0, read_summary,
                                             &view, &page, &e),
               &e);
            REQUIRE(view.calls == 11 && view.seen == (4095U ^ 8U) &&
                    !page.truncated && !page.next_start_after && view.saved);
          } else {
            size_t read_bytes = f.read_bytes;
            __atomic_store_n(&measured_max, 0, __ATOMIC_RELAXED);
            __atomic_store_n(&measure, 1, __ATOMIC_RELAXED);
            int rc = lc_pouch_state_scan_summaries(
                p, "reads", NULL, 4, read_summary, &view, &page, &e);
            __atomic_store_n(&measure, 0, __ATOMIC_RELAXED);
            ok(rc, &e);
            REQUIRE(view.calls == 4 && page.truncated &&
                    !strcmp(page.next_start_after, "k04"));
            if (!multifile)
              REQUIRE(f.read_bytes == read_bytes &&
                      __atomic_load_n(&measured_max, __ATOMIC_RELAXED) <
                          PS_CHUNK);
            view.calls = 0;
            view.seen = 0;
            ok(lc_pouch_state_scan_summaries(p, "reads", page.next_start_after,
                                             4, read_summary, &view, &next_page,
                                             &e),
               &e);
            REQUIRE(view.calls == 4 && view.seen == (32U | 64U | 128U | 256U));
            REQUIRE(next_page.truncated &&
                    !strcmp(next_page.next_start_after, "k08"));
            lc_pouch_state_scan_summaries_result_cleanup(&allocator,
                                                         &next_page);
            lc_pouch_state_scan_summaries_result_cleanup(&allocator, &page);
            view.calls = 0;
            ok(lc_pouch_state_visit(p, "reads", read_metadata_visit, &view, &e),
               &e);
            REQUIRE(view.calls == 12);
            view.calls = 0;
            ok(lc_pouch_state_visit_prefix(p, "reads", "k0",
                                           read_metadata_visit, &view, &e),
               &e);
            REQUIRE(view.calls == 9);
            view.calls = 0;
            view.seen = 0;
            view.stop = LC_POUCH_STATE_READ_MANY_STOP;
            REQUIRE(lc_pouch_state_scan_summaries(
                        p, "reads", NULL, 4, read_summary, &view, &page, &e) ==
                    LC_POUCH_STATE_READ_MANY_STOP);
            REQUIRE(view.calls == 1 && !page.truncated &&
                    !page.next_start_after);
            view.calls = 0;
            view.seen = 0;
            view.stop = 0;
            ok(lc_pouch_state_scan_summaries(p, "reads", "k99", 4, read_summary,
                                             &view, &page, &e),
               &e);
            REQUIRE(view.calls == 0 && !page.truncated &&
                    !page.next_start_after);
            {
              const char *bad[] = {"k01", NULL};
              REQUIRE(lc_pouch_state_read_many(p, "reads", bad, 2,
                                               read_many_visit, &view,
                                               &e) == LC_ERR_INVALID);
              REQUIRE(view.calls == 0);
              clear(&e);
            }
            ok(lc_pouch_state_read_many(p, "reads", NULL, 0, read_many_visit,
                                        &view, &e),
               &e);
            REQUIRE(view.calls == 0);
          }
          lc_pouch_state_scan_summaries_result_cleanup(&allocator, &page);
          if (!multifile)
            one_file(directory);
          lc_pouch_close(p);
          if (view.saved) {
            drain(view.saved, read_length(11), 21, &e);
            ok(view.saved->reset(view.saved, &e), &e);
            drain(view.saved, read_length(11), 21, &e);
            view.saved->close(view.saved);
          }
          REQUIRE(live == 0);
          if (!multifile)
            REQUIRE(unlink(store) == 0);
        }
  lc_error_cleanup(&e);
}
static int consume_read(lc_source *source, unsigned index, lc_error *e) {
  unsigned char bytes[997];
  size_t offset = 0, got;
  while ((got = source->read(source, bytes, sizeof(bytes), e)) != 0) {
    REQUIRE(got <= read_length(index) - offset);
    for (size_t i = 0; i < got; ++i)
      REQUIRE(bytes[i] == byte_at(offset + i, (unsigned char)(10 + index)));
    offset += got;
  }
  if (e->code != LC_OK)
    return e->code;
  REQUIRE(offset == read_length(index));
  return LC_OK;
}
static int fault_read_many(const char *key, const lc_pouch_state_read_result *r,
                           void *context, lc_error *e) {
  read_view *view = context;
  unsigned index = read_index(key);
  ++view->calls;
  REQUIRE(index < 4 && r->found && r->has_body && r->body && r->version == 1 &&
          r->metadata_length == 6 && !memcmp(r->metadata, "before", 6));
  return consume_read(r->body, index, e);
}
static int fault_read_summary(const lc_pouch_state_scan_summary_entry *entry,
                              void *context, lc_error *e) {
  read_view *view = context;
  unsigned index = read_index(entry->key);
  ++view->calls;
  REQUIRE(index < 4 && entry->version == 1);
  if (view->bodies)
    for (int repeat = 0; repeat < 2; ++repeat) {
      lc_pouch_state_read_result r = {0};
      int rc = lc_pouch_state_scan_summary_read_body(view->pouch, "reads",
                                                     entry, repeat, &r, e);
      if (rc == LC_OK) {
        REQUIRE(r.found && r.has_body && r.version == 1 &&
                r.metadata_length == 6 && !memcmp(r.metadata, "before", 6));
        rc = consume_read(r.body, index, e);
      }
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      if (rc != LC_OK)
        return rc;
      REQUIRE(strlen(entry->etag) == 64 &&
              !strcmp(entry->content_type, "application/test"));
    }
  return LC_OK;
}
static int fault_read_metadata(const lc_pouch_state_visit_entry *entry,
                               void *context, lc_error *e) {
  read_view *view = context;
  (void)e;
  REQUIRE(read_index(entry->key) < 4 && entry->has_payload &&
          entry->version == 1 && entry->metadata_length == 6 &&
          !memcmp(entry->metadata, "before", 6));
  ++view->calls;
  return LC_OK;
}
static int run_read(lc_pouch *p, int phase, size_t *calls, lc_error *e) {
  static const char *const keys[] = {"k01", "k00", "k02", "k03", "k01",
                                     "k02", "k00", "k01", "k03", "k02"};
  read_view view = {0};
  lc_pouch_state_scan_summaries_result page = {0};
  int rc;
  view.pouch = p;
  if (phase == 5 || phase == 6) {
    lc_pouch_generation sequence = 99;
    *calls = 0;
    rc = phase == 5 ? lc_pouch_state_index_seq(p, "reads", &sequence, e)
                    : lc_pouch_state_query_index_seq(p, "reads", &sequence, e);
    REQUIRE(sequence == (rc == LC_OK ? 4 : 0));
    return rc;
  }
  if (phase == 0)
    rc = lc_pouch_state_read_many(p, "reads", keys, 10, fault_read_many, &view,
                                  e);
  else if (phase == 1)
    rc = lc_pouch_state_read_many_cached(p, "reads", keys, 10, fault_read_many,
                                         &view, e);
  else if (phase == 4)
    rc = lc_pouch_state_visit_prefix(p, "reads", "k", fault_read_metadata,
                                     &view, e);
  else {
    view.bodies = phase == 3;
    rc = lc_pouch_state_scan_summaries(p, "reads", NULL, 0, fault_read_summary,
                                       &view, &page, e);
    lc_pouch_state_scan_summaries_result_cleanup(&allocator, &page);
  }
  *calls = view.calls;
  if (rc == LC_OK)
    REQUIRE(view.calls == (phase < 2 ? 10U : 4U));
  return rc;
}
static ssize_t read_fail(void *context, int fd, void *bytes, size_t n,
                         off_t at) {
  io_fault *f = context;
  if (io_fails(f))
    return -1;
  return pread(fd, bytes, n, at);
}
static size_t read_failure_case(const char *path, size_t nth, int phase,
                                int cold, int use_io, int transform) {
  ps_pouch_state_options o = options(transform, 0);
  io_fault f = {0};
  ps_io io = {&f, read_fail, io_write, io_sync, io_reserve, NULL};
  lc_pouch *p = NULL;
  lc_error e;
  size_t count, calls;
  int rc;
  lc_error_init(&e);
  o.io = &io;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  seed_reads(p, 4, &e);
  if (cold) {
    lc_pouch_close(p);
    REQUIRE(live == 0);
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  }
  if (use_io) {
    f.calls = 0;
    f.fail = nth;
    f.armed = 1;
  } else {
    allocation = 0;
    fail_at = nth;
    __atomic_store_n(&armed, 1, __ATOMIC_RELEASE);
  }
  rc = run_read(p, phase, &calls, &e);
  count = use_io ? f.calls : allocation;
  __atomic_store_n(&armed, 0, __ATOMIC_RELEASE);
  f.armed = 0;
  REQUIRE(rc == LC_OK || rc == (use_io ? LC_ERR_TRANSPORT : LC_ERR_NOMEM));
  if (nth == SIZE_MAX)
    ok(rc, &e);
  clear(&e);
  if (use_io && rc != LC_OK) {
    REQUIRE(p->storage.ops->check(p->storage.context, &e) == LC_ERR_TRANSPORT);
    clear(&e);
    lc_pouch_close(p);
    REQUIRE(live == 0);
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  }
  ok(run_read(p, phase, &calls, &e), &e);
  for (unsigned i = 0; i < 4; ++i) {
    char key[16];
    snprintf(key, sizeof(key), "k%02u", i);
    read_value(p, "reads", key, read_length(i), (unsigned char)(10 + i), 1, &e);
  }
  lc_pouch_close(p);
  REQUIRE(live == 0 && unlink(path) == 0);
  lc_error_cleanup(&e);
  return count;
}
static void read_faults(const char *path, int use_io) {
  size_t total = 0;
  fixture_barriers_model(1);
  for (int transform = 0; transform <= 3; transform += 3)
    for (int cold = 0; cold < 2; ++cold)
      for (int phase = 0; phase < 7; ++phase) {
        size_t count =
            read_failure_case(path, SIZE_MAX, phase, cold, use_io, transform);
        for (size_t n = 1; n <= count; ++n)
          (void)read_failure_case(path, n, phase, cold, use_io, transform);
        total += count;
      }
  fixture_barriers_model(0);
  printf("container read %s failure sites: %lu\n",
         use_io ? "I/O" : "allocation", (unsigned long)total);
}
typedef struct read_job {
  gate held;
  read_view view;
  int phase, rc;
} read_job;
static void hold_read(read_job *job) {
  if (job->view.calls)
    return;
  pthread_mutex_lock(&job->held.mutex);
  job->held.entered = 1;
  pthread_cond_broadcast(&job->held.changed);
  while (!job->held.released)
    pthread_cond_wait(&job->held.changed, &job->held.mutex);
  pthread_mutex_unlock(&job->held.mutex);
}
static int held_read_many(const char *key, const lc_pouch_state_read_result *r,
                          void *context, lc_error *e) {
  read_job *job = context;
  hold_read(job);
  return fault_read_many(key, r, &job->view, e);
}
static int held_read_summary(const lc_pouch_state_scan_summary_entry *entry,
                             void *context, lc_error *e) {
  read_job *job = context;
  hold_read(job);
  return fault_read_summary(entry, &job->view, e);
}
static void *run_read_job(void *context) {
  read_job *job = context;
  static const char *const keys[] = {"k01", "k02", "k03", "k00"};
  lc_pouch_state_scan_summaries_result page = {0};
  lc_error e;
  lc_error_init(&e);
  if (job->phase == 0)
    job->rc = lc_pouch_state_read_many(job->view.pouch, "reads", keys, 4,
                                       held_read_many, job, &e);
  else if (job->phase == 1)
    job->rc = lc_pouch_state_read_many_cached(job->view.pouch, "reads", keys, 4,
                                              held_read_many, job, &e);
  else
    job->rc = lc_pouch_state_scan_summaries(job->view.pouch, "reads", NULL, 0,
                                            held_read_summary, job, &page, &e);
  lc_pouch_state_scan_summaries_result_cleanup(&allocator, &page);
  lc_error_cleanup(&e);
  return NULL;
}
static void read_concurrency(const char *path, const char *directory) {
  for (int transform = 0; transform <= 3; transform += 3)
    for (int sync = 0; sync < 2; ++sync)
      for (int phase = 0; phase < 4; ++phase) {
        ps_pouch_state_options o = options(transform, sync);
        lc_pouch *p = NULL;
        lc_pouch_state_write_result w = {0};
        lc_pouch_state_read_result r = {0};
        read_job job = {0};
        pthread_t thread;
        input in = source(97, 201);
        lc_error e;
        lc_error_init(&e);
        o.logical.segment_target_bytes = 1;
        ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
        seed_reads(p, 4, &e);
        REQUIRE(pthread_mutex_init(&job.held.mutex, NULL) == 0);
        REQUIRE(pthread_cond_init(&job.held.changed, NULL) == 0);
        job.phase = phase;
        job.view.pouch = p;
        job.view.bodies = phase == 2;
        REQUIRE(pthread_create(&thread, NULL, run_read_job, &job) == 0);
        pthread_mutex_lock(&job.held.mutex);
        while (!job.held.entered)
          pthread_cond_wait(&job.held.changed, &job.held.mutex);
        pthread_mutex_unlock(&job.held.mutex);
        ok(put(p, "reads", "k01", &in, NULL, &w, &e), &e);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        ok(lc_pouch_state_delete(p, "reads", "k03", NULL, &w, &e), &e);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        in = source(31, 99);
        ok(put(p, "peer", "key", &in, NULL, &w, &e), &e);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        pthread_mutex_lock(&job.held.mutex);
        job.held.released = 1;
        pthread_cond_broadcast(&job.held.changed);
        pthread_mutex_unlock(&job.held.mutex);
        REQUIRE(pthread_join(thread, NULL) == 0);
        ok(job.rc, &e);
        REQUIRE(job.view.calls == 4);
        read_value(p, "reads", "k01", 97, 201, 2, &e);
        read_value(p, "peer", "key", 31, 99, 1, &e);
        ok(lc_pouch_state_read_metadata(p, "reads", "k03", &r, &e), &e);
        REQUIRE(!r.found);
        lc_pouch_state_read_result_cleanup(&allocator, &r);
        one_file(directory);
        lc_pouch_close(p);
        REQUIRE(live == 0 && unlink(path) == 0);
        REQUIRE(pthread_cond_destroy(&job.held.changed) == 0);
        REQUIRE(pthread_mutex_destroy(&job.held.mutex) == 0);
        lc_error_cleanup(&e);
      }
}
static void validation(const char *path) {
  lc_error e;
  lc_error_init(&e);
  for (int bad = 0; bad < 7; ++bad) {
    ps_pouch_state_options o = options(0, 0);
    lc_pouch *p = NULL;
    int expected = LC_ERR_UNSUPPORTED;
    if (bad == 1)
      o.logical.background_compaction_enabled = 1;
    if (bad == 2)
      o.logical.query_indexing_enabled = 1;
    if (bad == 3) {
      o.logical.single_writer_set = 1;
      o.logical.single_writer = 0;
    }
    if (bad == 4)
      o.logical.queue_watch = 1;
    if (bad == 5)
      o.logical.crypto_generate_key_file = 1;
    if (bad == 6) {
      o.logical.compression = "unknown";
      expected = LC_ERR_INVALID;
    }
    if (bad == 0 || bad == 1 || bad == 2 || bad == 3 || bad == 4) {
      ok(ps_pouch_state_open(path, 1, &allocator, bad ? &o : NULL, &p, &e), &e);
      REQUIRE(p &&
              (bad == 1               ? p->compaction_thread_started
               : bad == 0 || bad == 2 ? p->indexer_thread_started
               : bad == 3 ? lc_pouch_supports_concurrent_writes(p)
                          : p->queue_watch_enabled &&
                                !strcmp(p->queue_watch_mode, "inprocess")));
      lc_pouch_close(p);
      REQUIRE(!live && !unlink(path));
      continue;
    }
    REQUIRE(ps_pouch_state_open(path, 1, &allocator, bad ? &o : NULL, &p, &e) ==
            expected);
    REQUIRE(!p && live == 0 && access(path, F_OK) != 0);
    clear(&e);
  }
  lc_error_cleanup(&e);
}
static int checkpoint_locked(void *context, lc_error *e) {
  return ps_namespace_checkpoint_flush(context, e);
}
static int replay_snapshot(void *context, lc_pouch_storage_visit_fn visit,
                           void *visitor, lc_error *e) {
  return ps_namespace_view_visit(context, 0, visit, visitor, e);
}
static int projection_object(const lc_pouch_state_visit_entry *entry,
                             void *context, lc_error *e) {
  unsigned int *seen = context;
  (void)e;
  if (!strcmp(entry->key, "object")) {
    REQUIRE(entry->object_record && entry->has_payload);
    *seen |= 1U;
  } else {
    REQUIRE(!strcmp(entry->key, "state") && !entry->object_record);
    *seen |= 2U;
  }
  return LC_OK;
}
static void snapshots(const char *path, const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int crypto = 0; crypto < 4; ++crypto)
    for (int sync = 0; sync < 2; ++sync) {
      ps_pouch_state_options o = options(crypto, sync);
      lc_pouch *p = NULL;
      lc_pouch_state_write_result w = {0};
      ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
      input in = source(65569, 37);
      ok(put(p, "snapshot", "key", &in, NULL, &w, &e), &e);
      REQUIRE(w.version == 1 && w.index_seq == 1);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      void *handle = NULL;
      ok(p->storage.ops->namespace_open(p->storage.context, "snapshot", 0,
                                        &handle, &e),
         &e);
      ps_namespace *ns = handle;
      ok(lc_pouch_state_with_namespace_lock(p, "snapshot", checkpoint_locked,
                                            ns, &e),
         &e);
      p->storage.ops->namespace_close(p->storage.context, ns);
      lc_pouch_close(p);
      REQUIRE(live == 0);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      read_value(p, "snapshot", "key", 65569, 37, 1, &e);
      ok(p->storage.ops->namespace_open(p->storage.context, "snapshot", 0,
                                        &handle, &e),
         &e);
      ns = handle;
      REQUIRE(ps_namespace_reclaim(ns, PS_CATALOG_SEGMENT, 1, &e) ==
              LC_ERR_INVALID);
      clear(&e);
      lc_pouch_state_write_options meta = {0};
      meta.has_metadata = 1;
      meta.metadata = (const unsigned char *)"snapshot metadata";
      meta.metadata_length = 17;
      ok(lc_pouch_state_update_metadata(p, "snapshot", "key", &meta, &w, &e),
         &e);
      REQUIRE(w.version == 1 && w.index_seq == 2);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      p->storage.ops->namespace_close(p->storage.context, ns);
      lc_pouch_close(p);
      REQUIRE(live == 0);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      read_value(p, "snapshot", "key", 65569, 37, 1, &e);
      lc_pouch_state_read_result r = {0};
      ok(lc_pouch_state_read_metadata(p, "snapshot", "key", &r, &e), &e);
      REQUIRE(r.metadata_length == 17 &&
              !memcmp(r.metadata, "snapshot metadata", 17));
      lc_pouch_state_read_result_cleanup(&allocator, &r);
      in = source(31, 71);
      ok(put(p, "snapshot", "key", &in, NULL, &w, &e), &e);
      REQUIRE(w.version == 2 && w.index_seq == 3);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      read_value(p, "snapshot", "key", 31, 71, 2, &e);
      ok(p->storage.ops->namespace_open(p->storage.context, "snapshot", 0,
                                        &handle, &e),
         &e);
      ps_namespace_status status;
      ok(ps_namespace_status_get(handle, &status, &e), &e);
      REQUIRE(status.checkpoint_epoch && status.covered_segment == 1 &&
              status.segments >= 1);
      p->storage.ops->namespace_close(p->storage.context, handle);
      one_file(directory);
      lc_pouch_close(p);
      REQUIRE(live == 0 && unlink(path) == 0);
    }
  /* The same reference writer serves native clean-close projections. Internal
   * objects must retain their classification after that projection is loaded.
   */
  for (int sync = 0; sync < 2; ++sync) {
    char native[1400];
    REQUIRE(snprintf(native, sizeof(native), "%s/native-projection-%d",
                     directory, sync) > 0);
    ps_pouch_state_options o = options(0, sync);
    lc_pouch *p = NULL;
    lc_pouch_state_write_options object = {0};
    object.object_record = 1;
    lc_pouch_state_write_result w = {0};
    ok(lc_pouch_open(native, &allocator, &o.logical, &p, &e), &e);
    input in = source(65569, 55);
    ok(put(p, "projection", "object", &in, &object, &w, &e), &e);
    REQUIRE(w.index_seq == 1);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    in = source(31, 56);
    ok(put(p, "projection", "state", &in, NULL, &w, &e), &e);
    REQUIRE(w.index_seq == 2);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    unsigned int seen = 0;
    ok(lc_pouch_state_visit(p, "projection", projection_object, &seen, &e), &e);
    REQUIRE(seen == 3);
    lc_pouch_close(p);
    REQUIRE(live == 0);
    ok(lc_pouch_open(native, &allocator, &o.logical, &p, &e), &e);
    seen = 0;
    ok(lc_pouch_state_visit(p, "projection", projection_object, &seen, &e), &e);
    REQUIRE(seen == 3);
    read_value(p, "projection", "object", 65569, 55, 1, &e);
    in = source(31, 57);
    ok(put(p, "projection", "state", &in, NULL, &w, &e), &e);
    REQUIRE(w.index_seq == 3 && w.version == 2);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    lc_pouch_close(p);
    REQUIRE(live == 0);
  }
  lc_error_cleanup(&e);
}
typedef struct projected_check {
  size_t count;
  int newer;
  char protected_leaf[64];
} projected_check;
static int check_projected(void *context, const lc_pouch_state_entry *r,
                           lc_error *e) {
  projected_check *c = context;
  (void)e;
  size_t ordinal = c->count++;
  REQUIRE(r->seen && r->has_query_index_seq);
  if (!ordinal) {
    REQUIRE(r->control && r->record_type == 6);
    REQUIRE(r->version == (c->newer ? 14 : 11) && r->index_seq == r->version &&
            r->query_index_seq == (c->newer ? 13 : 10));
    return LC_OK;
  }
  REQUIRE(!r->control);
  if (ordinal == 1) {
    REQUIRE(!strcmp(r->key, "a-state") && r->found && r->payload_span.present);
    if (r->version != (c->newer ? 3 : 2) ||
        r->index_seq != (c->newer ? 12 : 6) ||
        r->query_index_seq != (c->newer ? 12 : 5))
      fprintf(
          stderr,
          "projection a-state: version=%llu index=%llu query=%llu type=%u\n",
          (unsigned long long)r->version, (unsigned long long)r->index_seq,
          (unsigned long long)r->query_index_seq, r->record_type);
    REQUIRE(r->version == (c->newer ? 3 : 2) &&
            r->index_seq == (c->newer ? 12 : 6) &&
            r->query_index_seq == (c->newer ? 12 : 5));
  } else if (ordinal == 2) {
    REQUIRE(!strcmp(r->key, "l-placeholder") && r->found &&
            !r->payload_span.present && !r->version && r->index_seq == 11 &&
            !r->query_index_seq);
    REQUIRE(r->has_query_hidden && r->query_hidden && r->metadata_length == 5 &&
            !memcmp(r->metadata, "lease", 5));
  } else if (ordinal == 3) {
    REQUIRE(!strcmp(r->key, "m-delete") && !r->found &&
            !r->payload_span.present && r->version == 2 && r->index_seq == 8 &&
            r->query_index_seq == 8);
  } else if (ordinal == 4) {
    REQUIRE(!strcmp(r->key, "n-state") && r->found && r->payload_span.present &&
            !r->bytes && r->version == 1 && r->index_seq == 10 &&
            r->query_index_seq == 10);
  } else if (c->newer && ordinal == 5) {
    REQUIRE(!strcmp(r->key, "tail") && r->found && r->version == 1 &&
            r->index_seq == 13 && r->query_index_seq == 13);
  } else {
    REQUIRE(ordinal == (c->newer ? 6 : 5));
    REQUIRE(!strcmp(r->key, "z-object") && r->found && r->record_type == 7 &&
            r->version == 2 && r->index_seq == (c->newer ? 14 : 9) &&
            !r->query_index_seq && r->bytes == 1048601);
    REQUIRE(strlen(r->payload_span.container_leaf) < sizeof(c->protected_leaf));
    strcpy(c->protected_leaf, r->payload_span.container_leaf);
    if (c->newer)
      REQUIRE(r->metadata_length == 11 &&
              !memcmp(r->metadata, "tail-object", 11));
  }
  return LC_OK;
}
static void projection_put(lc_pouch *p, const char *key, size_t bytes,
                           unsigned char seed, int object,
                           lc_pouch_generation sequence, lc_error *e) {
  lc_pouch_state_write_options o = {0};
  lc_pouch_state_write_result w = {0};
  input in = source(bytes, seed);
  o.object_record = object;
  ok(put(p, "projection", key, &in, &o, &w, e), e);
  REQUIRE(w.index_seq == sequence);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
}
static void projection_meta(lc_pouch *p, const char *key, const char *value,
                            int hidden, lc_pouch_generation sequence,
                            lc_error *e) {
  lc_pouch_state_write_options o = {0};
  lc_pouch_state_write_result w = {0};
  o.has_metadata = 1;
  o.metadata = (const unsigned char *)value;
  o.metadata_length = strlen(value);
  o.has_query_hidden = hidden;
  o.query_hidden = hidden;
  ok(lc_pouch_state_update_metadata(p, "projection", key, &o, &w, e), e);
  REQUIRE(w.index_seq == sequence);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
}
static void projection_fixture(lc_pouch *p, lc_error *e) {
  projection_put(p, "a-state", 1048601, 30, 0, 1, e);
  projection_put(p, "z-object", 65569, 32, 1, 2, e);
  projection_put(p, "m-delete", 31, 33, 0, 3, e);
  projection_meta(p, "l-placeholder", "lease", 1, 4, e);
  projection_put(p, "a-state", 65569, 34, 0, 5, e);
  projection_meta(p, "a-state", "state-meta", 0, 6, e);
  projection_meta(p, "z-object", "object-meta", 0, 7, e);
  lc_pouch_state_write_result w = {0};
  ok(lc_pouch_state_delete(p, "projection", "m-delete", NULL, &w, e), e);
  REQUIRE(w.index_seq == 8 && w.version == 2);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  projection_put(p, "z-object", 1048601, 35, 1, 9, e);
  projection_put(p, "n-state", 0, 36, 0, 10, e);
  projection_meta(p, "l-placeholder", "lease", 1, 11, e);
}
static void projection_readback(lc_pouch *p, lc_error *e) {
  read_value(p, "projection", "a-state", 31, 99, 3, e);
  read_value(p, "projection", "z-object", 1048601, 35, 2, e);
  read_value(p, "projection", "n-state", 0, 36, 1, e);
  read_value(p, "projection", "tail", 31, 77, 1, e);
  lc_pouch_state_read_result r = {0};
  ok(lc_pouch_state_read_metadata(p, "projection", "m-delete", &r, e), e);
  REQUIRE(!r.found);
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  ok(lc_pouch_state_read_metadata(p, "projection", "l-placeholder", &r, e), e);
  REQUIRE(r.found && !r.has_body && !r.version && r.query_hidden &&
          r.metadata_length == 5 && !memcmp(r.metadata, "lease", 5));
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  ok(lc_pouch_state_read_metadata(p, "projection", "z-object", &r, e), e);
  REQUIRE(r.metadata_length == 11 && !memcmp(r.metadata, "tail-object", 11));
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  lc_pouch_generation seq;
  ok(lc_pouch_state_index_seq(p, "projection", &seq, e), e);
  REQUIRE(seq == 14);
  ok(lc_pouch_state_query_index_seq(p, "projection", &seq, e), e);
  REQUIRE(seq == 13);
}
static int projection_cold_object(const lc_pouch_state_visit_entry *entry,
                                  void *context, lc_error *e) {
  (void)e;
  if (!strcmp(entry->key, "z-object")) {
    REQUIRE(entry->object_record && entry->has_payload);
    ++*(unsigned int *)context;
  }
  return LC_OK;
}
static void projection(const char *path, const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int crypto = 0; crypto < 4; ++crypto)
    for (int sync = 0; sync < 2; ++sync) {
      io_fault f = {0};
      ps_io io = {&f, io_read, io_write, io_sync, io_reserve, NULL};
      ps_pouch_state_options o = options(crypto, sync);
      o.io = &io;
      lc_pouch *p = NULL;
      ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
      projection_fixture(p, &e);
      lc_pouch_state_read_result pinned = {0};
      ok(lc_pouch_state_read(p, "projection", "a-state", &pinned, &e), &e);
      REQUIRE(pinned.version == 2);
      void *handle = NULL;
      ok(p->storage.ops->namespace_open(p->storage.context, "projection", 0,
                                        &handle, &e),
         &e);
      ps_namespace *ns = handle;
      ps_namespace_view *view = NULL;
      ok(ps_namespace_view_open(ns, &view, &e), &e);
      lc_pouch_state_snapshot *captured = NULL;
      size_t before = f.read_bytes;
      measured_max = 0;
      __atomic_store_n(&measure, 1, __ATOMIC_RELEASE);
      int rc = lc_pouch_state_snapshot_capture(p, replay_snapshot, view,
                                               &captured, &e);
      __atomic_store_n(&measure, 0, __ATOMIC_RELEASE);
      ok(rc, &e);
      REQUIRE(measured_max < 65536);
      if (!crypto)
        REQUIRE(f.read_bytes - before < PS_MIB / 2);
      projected_check c = {0};
      ok(lc_pouch_state_snapshot_visit(captured, check_projected, &c, &e), &e);
      REQUIRE(c.count == 6);
      /* These later records are outside the capture. The newer object META
       * still refers to an original covered body, which must stay bound. */
      projection_put(p, "a-state", 31, 99, 0, 12, &e);
      projection_put(p, "tail", 31, 77, 0, 13, &e);
      projection_meta(p, "z-object", "tail-object", 0, 14, &e);
      projected_check unchanged = {0};
      ok(lc_pouch_state_snapshot_visit(captured, check_projected, &unchanged,
                                       &e),
         &e);
      REQUIRE(unchanged.count == 6);
      ok(lc_pouch_state_with_namespace_lock(p, "projection", checkpoint_locked,
                                            ns, &e),
         &e);
      ps_namespace_view_close(view);

      drain(pinned.body, 65569, 34, &e);
      lc_pouch_state_read_result_cleanup(&allocator, &pinned);
      uint64_t closed, pending;
      ok(ps_namespace_reap(ns, &closed, &pending, &e), &e);
      REQUIRE(!pending);
      p->storage.ops->namespace_close(p->storage.context, ns);
      lc_pouch_close(p);
      /* The immutable metadata capture owns its fields independently. */
      unchanged.count = 0;
      ok(lc_pouch_state_snapshot_visit(captured, check_projected, &unchanged,
                                       &e),
         &e);
      REQUIRE(unchanged.count == 6);
      lc_pouch_state_snapshot_close(captured);
      REQUIRE(live == 0);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      before = f.read_bytes;
      ok(p->storage.ops->namespace_open(p->storage.context, "projection", 0,
                                        &handle, &e),
         &e);
      /* Durable key coverage replaces canonical replay of the old multi-MiB
       * prefix. Required bodies retain their checksums and are read on demand.
       */
      REQUIRE(f.read_bytes - before < PS_MIB / 2);
      projection_readback(p, &e);
      ns = handle;
      ok(ps_namespace_view_open(ns, &view, &e), &e);
      ok(lc_pouch_state_snapshot_capture(p, replay_snapshot, view, &captured,
                                         &e),
         &e);
      c.count = 0;
      c.newer = 1;
      ok(lc_pouch_state_snapshot_visit(captured, check_projected, &c, &e), &e);
      REQUIRE(c.count == 7);
      lc_pouch_state_snapshot_close(captured);
      ps_namespace_view_close(view);
      ok(lc_pouch_state_with_namespace_lock(p, "projection", checkpoint_locked,
                                            ns, &e),
         &e);
      p->storage.ops->namespace_close(p->storage.context, ns);
      lc_pouch_close(p);
      REQUIRE(live == 0);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      projection_readback(p, &e);
      /* A cold object's checkpoint contains a body link. Later lease metadata
       * must inherit its object class without making the body publicly indexed.
       */
      projection_meta(p, "z-object", "cold-object", 0, 15, &e);
      ok(p->storage.ops->namespace_open(p->storage.context, "projection", 0,
                                        &handle, &e),
         &e);
      ok(lc_pouch_state_with_namespace_lock(p, "projection", checkpoint_locked,
                                            handle, &e),
         &e);
      p->storage.ops->namespace_close(p->storage.context, handle);
      lc_pouch_close(p);
      REQUIRE(live == 0);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      unsigned int objects = 0;
      ok(lc_pouch_state_visit(p, "projection", projection_cold_object, &objects,
                              &e),
         &e);
      REQUIRE(objects == 1);
      lc_pouch_generation query;
      ok(lc_pouch_state_query_index_seq(p, "projection", &query, &e), &e);
      REQUIRE(query == 13);
      read_value(p, "projection", "z-object", 1048601, 35, 2, &e);
      one_file(directory);
      lc_pouch_close(p);
      REQUIRE(live == 0 && unlink(path) == 0);
    }
  lc_error_cleanup(&e);
}
typedef struct capture_fixture {
  lc_pouch_state_entry *entries;
  char (*keys)[16];
  unsigned char (*metadata)[3];
  size_t count, fail_before;
} capture_fixture;
static void capture_fixture_open(capture_fixture *f) {
  memset(f, 0, sizeof(*f));
  f->entries = lc_calloc_with_allocator(&allocator, 85, sizeof(*f->entries));
  f->keys = lc_calloc_with_allocator(&allocator, 80, sizeof(*f->keys));
  f->metadata = lc_calloc_with_allocator(&allocator, 80, sizeof(*f->metadata));
  REQUIRE(f->entries && f->keys && f->metadata);
  f->count = 85;
  f->fail_before = SIZE_MAX;
  for (size_t i = 0; i < 80; ++i) {
    size_t key = 79 - i;
    REQUIRE(snprintf(f->keys[i], sizeof(f->keys[i]), "k%03u",
                     (unsigned int)key) > 0);
    f->metadata[i][0] = (unsigned char)key;
    f->metadata[i][2] = (unsigned char)(255 - key);
    lc_pouch_state_entry *r = &f->entries[i];
    r->key = f->keys[i];
    r->seen = r->found = 1;
    r->record_type = 1;
    r->version = 1;
    r->index_seq = key + 1;
    r->lifetime = key + 1;
    r->has_query_index_seq = !(key % 2);
    r->query_index_seq = key / 2;
    r->content_type = "application/x";
    r->etag = "etag";
    r->payload_context = "immutable-context";
    r->descriptor = "borrowed-descriptor";
    r->metadata = f->metadata[i];
    r->metadata_length = 3;
    r->bytes = r->cipher_bytes = 7;
    r->updated_at_unix = 1234;
    r->retention = 4321;
    r->has_query_hidden = 1;
    r->payload_span.present = r->has_record_ref = 1;
    r->payload_span.container_leaf = r->record_container_leaf =
        "seg-00000000000000000001.log";
    r->record_offset = r->payload_span.record_offset = key * 100;
    r->payload_span.payload_offset = key * 100 + 70;
    r->payload_span.payload_length = 7;
    r->payload_span.payload_crc = 12345;
  }
  f->entries[80] = f->entries[79];
  f->entries[80].version = 3;
  f->entries[80].index_seq = 100;
  f->entries[80].query_index_seq = 97;
  f->entries[81] = f->entries[80];
  f->entries[81].version = 2;
  f->entries[81].index_seq = 200;
  f->entries[81].query_index_seq = 199;
  f->entries[82] = f->entries[80];
  f->entries[82].index_seq = 99;
  f->entries[82].query_index_seq = 98;
  f->entries[83] = f->entries[80];
  f->entries[83].record_type = 4;
  f->entries[83].index_seq = 101;
  f->entries[83].has_query_index_seq = 0;
  f->entries[83].query_index_seq = 0;
  f->entries[84].seen = f->entries[84].control = 1;
  f->entries[84].key = "water";
  f->entries[84].record_type = 6;
  f->entries[84].version = f->entries[84].index_seq = 1000;
  f->entries[84].query_index_seq = 900;
}
static void capture_fixture_close(capture_fixture *f) {
  lc_free_with_allocator(&allocator, f->entries);
  lc_free_with_allocator(&allocator, f->keys);
  lc_free_with_allocator(&allocator, f->metadata);
}
static int replay_fixture(void *context, lc_pouch_storage_visit_fn visit,
                          void *visitor, lc_error *e) {
  capture_fixture *f = context;
  for (size_t i = 0; i <= f->count; ++i) {
    if (i == f->fail_before)
      return lc_error_set(e, LC_ERR_TRANSPORT, 0, "injected captured replay",
                          NULL, NULL, "test");
    if (i < f->count) {
      int rc = visit(visitor, i + 1, &f->entries[i], e);
      if (rc != LC_OK)
        return rc;
    }
  }
  return LC_OK;
}
typedef struct capture_observer {
  size_t count, fail;
} capture_observer;
static int inspect_capture(void *context, const lc_pouch_state_entry *r,
                           lc_error *e) {
  capture_observer *c = context;
  size_t ordinal = c->count++;
  REQUIRE(r->has_query_index_seq && r->seen);
  if (!ordinal)
    REQUIRE(r->control && r->version == 1000 && r->index_seq == 1000 &&
            r->query_index_seq == 900);
  else {
    size_t key = ordinal - 1;
    char expected[16];
    REQUIRE(snprintf(expected, sizeof(expected), "k%03u", (unsigned int)key) >
            0);
    REQUIRE(key < 80 && !strcmp(expected, r->key) && r->found && !r->control);
    REQUIRE(r->version == (key ? 1 : 3) &&
            r->index_seq == (key ? key + 1 : 101) &&
            r->query_index_seq == (key ? key % 2 ? key + 1 : key / 2 : 97));
    REQUIRE(!strcmp(r->content_type, "application/x") &&
            !strcmp(r->etag, "etag") &&
            !strcmp(r->descriptor, "borrowed-descriptor") &&
            !strcmp(r->payload_context, "immutable-context"));
    REQUIRE(r->metadata_length == 3 && r->metadata[0] == key &&
            !r->metadata[1] && r->metadata[2] == 255 - key);
    REQUIRE(r->bytes == 7 && r->cipher_bytes == 7 &&
            r->updated_at_unix == 1234 && r->retention == 4321 &&
            r->has_query_hidden && !r->query_hidden &&
            r->payload_span.present && r->has_record_ref);
    REQUIRE(!strcmp(r->payload_span.container_leaf,
                    "seg-00000000000000000001.log") &&
            !strcmp(r->record_container_leaf, r->payload_span.container_leaf) &&
            r->record_offset == key * 100 &&
            r->payload_span.record_offset == key * 100 &&
            r->payload_span.payload_offset == key * 100 + 70 &&
            r->payload_span.payload_length == 7 &&
            r->payload_span.payload_crc == 12345);
  }
  if (c->fail && c->count == c->fail)
    return lc_error_set(e, LC_ERR_TRANSPORT, 0, "injected snapshot visitor",
                        NULL, NULL, "test");
  return LC_OK;
}
static int inspect_empty_capture(void *context, const lc_pouch_state_entry *r,
                                 lc_error *e) {
  size_t *count = context;
  (void)e;
  REQUIRE(!(*count)++ && r->control && !r->version && !r->index_seq &&
          !r->query_index_seq);
  return LC_OK;
}
static int inspect_uncheckpointed_capture(void *context,
                                          const lc_pouch_state_entry *r,
                                          lc_error *e) {
  capture_observer *c = context;
  if (c->count)
    return inspect_capture(context, r, e);
  REQUIRE(r->control && r->version == 200 && r->index_seq == 200 &&
          r->query_index_seq == 97);
  ++c->count;
  return LC_OK;
}
static void projection_faults(const char *path) {
  lc_error e;
  lc_error_init(&e);
  ps_pouch_state_options o = options(0, 0);
  lc_pouch *p = NULL;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  projection_put(p, "outside", 31, 50, 0, 1, &e);
  capture_fixture f;
  capture_fixture_open(&f);
  size_t baseline = live, operations = 0;
  lc_pouch_state_snapshot *captured = NULL;
  /* Rejected payload generations still consume their namespace index. A
   * later HIGH_WATER must not mask loss of that allocation during capture. */
  for (int low_water = 0; low_water < 2; ++low_water) {
    lc_pouch_state_entry water = f.entries[84];
    f.count = low_water ? 85 : 84;
    f.entries[84].version = f.entries[84].index_seq = 50;
    f.entries[84].query_index_seq = 40;
    ok(lc_pouch_state_snapshot_capture(p, replay_fixture, &f, &captured, &e),
       &e);
    capture_observer c = {0};
    ok(lc_pouch_state_snapshot_visit(captured, inspect_uncheckpointed_capture,
                                     &c, &e),
       &e);
    REQUIRE(c.count == 81);
    lc_pouch_state_snapshot_close(captured);
    captured = NULL;
    f.entries[84] = water;
    REQUIRE(live == baseline);
  }
  f.count = 85;
  for (int null_error = 0; null_error < 2; ++null_error)
    for (size_t nth = 0; nth <= operations; ++nth) {
      fail_at = nth ? nth : SIZE_MAX;
      allocation = 0;
      __atomic_store_n(&armed, 1, __ATOMIC_RELEASE);
      int rc = lc_pouch_state_snapshot_capture(p, replay_fixture, &f, &captured,
                                               null_error ? NULL : &e);
      __atomic_store_n(&armed, 0, __ATOMIC_RELEASE);
      if (!nth)
        operations = allocation;
      if (nth)
        REQUIRE(rc == LC_ERR_NOMEM && !captured);
      else {
        ok(rc, &e);
        capture_observer c = {0};
        ok(lc_pouch_state_snapshot_visit(captured, inspect_capture, &c, &e),
           &e);
        REQUIRE(c.count == 81);
        lc_pouch_state_snapshot_close(captured);
      }
      captured = NULL;
      clear(&e);
      REQUIRE(live == baseline);
    }
  for (int null_error = 0; null_error < 2; ++null_error)
    for (size_t i = 0; i < 3; ++i) {
      f.fail_before = i == 0 ? 0 : i == 1 ? 42 : f.count;
      REQUIRE(lc_pouch_state_snapshot_capture(p, replay_fixture, &f, &captured,
                                              null_error ? NULL : &e) ==
              LC_ERR_TRANSPORT);
      REQUIRE(!captured);
      clear(&e);
      REQUIRE(live == baseline);
    }
  f.fail_before = SIZE_MAX;
  lc_pouch_state_entry saved = f.entries[40];
  for (int bad = 1; bad < 3; ++bad) {
    if (bad == 1)
      f.entries[40].key = ".staging/transaction/key";
    else
      f.entries[40].metadata = NULL;
    REQUIRE(
        lc_pouch_state_snapshot_capture(p, replay_fixture, &f, &captured, &e) ==
        (bad == 2 ? LC_ERR_INVALID : LC_ERR_UNSUPPORTED));
    REQUIRE(!captured);
    clear(&e);
    REQUIRE(live == baseline);
    f.entries[40] = saved;
  }
  ok(lc_pouch_state_snapshot_capture(p, replay_fixture, &f, &captured, &e), &e);
  /* Every borrowed source field is copied. Altering the source cannot alter
   * visits, including a source record which was superseded during replay. */
  for (size_t i = 0; i < 80; ++i) {
    f.keys[i][0] = 'X';
    f.metadata[i][0] = 255;
  }
  for (size_t ordinal = 1; ordinal <= 81; ++ordinal) {
    capture_observer c = {0, ordinal};
    REQUIRE(lc_pouch_state_snapshot_visit(captured, inspect_capture, &c, &e) ==
            LC_ERR_TRANSPORT);
    REQUIRE(c.count == ordinal);
    clear(&e);
  }
  capture_observer c = {0};
  fail_at = 1;
  allocation = 0;
  __atomic_store_n(&armed, 1, __ATOMIC_RELEASE);
  int rc = lc_pouch_state_snapshot_visit(captured, inspect_capture, &c, &e);
  __atomic_store_n(&armed, 0, __ATOMIC_RELEASE);
  ok(rc, &e);
  REQUIRE(!allocation && c.count == 81);
  REQUIRE(lc_pouch_state_snapshot_visit(captured, NULL, NULL, &e) ==
          LC_ERR_INVALID);
  clear(&e);
  REQUIRE(lc_pouch_state_snapshot_visit(NULL, inspect_capture, &c, &e) ==
          LC_ERR_INVALID);
  clear(&e);
  lc_pouch_state_snapshot_close(captured);
  captured = (lc_pouch_state_snapshot *)(uintptr_t)1;
  REQUIRE(lc_pouch_state_snapshot_capture(NULL, replay_fixture, &f, &captured,
                                          &e) == LC_ERR_INVALID);
  REQUIRE(!captured);
  clear(&e);
  captured = (lc_pouch_state_snapshot *)(uintptr_t)1;
  REQUIRE(lc_pouch_state_snapshot_capture(p, NULL, &f, &captured, &e) ==
          LC_ERR_INVALID);
  REQUIRE(!captured);
  clear(&e);
  REQUIRE(lc_pouch_state_snapshot_capture(p, replay_fixture, &f, NULL, &e) ==
          LC_ERR_INVALID);
  clear(&e);
  f.count = 0;
  ok(lc_pouch_state_snapshot_capture(p, replay_fixture, &f, &captured, &e), &e);
  size_t empty = 0;
  ok(lc_pouch_state_snapshot_visit(captured, inspect_empty_capture, &empty, &e),
     &e);
  REQUIRE(empty == 1);
  lc_pouch_state_snapshot_close(captured);
  lc_pouch_state_snapshot_close(NULL);
  REQUIRE(live == baseline);
  capture_fixture_close(&f);
  /* The temporary projection never advances or replaces the live namespace. */
  read_value(p, "projection", "outside", 31, 50, 1, &e);
  lc_pouch_generation seq;
  ok(lc_pouch_state_index_seq(p, "projection", &seq, &e), &e);
  REQUIRE(seq == 1);
  projection_put(p, "outside", 31, 51, 0, 2, &e);
  lc_pouch_close(p);
  REQUIRE(live == 0 && unlink(path) == 0);
  printf("logical capture allocation failure sites: %lu (with/without error)\n",
         (unsigned long)operations);
  lc_error_cleanup(&e);
}
static void sequence_recovery_check(lc_pouch *p, int object, lc_error *e) {
  lc_pouch_generation seq;
  lc_pouch_state_read_result r = {0};
  ok(lc_pouch_state_index_seq(p, "sequence", &seq, e), e);
  REQUIRE(seq == 2);
  ok(lc_pouch_state_query_index_seq(p, "sequence", &seq, e), e);
  REQUIRE(seq == (object ? 0 : 1));
  ok(lc_pouch_state_read_metadata(p, "sequence", "key", &r, e), e);
  REQUIRE(r.found && r.has_body && r.version == 3 && r.index_seq == 1);
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  read_value(p, "sequence", "key", 31, 61, 3, e);
}
static void sequence_recovery_compact(lc_pouch *p, const char *ns,
                                      int multifile, lc_error *e) {
  if (multifile) {
    lc_pouch_maintenance_options o = {0};
    lc_pouch_maintenance_result r = {0};
    o.ns = ns;
    o.force = 1;
    ok(lc_pouch_maintenance_run(p, &o, &r, e), e);
    REQUIRE(r.compacted);
    lc_pouch_maintenance_result_cleanup(&allocator, &r);
  } else {
    ps_pouch_compaction_result r = {0};
    ok(ps_pouch_state_compact(p, ns, &r, e), e);
    REQUIRE(r.snapshot && !r.skipped);
  }
}
static void sequence_recovery(const char *path, const char *directory,
                              int backend, int codec, int durable) {
  lc_error e;
  lc_error_init(&e);
  for (int multifile = backend < 0 ? 0 : backend;
       multifile <= (backend < 0 ? 1 : backend); ++multifile)
    for (int crypto = codec < 0 ? 0 : codec; crypto <= (codec < 0 ? 3 : codec);
         ++crypto)
      for (int sync = durable < 0 ? 0 : durable;
           sync <= (durable < 0 ? 1 : durable); ++sync)
        for (int object = 0; object < 2; ++object)
          for (int compact = 0; compact < 3; ++compact) {
            ps_pouch_state_options o = options(crypto, sync);
            io_fault trace = {0};
            ps_io io = {&trace, io_read, io_write, io_sync, io_reserve, NULL};
            lc_pouch *p = NULL;
            char native[1400];
            o.logical.background_compaction_enabled_set = 1;
            o.logical.background_compaction_enabled = 0;
            o.logical.segment_target_bytes = 1;
            if (!multifile && !crypto && !sync && !object && !compact)
              o.io = &io;
            REQUIRE(snprintf(native, sizeof(native), "%s/native-%d-%d-%d-%d",
                             directory, crypto, sync, object,
                             compact) < (int)sizeof(native));
            if (multifile)
              ok(lc_pouch_open(native, &allocator, &o.logical, &p, &e), &e);
            else
              ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
            lc_pouch_generation seq = 99;
            ok(lc_pouch_state_query_index_seq(p, "empty", &seq, &e), &e);
            REQUIRE(!seq);
            seq = 99;
            ok(lc_pouch_state_index_seq(p, "empty", &seq, &e), &e);
            REQUIRE(!seq);
            for (int stale = 0; stale < 2; ++stale) {
              lc_pouch_state_write_options w = {0};
              lc_pouch_state_write_result r = {0};
              input in = source(31, stale ? 62 : 61);
              w.object_record = object;
              w.has_logical_version = 1;
              w.logical_version = stale ? 2 : 3;
              ok(put(p, "sequence", "key", &in, &w, &r, &e), &e);
              REQUIRE(r.version == w.logical_version &&
                      r.index_seq == (lc_pouch_generation)(stale + 1));
              lc_pouch_state_write_result_cleanup(&allocator, &r);
            }
            sequence_recovery_check(p, object, &e);
            if (compact == 1) {
              sequence_recovery_compact(p, "sequence", multifile, &e);
              sequence_recovery_check(p, object, &e);
            }
            lc_pouch_close(p);
            REQUIRE(live == 0);
            for (int reopened = 0; reopened < 2; ++reopened) {
              if (multifile)
                ok(lc_pouch_open(native, &allocator, &o.logical, &p, &e), &e);
              else
                ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
              if (reopened) {
                /* Independently exercise query as the first cold operation;
                 * the first reopening above starts with index instead. */
                size_t read_bytes = trace.read_bytes;
                seq = 99;
                ok(lc_pouch_state_query_index_seq(p, "sequence", &seq, &e), &e);
                REQUIRE(seq == (object ? 0 : 1));
                if (o.io)
                  REQUIRE(trace.read_bytes == read_bytes);
              }
              sequence_recovery_check(p, object, &e);
              if (compact == 2 && !reopened) {
                sequence_recovery_compact(p, "sequence", multifile, &e);
                sequence_recovery_check(p, object, &e);
              }
              if (!reopened) {
                lc_pouch_close(p);
                REQUIRE(live == 0);
              }
            }
            lc_pouch_state_write_result r = {0};
            input in = source(17, 63);
            ok(put(p, "sequence", "next", &in, NULL, &r, &e), &e);
            REQUIRE(r.version == 1 && r.index_seq == 3);
            lc_pouch_state_write_result_cleanup(&allocator, &r);
            ok(lc_pouch_state_query_index_seq(p, "sequence", &seq, &e), &e);
            REQUIRE(seq == 3);
            read_value(p, "sequence", "key", 31, 61, 3, &e);
            read_value(p, "sequence", "next", 17, 63, 1, &e);
            lc_pouch_close(p);
            REQUIRE(live == 0);
            if (!multifile)
              REQUIRE(unlink(path) == 0);
          }
  lc_error_cleanup(&e);
}
static int inspect_lifetime_capture(void *context,
                                    const lc_pouch_state_entry *r,
                                    lc_error *e) {
  size_t *count = context;
  (void)e;
  if (!(*count)++)
    REQUIRE(r->control && r->index_seq == 203 && r->query_index_seq == 105);
  else
    REQUIRE(!r->control && r->found && r->payload_span.present &&
            r->version == 1 && r->index_seq == 105 && r->lifetime == 103 &&
            r->query_index_seq == 105);
  return LC_OK;
}
static void lifetime_ordering(lc_pouch *p, lc_error *e) {
  capture_fixture f;
  capture_fixture_open(&f);
  lc_pouch_state_entry body = f.entries[0];
  static const unsigned long versions[] = {19, 20, 0, 1, 999, 1000,
                                           0,  1,  0, 1, 1};
  static const unsigned long indices[] = {100, 101, 102, 103, 200, 201,
                                          202, 104, 203, 105, 104};
  for (size_t i = 0; i < 11; ++i) {
    f.entries[i] = body;
    f.entries[i].version = versions[i];
    f.entries[i].index_seq = indices[i];
    f.entries[i].has_query_index_seq = 1;
    f.entries[i].query_index_seq = i == 2 ? 101 : i == 7 ? 103 : indices[i];
    f.entries[i].lifetime = i < 3 || (i >= 4 && i <= 6) ? 1 : 103;
    if (i == 1 || i == 5) {
      f.entries[i].record_type = 2;
      f.entries[i].found = f.entries[i].payload_span.present = 0;
      f.entries[i].content_type = NULL;
      f.entries[i].metadata = NULL;
      f.entries[i].metadata_length = 0;
    }
    if (i == 2 || i == 6 || i == 7) {
      f.entries[i].record_type = 4;
      if (i != 7)
        f.entries[i].payload_span.present = 0;
    }
    if (!f.entries[i].payload_span.present) {
      f.entries[i].bytes = f.entries[i].cipher_bytes = 0;
      f.entries[i].descriptor = f.entries[i].payload_context = NULL;
      f.entries[i].retention = 0;
    }
  }
  /* Replay both complete history and a selected snapshot containing only
   * the recreated lifetime, followed by stale records from the former one. */
  for (int compacted = 0; compacted < 2; ++compacted) {
    lc_pouch_state_snapshot *capture = NULL;
    size_t count = 0;
    f.count = compacted ? 8 : 11;
    if (compacted)
      f.entries += 3;
    ok(lc_pouch_state_snapshot_capture(p, replay_fixture, &f, &capture, e), e);
    ok(lc_pouch_state_snapshot_visit(capture, inspect_lifetime_capture, &count,
                                     e),
       e);
    REQUIRE(count == 2);
    lc_pouch_state_snapshot_close(capture);
    if (compacted)
      f.entries -= 3;
  }
  capture_fixture_close(&f);
}
static void lifetime_put(lc_pouch *p, int object, int memory, size_t length,
                         unsigned char seed, lc_pouch_generation version,
                         lc_pouch_generation index, lc_error *e) {
  lc_pouch_state_write_options o = {0};
  lc_pouch_state_write_result r = {0};
  o.object_record = object;
  if (memory) {
    unsigned char bytes[31];
    lc_source *body = NULL;
    REQUIRE(length <= sizeof(bytes));
    for (size_t i = 0; i < length; ++i)
      bytes[i] = byte_at(i, seed);
    ok(lc_source_from_memory(bytes, length, &body, e), e);
    ok(lc_pouch_state_write(p, "lifetimes", "key", body, &o, &r, e), e);
    lc_source_close(body);
  } else {
    input in = source(length, seed);
    ok(put(p, "lifetimes", "key", &in, &o, &r, e), e);
  }
  REQUIRE(r.version == version && r.index_seq == index);
  lc_pouch_state_write_result_cleanup(&allocator, &r);
  read_value(p, "lifetimes", "key", length, seed, version, e);
}
static uint64_t native_lifetime(lc_pouch *p, lc_error *e) {
  lc_pouch_namespace_manifest manifest = {0};
  char path[1800];
  struct stat st;
  uint64_t at = 0, lifetime = 0;
  int found, truncated;
  ok(lc_pouch_namespace_manifest_open(&allocator, p->root_path, "lifetimes",
                                      &manifest, NULL, NULL, e),
     e);
  REQUIRE(snprintf(path, sizeof(path), "%s/segments/%s",
                   manifest.namespace_path,
                   manifest.active_segment) < (int)sizeof(path));
  int fd = open(path, O_RDONLY);
  REQUIRE(fd >= 0 && fstat(fd, &st) == 0 && st.st_size > 0);
  while (at < (uint64_t)st.st_size) {
    lc_pouch_state_entry r = {0};
    uint64_t next;
    ok(lc_pouch_state_record_read(
           lc_pouch_record_file_io(fd), &allocator, manifest.active_segment, at,
           (uint64_t)st.st_size, 0, 0, NULL, &r, &next, &found, &truncated, e),
       e);
    REQUIRE(found && !truncated && next > at);
    if (!r.control && !strcmp(r.key, "key"))
      lifetime = r.lifetime;
    lc_pouch_state_entry_cleanup(&allocator, &r);
    at = next;
  }
  REQUIRE(close(fd) == 0 && lifetime);
  lc_pouch_namespace_manifest_cleanup(&allocator, &manifest);
  return lifetime;
}
static void lifetime_staging(lc_pouch *p, int object, lc_error *e) {
  lc_pouch_state_write_options o = {0};
  lc_pouch_state_write_result r = {0};
  o.object_record = object;
  o.has_logical_version = 1;
  o.logical_version = 2;
  input in = source(31, 91);
  in.pub.impl = &in;
  ok(lc_pouch_state_stage_write(p, "lifetimes", "key", "lifetime-live", &in.pub,
                                &o, &r, e),
     e);
  REQUIRE(r.version == 2);
  lc_pouch_state_write_result_cleanup(&allocator, &r);
  ok(lc_pouch_state_commit_staged(p, "lifetimes", "key", "lifetime-live", &r,
                                  e),
     e);
  REQUIRE(r.version == 2);
  lc_pouch_state_write_result_cleanup(&allocator, &r);
  REQUIRE(native_lifetime(p, e) == 18);
  read_value(p, "lifetimes", "key", 31, 91, 2, e);
  ok(lc_pouch_state_delete(p, "lifetimes", "key", &o, &r, e), e);
  REQUIRE(r.version == 3);
  lc_pouch_state_write_result_cleanup(&allocator, &r);
  o.logical_version = 1;
  in = source(31, 92);
  in.pub.impl = &in;
  ok(lc_pouch_state_stage_write(p, "lifetimes", "key", "lifetime-recreate",
                                &in.pub, &o, &r, e),
     e);
  lc_pouch_state_write_result_cleanup(&allocator, &r);
  ok(lc_pouch_state_promote_staged(p, "lifetimes", "key", "lifetime-recreate",
                                   NULL, &r, e),
     e);
  REQUIRE(r.version == 1 && native_lifetime(p, e) == r.index_seq);
  lc_pouch_state_write_result_cleanup(&allocator, &r);
  read_value(p, "lifetimes", "key", 31, 92, 1, e);
  sequence_recovery_compact(p, "lifetimes", 1, e);
  read_value(p, "lifetimes", "key", 31, 92, 1, e);
}
static void lifetime_exhaustion(const char *path, int multifile,
                                const ps_pouch_state_options *o,
                                lc_pouch_generation query, lc_error *e) {
  lc_pouch *p = NULL;
  if (multifile) {
    lc_pouch_namespace_manifest manifest = {0};
    char file[1800];
    ok(lc_pouch_namespace_manifest_open(&allocator, path, "lifetimes",
                                        &manifest, NULL, NULL, e),
       e);
    REQUIRE(snprintf(file, sizeof(file), "%s/segments/%s",
                     manifest.namespace_path,
                     manifest.active_segment) < (int)sizeof(file));
    int fd = open(file, O_RDWR);
    REQUIRE(fd >= 0 && lseek(fd, 0, SEEK_END) >= 0);
    ok(lc_pouch_state_record_write_high_water(
           &allocator, lc_pouch_record_file_io(fd), UINT64_MAX, 0, e),
       e);
    REQUIRE(fdatasync(fd) == 0 && close(fd) == 0);
    REQUIRE(snprintf(file, sizeof(file), "%s/sequence.clean",
                     manifest.namespace_path) < (int)sizeof(file));
    REQUIRE(unlink(file) == 0 || errno == ENOENT);
    lc_pouch_namespace_manifest_cleanup(&allocator, &manifest);
  } else {
    void *ns = NULL;
    lc_pouch_storage_append append = {0};
    ok(ps_pouch_state_open(path, 0, &allocator, o, &p, e), e);
    ok(p->storage.ops->namespace_open(p->storage.context, "lifetimes", 0, &ns,
                                      e),
       e);
    ok(p->storage.ops->append_begin(p->storage.context, ns, 0, 48,
                                    LC_POUCH_STORAGE_APPEND_COMPLETE, NULL,
                                    &append, e),
       e);
    ok(lc_pouch_state_record_write_high_water(&allocator, append.io, UINT64_MAX,
                                              0, e),
       e);
    ok(p->storage.ops->append_commit(p->storage.context, &append,
                                     LC_POUCH_STORAGE_COMMIT_DEFAULT, e),
       e);
    p->storage.ops->append_close(p->storage.context, &append);
    p->storage.ops->namespace_close(p->storage.context, ns);
    lc_pouch_close(p);
    REQUIRE(!live);
  }
  for (int reopened = 0; reopened < 2; ++reopened) {
    if (multifile)
      ok(lc_pouch_open(path, &allocator, &o->logical, &p, e), e);
    else
      ok(ps_pouch_state_open(path, 0, &allocator, o, &p, e), e);
    lc_pouch_generation seq;
    ok(lc_pouch_state_index_seq(p, "lifetimes", &seq, e), e);
    REQUIRE(seq == UINT64_MAX);
    ok(lc_pouch_state_query_index_seq(p, "lifetimes", &seq, e), e);
    REQUIRE(seq == query);
    lc_pouch_state_write_result w = {0};
    lc_pouch_state_read_result r = {0};
    input in = source(17, 99);
    REQUIRE(put(p, "lifetimes", "exhausted", &in, NULL, &w, e) ==
            LC_ERR_INVALID);
    REQUIRE(!w.version && !w.etag);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    clear(e);
    ok(lc_pouch_state_read_metadata(p, "lifetimes", "exhausted", &r, e), e);
    REQUIRE(!r.found);
    lc_pouch_state_read_result_cleanup(&allocator, &r);
    ok(lc_pouch_state_index_seq(p, "lifetimes", &seq, e), e);
    REQUIRE(seq == UINT64_MAX);
    lc_pouch_close(p);
    REQUIRE(!live);
  }
}
static void lifetimes(const char *path, const char *directory, int multifile,
                      int crypto) {
  lc_error e;
  lc_error_init(&e);
  for (int sync = 0; sync < 2; ++sync)
    for (int object = 0; object < 2; ++object) {
      ps_pouch_state_options o = options(crypto, sync);
      lc_pouch *p = NULL;
      char native[1400];
      o.logical.segment_target_bytes = 1;
      REQUIRE(snprintf(native, sizeof(native), "%s/native-%d-%d-%d", directory,
                       crypto, sync, object) < (int)sizeof(native));
      if (multifile)
        ok(lc_pouch_open(native, &allocator, &o.logical, &p, &e), &e);
      else
        ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
      lifetime_ordering(p, &e);
      lc_pouch_state_write_options meta = {0}, del = {0};
      lc_pouch_state_write_result w = {0};
      meta.object_record = del.object_record = object;
      meta.has_metadata = 1;
      meta.metadata = (const unsigned char *)"lease";
      meta.metadata_length = 5;
      ok(lc_pouch_state_update_metadata(p, "lifetimes", "key", &meta, &w, &e),
         &e);
      REQUIRE(w.version == 0 && w.index_seq == 1);
      lc_pouch_state_write_result_cleanup(&allocator, &w);
      lifetime_put(p, object, 0, 65569, 61, 1, 2, &e);
      size_t old_length = 65569;
      unsigned char old_seed = 61;
      for (size_t cycle = 0; cycle < 4; ++cycle) {
        lc_pouch_state_read_result held = {0}, placeholder = {0};
        ok(lc_pouch_state_read(p, "lifetimes", "key", &held, &e), &e);
        lifetime_put(p, object, !(cycle % 2), 17, 70, 2, 3 + 4 * cycle, &e);
        ok(lc_pouch_state_delete(p, "lifetimes", "key", &del, &w, &e), &e);
        REQUIRE(w.version == 3 && w.index_seq == 4 + 4 * cycle);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        ok(lc_pouch_state_read_metadata(p, "lifetimes", "key", &placeholder,
                                        &e),
           &e);
        REQUIRE(!placeholder.found);
        lc_pouch_state_read_result_cleanup(&allocator, &placeholder);
        ok(lc_pouch_state_update_metadata(p, "lifetimes", "key", &meta, &w, &e),
           &e);
        REQUIRE(w.version == 0 && w.index_seq == 5 + 4 * cycle);
        lc_pouch_state_write_result_cleanup(&allocator, &w);
        sequence_recovery_compact(p, "lifetimes", multifile, &e);
        ok(lc_pouch_state_read_metadata(p, "lifetimes", "key", &placeholder,
                                        &e),
           &e);
        REQUIRE(placeholder.found && !placeholder.has_body &&
                !placeholder.version && placeholder.metadata_length == 5);
        lc_pouch_state_read_result_cleanup(&allocator, &placeholder);
        drain(held.body, old_length, old_seed, &e);
        ok(held.body->reset(held.body, &e), &e);
        if (!(cycle % 2)) {
          lc_pouch_state_read_result_cleanup(&allocator, &held);
          lc_pouch_close(p);
          REQUIRE(!live);
          if (multifile)
            ok(lc_pouch_open(native, &allocator, &o.logical, &p, &e), &e);
          else
            ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
        }
        old_length = 31;
        old_seed = (unsigned char)(80 + cycle);
        lifetime_put(p, object, cycle % 2, old_length, old_seed, 1,
                     6 + 4 * cycle, &e);
        sequence_recovery_compact(p, "lifetimes", multifile, &e);
        if (held.body) {
          drain(held.body, 31, (unsigned char)(79 + cycle), &e);
          lc_pouch_state_read_result_cleanup(&allocator, &held);
        }
        lc_pouch_close(p);
        REQUIRE(!live);
        if (multifile && cycle % 2)
          o.logical.compression =
              !strcmp(o.logical.compression, "zlib") ? "none" : "zlib";
        if (multifile)
          ok(lc_pouch_open(native, &allocator, &o.logical, &p, &e), &e);
        else
          ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
        read_value(p, "lifetimes", "key", old_length, old_seed, 1, &e);
        lc_pouch_generation seq;
        ok(lc_pouch_state_index_seq(p, "lifetimes", &seq, &e), &e);
        REQUIRE(seq == 6 + 4 * cycle);
        ok(lc_pouch_state_query_index_seq(p, "lifetimes", &seq, &e), &e);
        REQUIRE(seq == (object ? 0 : 6 + 4 * cycle));
      }
      if (multifile)
        lifetime_staging(p, object, &e);
      lc_pouch_generation query;
      ok(lc_pouch_state_query_index_seq(p, "lifetimes", &query, &e), &e);
      lc_pouch_close(p);
      REQUIRE(!live);
      lifetime_exhaustion(multifile ? native : path, multifile, &o, query, &e);
      if (!multifile)
        REQUIRE(unlink(path) == 0);
    }
  lc_error_cleanup(&e);
}
static size_t lifetime_failure(const char *path, size_t nth, int crypto,
                               int sync, int object, int memory, int kind) {
  io_fault f = {0};
  ps_io io = {&f, io_read, io_write, io_sync, io_reserve, NULL};
  ps_pouch_state_options o = options(crypto, sync);
  lc_pouch *p = NULL;
  lc_error e;
  lc_error_init(&e);
  o.io = &io;
  o.logical.segment_target_bytes = 1;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  lifetime_put(p, object, 1, 17, 10, 1, 1, &e);
  lifetime_put(p, object, 1, 17, 11, 2, 2, &e);
  lc_pouch_state_write_options wopts = {0};
  lc_pouch_state_write_result w = {0};
  wopts.object_record = object;
  ok(lc_pouch_state_delete(p, "lifetimes", "key", &wopts, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  wopts.has_metadata = 1;
  wopts.metadata = (const unsigned char *)"lease";
  wopts.metadata_length = 5;
  ok(lc_pouch_state_update_metadata(p, "lifetimes", "key", &wopts, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  sequence_recovery_compact(p, "lifetimes", 0, &e);
  input in = source(memory ? 31 : 65569, 12);
  lc_source *body = NULL;
  unsigned char bytes[31];
  if (memory) {
    for (size_t i = 0; i < sizeof(bytes); ++i)
      bytes[i] = byte_at(i, 12);
    ok(lc_source_from_memory(bytes, sizeof(bytes), &body, &e), &e);
  }
  allocation = f.calls = 0;
  fail_at = f.fail = nth;
  f.partial = kind == 2;
  f.armed = kind != 0;
  __atomic_store_n(&armed, !kind, __ATOMIC_RELEASE);
  int rc =
      memory ? lc_pouch_state_write(p, "lifetimes", "key", body, &wopts, &w, &e)
             : put(p, "lifetimes", "key", &in, &wopts, &w, &e);
  __atomic_store_n(&armed, 0, __ATOMIC_RELEASE);
  f.armed = 0;
  size_t count = kind ? f.calls : allocation;
  lc_source_close(body);
  REQUIRE(rc == LC_OK || rc == LC_ERR_NOMEM ||
          (kind && rc == LC_ERR_TRANSPORT));
  if (nth == SIZE_MAX)
    ok(rc, &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  clear(&e);
  lc_pouch_close(p);
  REQUIRE(!live);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  lc_pouch_state_read_result r = {0};
  ok(lc_pouch_state_read_metadata(p, "lifetimes", "key", &r, &e), &e);
  if (!r.found || r.version != (r.has_body ? 1U : 0U))
    fprintf(stderr,
            "lifetime failure nth=%lu crypto=%d sync=%d object=%d memory=%d "
            "kind=%d rc=%d found=%d body=%d version=%llu index=%llu\n",
            (unsigned long)nth, crypto, sync, object, memory, kind, rc, r.found,
            r.has_body, (unsigned long long)r.version,
            (unsigned long long)r.index_seq);
  REQUIRE(r.found && r.version == (r.has_body ? 1 : 0));
  REQUIRE(r.metadata_length == 5 && !memcmp(r.metadata, "lease", 5));
  if (r.has_body)
    read_value(p, "lifetimes", "key", memory ? 31 : 65569, 12, 1, &e);
  if (rc == LC_OK)
    REQUIRE(r.has_body);
  lc_pouch_generation version = r.has_body ? 2 : 1;
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  in = source(31, 13);
  ok(put(p, "lifetimes", "key", &in, &wopts, &w, &e), &e);
  REQUIRE(w.version == version);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  sequence_recovery_compact(p, "lifetimes", 0, &e);
  lc_pouch_close(p);
  REQUIRE(!live);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  read_value(p, "lifetimes", "key", 31, 13, version, &e);
  lc_pouch_close(p);
  REQUIRE(!live && unlink(path) == 0);
  lc_error_cleanup(&e);
  return count;
}
static void lifetime_faults(const char *path) {
  size_t total = 0;
  fixture_barriers_model(1);
  for (int crypto = 0; crypto <= 3; crypto += 3)
    for (int sync = 0; sync < 2; ++sync)
      for (int object = 0; object < 2; ++object)
        for (int memory = 0; memory < 2; ++memory)
          for (int kind = 0; kind < 3; ++kind) {
            size_t count = lifetime_failure(path, SIZE_MAX, crypto, sync,
                                            object, memory, kind);
            for (size_t nth = 1; nth <= count; ++nth)
              (void)lifetime_failure(path, nth, crypto, sync, object, memory,
                                     kind);
            total += count;
          }
  fixture_barriers_model(0);
  printf("recreated lifetime allocation/I/O/torn failure sites: %lu\n",
         (unsigned long)total);
}
typedef struct capture_visit_job {
  const lc_pouch_state_snapshot *snapshot;
  int hold, ready, release;
  size_t passes;
} capture_visit_job;
static int held_capture_visit(void *context, const lc_pouch_state_entry *r,
                              lc_error *e) {
  capture_visit_job *job = context;
  (void)r;
  (void)e;
  if (job->hold) {
    __atomic_store_n(&job->ready, 1, __ATOMIC_RELEASE);
    while (!__atomic_load_n(&job->release, __ATOMIC_ACQUIRE))
      sched_yield();
    job->hold = 0;
  }
  return LC_OK;
}
static void *capture_visit_worker(void *context) {
  capture_visit_job *job = context;
  lc_error e;
  lc_error_init(&e);
  if (job->hold) {
    ok(lc_pouch_state_snapshot_visit(job->snapshot, held_capture_visit, job,
                                     &e),
       &e);
    ++job->passes;
  } else
    for (size_t n = 0; n < 16; ++n) {
      projected_check c = {0};
      ok(lc_pouch_state_snapshot_visit(job->snapshot, check_projected, &c, &e),
         &e);
      REQUIRE(c.count == 6);
      ++job->passes;
    }
  lc_error_cleanup(&e);
  return NULL;
}
typedef struct capture_build_job {
  lc_pouch *pouch;
  ps_namespace_view *view;
  lc_pouch_state_snapshot *snapshot;
  lc_pouch_storage_visit_fn forward;
  void *visitor;
  int ready, release, done, rc;
} capture_build_job;
static int held_replay_record(void *context, uint64_t segment,
                              const lc_pouch_state_entry *r, lc_error *e) {
  capture_build_job *job = context;
  int rc = job->forward(job->visitor, segment, r, e);
  if (rc == LC_OK && !__atomic_load_n(&job->ready, __ATOMIC_ACQUIRE)) {
    __atomic_store_n(&job->ready, 1, __ATOMIC_RELEASE);
    while (!__atomic_load_n(&job->release, __ATOMIC_ACQUIRE))
      sched_yield();
  }
  return rc;
}
static int replay_held(void *context, lc_pouch_storage_visit_fn visit,
                       void *visitor, lc_error *e) {
  capture_build_job *job = context;
  job->forward = visit;
  job->visitor = visitor;
  return ps_namespace_view_visit(job->view, 0, held_replay_record, job, e);
}
static void *capture_build_worker(void *context) {
  capture_build_job *job = context;
  lc_error e;
  lc_error_init(&e);
  job->rc = lc_pouch_state_snapshot_capture(job->pouch, replay_held, job,
                                            &job->snapshot, &e);
  if (job->rc != LC_OK)
    fprintf(stderr, "held capture: %d: %s\n", job->rc,
            e.message ? e.message : "?");
  lc_error_cleanup(&e);
  __atomic_store_n(&job->done, 1, __ATOMIC_RELEASE);
  return NULL;
}
static void projection_concurrency(const char *path, const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int mode = 0; mode < 2; ++mode) {
    ps_pouch_state_options o = options(mode ? 3 : 0, mode);
    lc_pouch *p = NULL;
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
    projection_fixture(p, &e);
    void *ns = NULL;
    ps_namespace_view *view = NULL;
    ok(p->storage.ops->namespace_open(p->storage.context, "projection", 0, &ns,
                                      &e),
       &e);
    ok(ps_namespace_view_open(ns, &view, &e), &e);
    capture_build_job build = {0};
    build.pouch = p;
    build.view = view;
    pthread_t building;
    REQUIRE(pthread_create(&building, NULL, capture_build_worker, &build) == 0);
    while (!__atomic_load_n(&build.ready, __ATOMIC_ACQUIRE) &&
           !__atomic_load_n(&build.done, __ATOMIC_ACQUIRE))
      sched_yield();
    REQUIRE(__atomic_load_n(&build.ready, __ATOMIC_ACQUIRE));
    projection_put(p, "a-state", 31, 99, 0, 12, &e);
    __atomic_store_n(&build.release, 1, __ATOMIC_RELEASE);
    REQUIRE(pthread_join(building, NULL) == 0 && build.rc == LC_OK);
    lc_pouch_state_snapshot *captured = build.snapshot;
    read_value(p, "projection", "a-state", 31, 99, 3, &e);
    ps_namespace_view_close(view);
    p->storage.ops->namespace_close(p->storage.context, ns);
    capture_visit_job held = {captured, 1, 0, 0, 0};
    capture_visit_job independent = {captured, 0, 0, 0, 0};
    pthread_t first, second;
    REQUIRE(pthread_create(&first, NULL, capture_visit_worker, &held) == 0);
    while (!__atomic_load_n(&held.ready, __ATOMIC_ACQUIRE))
      sched_yield();
    REQUIRE(pthread_create(&second, NULL, capture_visit_worker, &independent) ==
            0);
    REQUIRE(pthread_join(second, NULL) == 0 && independent.passes == 16);
    /* The first visitor remains blocked while this same-namespace mutation
     * commits. Neither immutable visits nor capture hold mutation authority. */
    projection_put(p, "a-state", 31, 100, 0, 13, &e);
    read_value(p, "projection", "a-state", 31, 100, 4, &e);
    __atomic_store_n(&held.release, 1, __ATOMIC_RELEASE);
    REQUIRE(pthread_join(first, NULL) == 0 && held.passes == 1);
    projected_check c = {0};
    ok(lc_pouch_state_snapshot_visit(captured, check_projected, &c, &e), &e);
    REQUIRE(c.count == 6);
    lc_pouch_state_snapshot_close(captured);
    one_file(directory);
    lc_pouch_close(p);
    REQUIRE(live == 0 && unlink(path) == 0);
  }
  lc_error_cleanup(&e);
}
static int maintenance_reserved(void *context, const ps_namespace_source *s,
                                lc_error *e) {
  (void)context;
  (void)e;
  if (s->kind == PS_CATALOG_SNAPSHOT || s->kind == PS_CATALOG_BODY)
    REQUIRE(s->closed && s->tail && s->capacity >= s->tail &&
            s->capacity - s->tail < PS_PAGE);
  return LC_OK;
}
static void maintenance_empty(const char *path) {
  lc_error e;
  lc_error_init(&e);
  ps_pouch_compaction_result result;
  REQUIRE(ps_pouch_state_compact(NULL, "projection", &result, &e) ==
          LC_ERR_INVALID);
  REQUIRE(!result.snapshot && !result.records);
  clear(&e);
  ps_pouch_state_options o = options(0, 0);
  lc_pouch *p = NULL;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  REQUIRE(ps_pouch_state_compact(p, "", &result, &e) == LC_ERR_INVALID);
  clear(&e);
  REQUIRE(ps_pouch_state_compact(p, NULL, &result, &e) == LC_ERR_INVALID);
  clear(&e);
  void *ns = NULL;
  ok(p->storage.ops->namespace_open(p->storage.context, "projection", 1, &ns,
                                    &e),
     &e);
  ok(ps_pouch_state_compact(p, "projection", &result, &e), &e);
  REQUIRE(result.skipped && !result.snapshot && !result.records);
  projection_meta(p, "placeholder", "only", 1, 1, &e);
  ok(ps_pouch_state_compact(p, "projection", &result, &e), &e);
  REQUIRE(!result.skipped && result.snapshot && result.records == 1 &&
          !result.body_bytes && !result.copied_bytes);
  ps_namespace_status metadata_status;
  ok(ps_namespace_status_get(ns, &metadata_status, &e), &e);
  REQUIRE(!metadata_status.active_segment && !metadata_status.bound_segments &&
          metadata_status.checkpoint_keys == 1 &&
          !metadata_status.pending_keys);
  ok(ps_namespace_sources_visit(ns, maintenance_reserved, NULL, &e), &e);
  p->storage.ops->namespace_close(p->storage.context, ns);
  lc_pouch_close(p);
  REQUIRE(live == 0);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  lc_pouch_state_read_result r = {0};
  ok(lc_pouch_state_read_metadata(p, "projection", "placeholder", &r, &e), &e);
  REQUIRE(r.found && !r.has_body && !r.version && r.query_hidden &&
          r.metadata_length == 4 && !memcmp(r.metadata, "only", 4));
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  ok(ps_pouch_state_compact(p, "projection", &result, &e), &e);
  REQUIRE(result.records == 1 && !result.body_bytes);
  lc_pouch_close(p);
  REQUIRE(live == 0 && unlink(path) == 0);
  lc_error_cleanup(&e);
}
static void maintenance_metadata(const char *path) {
  const size_t bytes = 512 * 1024;
  unsigned char *data = lc_alloc_with_allocator(&allocator, bytes);
  lc_error e;
  REQUIRE(data);
  lc_error_init(&e);
  for (int crypto = 0; crypto <= 3; crypto += 3)
    for (int sync = 0; sync < 2; ++sync) {
      ps_pouch_state_options o = options(crypto, sync);
      lc_pouch *p = NULL;
      lc_pouch_state_write_options change = {0};
      lc_pouch_state_write_result written = {0};
      lc_pouch_state_read_result read = {0};
      lc_pouch_maintenance_options maintain = {0};
      lc_pouch_maintenance_result result = {0};
      ps_stats before, after;
      void *ns = NULL;
      ps_namespace_status status;
      change.has_metadata = 1;
      change.metadata = data;
      change.metadata_length = bytes;
      maintain.ns = "metadata-only";
      maintain.force = 1;
      o.initial_capacity = o.maximum_capacity = PS_DEFAULT_CAPACITY;
      ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
      /* Sixteen MiB of successful replacements must fit a fixed ten-MiB
       * container through public maintenance, without a canonical source. */
      for (size_t pass = 0; pass < 32; ++pass) {
        memset(data, (int)(pass + 1), bytes);
        ok(lc_pouch_state_update_metadata(p, maintain.ns, "only", &change,
                                          &written, &e),
           &e);
        REQUIRE(written.index_seq == pass + 1 && !written.has_body);
        lc_pouch_state_write_result_cleanup(&allocator, &written);
        if (pass % 4 == 3) {
          ok(ps_status(ps_root_space(ps_pouch_state_root(p)), &before, &e), &e);
          ok(lc_pouch_maintenance_run(p, &maintain, &result, &e), &e);
          REQUIRE(result.compacted && !result.skipped);
          lc_pouch_maintenance_result_cleanup(&allocator, &result);
          ok(ps_status(ps_root_space(ps_pouch_state_root(p)), &after, &e), &e);
          REQUIRE(after.capacity == PS_DEFAULT_CAPACITY &&
                  after.allocated_bytes < before.allocated_bytes);
        }
      }
      ok(p->storage.ops->namespace_open(p->storage.context, maintain.ns, 0, &ns,
                                        &e),
         &e);
      ok(ps_namespace_status_get(ns, &status, &e), &e);
      REQUIRE(!status.active_segment && !status.bound_segments &&
              !status.pending_keys && status.checkpoint_keys == 1);
      p->storage.ops->namespace_close(p->storage.context, ns);
      lc_pouch_close(p);
      REQUIRE(live == 1);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      ok(lc_pouch_state_read_metadata(p, maintain.ns, "only", &read, &e), &e);
      REQUIRE(read.found && !read.has_body && read.index_seq == 32 &&
              read.metadata_length == bytes &&
              !memcmp(read.metadata, data, bytes));
      lc_pouch_state_read_result_cleanup(&allocator, &read);
      lc_pouch_close(p);
      REQUIRE(live == 1 && !unlink(path));
    }
  lc_free_with_allocator(&allocator, data);
  REQUIRE(!live);
  lc_error_cleanup(&e);
}
static void maintenance_checkpoint_batch(const char *path, int sync) {
  const char *names[] = {"first", "second"};
  ps_pouch_state_options o = shared_options(0, sync);
  ps_key key = {UINT64_MAX - 1, 1, PS_STATE};
  lc_pouch *writer = NULL, *worker = NULL;
  ps_space *space, *background = NULL;
  ps_reader *old = NULL, *latest = NULL;
  ps_stats before, after, checkpointed;
  unsigned char body;
  size_t got;
  lc_error e = {0};
  lc_pouch_maintenance_options maintain = {0};

  o.initial_capacity = o.maximum_capacity = PS_DEFAULT_CAPACITY;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &writer, &e), &e);
  space = ps_root_space(ps_pouch_state_root(writer));
  for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); ++i) {
    lc_pouch_state_write_result written = {0};
    input value = source(65, 7);
    ok(put(writer, names[i], "key", &value, NULL, &written, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &written);
  }
  for (unsigned char version = 1; version <= 2; ++version) {
    ps_writer *value = NULL;
    ok(ps_begin(space, NULL, key, &value, &e), &e);
    ok(ps_write(value, &version, sizeof(version), &e), &e);
    ok(ps_publish(value, NULL, &e), &e);
    ps_writer_close(value);
    if (version == 1) {
      ok(ps_checkpoint(space, &e), &e);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &worker, &e), &e);
      background = ps_root_space(ps_pouch_state_root(worker));
      ok(ps_read_open(background, key, NULL, &old, &e), &e);
    }
  }
  ok(ps_flush(space, &e), &e);
  ok(ps_refresh(background, &e), &e);
  ok(ps_status(background, &before, &e), &e);
  REQUIRE(before.journal_bytes && before.retired_bytes);

  maintain.background = 1;
  for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); ++i) {
    maintain.ns = names[i];
    ok(ps_collection_maintenance_run(ps_pouch_state_root(worker), worker,
                                     &maintain, NULL, &e),
       &e);
  }
  ok(ps_status(background, &after, &e), &e);
  REQUIRE(after.checkpoints == before.checkpoints &&
          after.journal_bytes == before.journal_bytes);

  maintain.background = 0;
  maintain.cleanup_only = 1;
  maintain.ns = names[0];
  ok(lc_pouch_maintenance_run(worker, &maintain, NULL, &e), &e);
  ok(ps_status(background, &checkpointed, &e), &e);
  REQUIRE(checkpointed.checkpoints == before.checkpoints + 1 &&
          !checkpointed.journal_bytes);

  /* Cleanup still visits each namespace after checkpointing real work.
   * Acquiring live ownership alone must not publish a succession of roots. */
  for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); ++i) {
    maintain.ns = names[i];
    ok(lc_pouch_maintenance_run(worker, &maintain, NULL, &e), &e);
  }
  ok(ps_status(background, &after, &e), &e);
  REQUIRE(after.checkpoints == checkpointed.checkpoints &&
          after.syncs == checkpointed.syncs && after.journal_bytes);

  /* A forced maintenance pass also drains live stamps. The old incarnation
   * remains readable across both forms of checkpoint. */
  maintain.force = 1;
  ok(ps_collection_maintenance_run(ps_pouch_state_root(worker), worker,
                                   &maintain, NULL, &e),
     &e);
  ok(ps_status(background, &after, &e), &e);
  REQUIRE(after.checkpoints == checkpointed.checkpoints + 1 &&
          !after.journal_bytes);

  /* Publish from the other owner after the cleaner cached an empty journal.
   * Cleanup must import the changed prefix and checkpoint the real work. */
  {
    ps_writer *value = NULL;
    unsigned char version = 3;
    ok(ps_begin(space, NULL, key, &value, &e), &e);
    ok(ps_write(value, &version, sizeof(version), &e), &e);
    ok(ps_publish(value, NULL, &e), &e);
    ps_writer_close(value);
  }
  ok(ps_flush(space, &e), &e);
  ok(ps_checkpoint_cleanup(background, PS_CLEANUP_FLUSH, &e), &e);
  ok(ps_status(background, &after, &e), &e);
  REQUIRE(after.checkpoints == checkpointed.checkpoints + 2 &&
          !after.journal_bytes);

  maintain.force = 0;
  ok(lc_pouch_maintenance_run(worker, &maintain, NULL, &e), &e);
  ok(ps_status(background, &after, &e), &e);
  REQUIRE(after.checkpoints == checkpointed.checkpoints + 2 &&
          after.journal_bytes);
  ok(ps_read(old, &body, sizeof(body), &got, &e), &e);
  REQUIRE(got == sizeof(body) && body == 1);
  ps_reader_close(old);
  lc_pouch_close(worker);
  lc_pouch_close(writer);
  REQUIRE(!live);

  ok(ps_pouch_state_open(path, 0, &allocator, &o, &writer, &e), &e);
  for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); ++i)
    read_value(writer, names[i], "key", 65, 7, 1, &e);
  space = ps_root_space(ps_pouch_state_root(writer));
  ok(ps_read_open(space, key, NULL, &latest, &e), &e);
  ok(ps_read(latest, &body, sizeof(body), &got, &e), &e);
  REQUIRE(got == sizeof(body) && body == 3);
  ps_reader_close(latest);
  lc_pouch_close(writer);
  REQUIRE(!live && !unlink(path));
  lc_error_cleanup(&e);
}
static void maintenance_fill(lc_pouch *p, lc_error *e) {
  ps_space *s = ps_root_space(ps_pouch_state_root(p));
  ps_key key = {UINT64_MAX - 1, 1, PS_STATE};
  unsigned char bytes[PS_PAGE] = {0};
  for (; key.key < 4096; ++key.key) {
    ps_writer *writer = NULL;
    int rc = ps_begin(s, NULL, key, &writer, e);
    if (rc == LC_OK)
      rc = ps_write(writer, bytes, sizeof(bytes), e);
    if (rc == LC_OK)
      rc = ps_publish(writer, NULL, e);
    ps_writer_close(writer);
    if (rc == LC_ERR_INVALID) {
      clear(e);
      return;
    }
    ok(rc, e);
  }
  REQUIRE(0);
}
typedef struct capacity_probe {
  lc_pouch_storage_capacity sample;
  int rc, draining;
} capacity_probe;
static int sample_capacity(void *context, int draining,
                           lc_pouch_storage_capacity *out, lc_error *e) {
  capacity_probe *probe = context;
  (void)e;
  probe->draining = draining;
  *out = probe->sample;
  return probe->rc;
}
static void maintenance_capacity_schedule(void) {
  static const lc_pouch_storage_maintenance_ops maintenance = {
      .capacity_pressure = sample_capacity};
  static const lc_pouch_storage_ops storage = {.maintenance = &maintenance};
  lc_pouch_compaction_capacity state = {0};
  capacity_probe probe = {0};
  lc_pouch *pouch = calloc(1, sizeof(*pouch));
  unsigned int delay = 250;
  size_t i;
  REQUIRE(pouch);
  pouch->storage.ops = &storage;
  pouch->storage.context = &probe;
  REQUIRE(!lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
  REQUIRE(!probe.draining && delay == 250);

  /* A known pressure request keeps the retry short during allocator
   * contention. Work starts with a verified observation. */
  probe.rc = LC_ERR_PENDING;
  probe.sample.pressured = 1;
  REQUIRE(!lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
  REQUIRE(!probe.draining && delay == 5);
  probe.rc = LC_OK;
  probe.sample.pressured = 0;
  probe.sample.available = 8 * PS_MIB;
  for (i = 0; i < 10; ++i) {
    delay = 250;
    REQUIRE(lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
    REQUIRE(probe.draining && delay == 250);
  }

  /* New work after the last scheduled turn gets another fair drain.
   * Busy samples cannot use up those turns. A physical gain starts a new
   * window even when no logical mutation accompanied it. */
  ++probe.sample.activity;
  probe.sample.available -= PS_MIB;
  for (i = 0; i < 10; ++i)
    REQUIRE(lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
  probe.rc = LC_ERR_PENDING;
  probe.sample.available = 0;
  for (i = 0; i < 32; ++i)
    REQUIRE(!lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
  REQUIRE(delay == 250);
  probe.rc = LC_OK;
  probe.sample.available = 8 * PS_MIB;
  for (i = 0; i < 10; ++i) {
    delay = 250;
    REQUIRE(lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
    REQUIRE(probe.draining && delay == 250);
  }
  REQUIRE(!lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
  REQUIRE(probe.draining);
  REQUIRE(!lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
  REQUIRE(!probe.draining);

  probe.sample.pressured = 1;
  probe.sample.available = 4 * PS_MIB;
  for (i = 0; i < 10; ++i) {
    ++probe.sample.activity;
    delay = 250;
    REQUIRE(lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
    REQUIRE(delay == 250);
  }
  for (i = 0; i < 5; ++i)
    REQUIRE(lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
  REQUIRE(delay == 1000);
  ++probe.sample.activity;
  delay = 250;
  REQUIRE(lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
  REQUIRE(delay == 250);
  probe.sample.urgent = 1;
  probe.sample.available = PS_CHUNK;
  REQUIRE(lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
  REQUIRE(delay == 5);
  for (i = 0; i < 33; ++i)
    REQUIRE(lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
  REQUIRE(delay == 1000);
  /* A new write can obsolete old state even when common capacity keeps
   * falling. Renew the fast cadence as soon as this work is visible. */
  ++probe.sample.activity;
  probe.sample.available -= PS_PAGE;
  REQUIRE(lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
  REQUIRE(delay == 5);
  for (i = 0; i < 33; ++i)
    REQUIRE(lc_pouch_compaction_capacity_turn(pouch, &state, &delay));
  REQUIRE(delay == 1000);
  free(pouch);
}
typedef struct maintenance_strip {
  void *ns;
  size_t pieces;
  ps_namespace_repack_result result;
} maintenance_strip;
static int maintenance_strip_locked(void *context, lc_error *e) {
  maintenance_strip *s = context;
  return ps_namespace_repack(s->ns, PS_CATALOG_SEGMENT, 1, s->pieces, NULL,
                             NULL, &s->result, e);
}
static int maintenance_source_info(void *context, const ps_namespace_source *s,
                                   lc_error *e) {
  (void)e;
  if (s->kind == PS_CATALOG_SEGMENT && s->id == 1)
    *(ps_namespace_source *)context = *s;
  return LC_OK;
}
static void maintenance_physical_threshold(const char *path, int sync) {
  ps_pouch_state_options o = options(0, sync);
  lc_pouch *p = NULL;
  lc_error e;
  lc_pouch_state_write_options change = {0};
  lc_pouch_state_write_result written = {0};
  lc_pouch_state_read_result metadata = {0};
  ps_namespace_source source_info = {0};
  ps_namespace_status status;
  maintenance_strip strip = {0};
  lc_pouch_maintenance_options opts = {0};
  lc_pouch_maintenance_result result = {0};
  int terminal_pending;
  char *key = lc_alloc_with_allocator(&allocator, 6);
  REQUIRE(key);
  memset(key, 'k', 5);
  key[5] = 0;
  lc_error_init(&e);
  o.logical.segment_target_bytes = 8 * PS_MIB;
  o.logical.background_compaction_enabled = 1;
  o.logical.compaction_interval_seconds = 3600;
  o.logical.terminal_reclaim_min_bytes = 2 * PS_STREAM_PIECE_BYTES;
  o.logical.compaction_min_segment_count = 1;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  change.has_metadata = 1;
  change.metadata = (const unsigned char *)"lease";
  change.metadata_length = 5;
  /* Physical-tail thresholds need an actual streamed record. Bodyless
   * metadata is already canonical and creates no source to compact. */
  change.disable_compression = 1;
  input threshold_body = source((size_t)PS_MIB + 37, 91);
  ok(put(p, "threshold", key, &threshold_body, &change, &written, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  ok(lc_pouch_state_delete(p, "threshold", key, NULL, &written, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  ok(lc_pouch_state_update_metadata(p, "threshold", key, &change, &written, &e),
     &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  ok(p->storage.ops->namespace_open(p->storage.context, "threshold", 0,
                                    &strip.ns, &e),
     &e);
  ok(lc_pouch_state_with_namespace_lock(p, "threshold", checkpoint_locked,
                                        strip.ns, &e),
     &e);
  ok(ps_namespace_sources_visit(strip.ns, maintenance_source_info, &source_info,
                                &e),
     &e);
  REQUIRE(source_info.runs > 1 && source_info.tail > PS_MIB);
  strip.pieces = (size_t)source_info.runs - 1;
  ok(lc_pouch_state_with_namespace_lock(p, "threshold",
                                        maintenance_strip_locked, &strip, &e),
     &e);
  REQUIRE(strip.result.replaced == strip.pieces && !strip.result.finished_tail);
  ok(ps_namespace_sources_visit(strip.ns, maintenance_source_info, &source_info,
                                &e),
     &e);
  REQUIRE(source_info.runs == 1 &&
          source_info.stored_bytes <= PS_STREAM_PIECE_BYTES);
  opts.ns = "threshold";
  opts.terminal_reclaim = 1;
  ok(ps_namespace_work_ensure(strip.ns, LC_POUCH_STORAGE_WORK_TERMINAL, 1, &e),
     &e);
  ok(lc_pouch_maintenance_run(p, &opts, &result, &e), &e);
  REQUIRE(!result.candidate_bytes);
  ok(ps_namespace_work_get(strip.ns, LC_POUCH_STORAGE_WORK_TERMINAL,
                           &terminal_pending, &e),
     &e);
  REQUIRE(terminal_pending);
  ok(ps_namespace_status_get(strip.ns, &status, &e), &e);
  REQUIRE(status.active_segment == 1 && status.tail > PS_MIB);
  lc_pouch_maintenance_result_cleanup(&allocator, &result);
  opts.force = 1;
  ok(lc_pouch_maintenance_run(p, &opts, &result, &e), &e);
  REQUIRE(result.candidate_bytes == source_info.stored_bytes &&
          !result.cleanup_pending_count);
  ok(ps_namespace_work_get(strip.ns, LC_POUCH_STORAGE_WORK_TERMINAL,
                           &terminal_pending, &e),
     &e);
  REQUIRE(!terminal_pending);
  ok(ps_namespace_status_get(strip.ns, &status, &e), &e);
  REQUIRE(status.active_segment == 2 && !status.tail);
  lc_pouch_maintenance_result_cleanup(&allocator, &result);
  ok(lc_pouch_state_read_metadata(p, "threshold", key, &metadata, &e), &e);
  REQUIRE(metadata.found && !metadata.has_body &&
          metadata.metadata_length == 5);
  lc_pouch_state_read_result_cleanup(&allocator, &metadata);
  p->storage.ops->namespace_close(p->storage.context, strip.ns);
  lc_pouch_close(p);
  lc_free_with_allocator(&allocator, key);
  REQUIRE(!live && !unlink(path));
  lc_error_cleanup(&e);
}
static void maintenance_partial_tail(const char *path, const char *directory,
                                     int crypto, int sync) {
  lc_error e;
  lc_error_init(&e);
  const size_t key_bytes = 60 * 1024, body_bytes = (size_t)PS_MIB + 37;
  char *key = lc_alloc_with_allocator(&allocator, key_bytes + 1);
  REQUIRE(key);
  memset(key, 'k', key_bytes);
  key[key_bytes] = 0;
  ps_pouch_state_options o = options(crypto, sync);
  o.logical.segment_target_bytes = 8 * PS_MIB;
  lc_pouch *p = NULL;
  lc_pouch_state_write_options write_options = {0};
  lc_pouch_state_write_result written = {0};
  lc_pouch_state_read_result pinned = {0}, metadata = {0};
  ps_pouch_compaction_result result = {0};
  ps_namespace_status status;
  ps_stats held, released;
  void *ns = NULL;
  input in = source(body_bytes, 41);
  write_options.disable_compression = 1;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  ok(put(p, "tail", key, &in, &write_options, &written, &e), &e);
  REQUIRE(in.offset == body_bytes && in.calls > 1);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  ok(p->storage.ops->namespace_open(p->storage.context, "tail", 0, &ns, &e),
     &e);
  ok(lc_pouch_state_with_namespace_lock(p, "tail", checkpoint_locked, ns, &e),
     &e);
  ok(lc_pouch_state_read(p, "tail", key, &pinned, &e), &e);
  maintenance_fill(p, &e);
  ok(lc_pouch_state_delete(p, "tail", key, NULL, &written, &e), &e);
  REQUIRE(written.version == 2);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  for (unsigned int pass = 0; pass < 32; ++pass) {
    ok(ps_pouch_state_compact(p, "tail", &result, &e), &e);
    REQUIRE(!result.skipped && !result.copied_bytes);
    if (result.reclaimed_sources)
      break;
    REQUIRE(pass < 31);
  }
  ok(ps_namespace_status_get(ns, &status, &e), &e);
  REQUIRE(status.active_segment == 2 && !status.tail &&
          status.bound_segments == 1 && status.pending_retirements);
  ok(ps_status(ps_root_space(ps_pouch_state_root(p)), &held, &e), &e);
  REQUIRE(held.capacity == PS_DEFAULT_CAPACITY && held.retired_bytes >= PS_MIB);
  drain(pinned.body, body_bytes, 41, &e);
  lc_pouch_state_read_result_cleanup(&allocator, &pinned);
  ok(ps_pouch_state_compact(p, "tail", &result, &e), &e);
  REQUIRE(!result.pending_sources && !result.reclaimed_sources &&
          !result.copied_bytes);
  ok(ps_status(ps_root_space(ps_pouch_state_root(p)), &released, &e), &e);
  REQUIRE(released.allocated_bytes + PS_MIB <= held.allocated_bytes &&
          released.capacity == PS_DEFAULT_CAPACITY);
  lc_pouch_maintenance_options maintenance_options = {0};
  lc_pouch_maintenance_result maintenance_result = {0};
  maintenance_options.ns = "tail";
  maintenance_options.force = maintenance_options.terminal_reclaim = 1;
  ok(lc_pouch_maintenance_run(p, &maintenance_options, &maintenance_result, &e),
     &e);
  REQUIRE(!maintenance_result.cleanup_pending_count);
  lc_pouch_maintenance_result_cleanup(&allocator, &maintenance_result);
  in = source(17, 57);
  ok(put(p, "tail", "after", &in, NULL, &written, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  ok(lc_pouch_state_with_namespace_lock(p, "tail", checkpoint_locked, ns, &e),
     &e);
  p->storage.ops->namespace_close(p->storage.context, ns);
  one_file(directory);
  lc_pouch_close(p);
  REQUIRE(live == 1);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  ok(lc_pouch_state_read_metadata(p, "tail", key, &metadata, &e), &e);
  REQUIRE(!metadata.found);
  lc_pouch_state_read_result_cleanup(&allocator, &metadata);
  read_value(p, "tail", "after", 17, 57, 1, &e);
  lc_pouch_close(p);
  REQUIRE(live == 1 && !unlink(path));
  printf("partial tail codec%d sync%d: %llu physical bytes released\n", crypto,
         sync,
         (unsigned long long)(held.allocated_bytes - released.allocated_bytes));
  lc_free_with_allocator(&allocator, key);
  REQUIRE(!live);
  lc_error_cleanup(&e);
  for (int sync = 0; sync < 2; ++sync)
    maintenance_physical_threshold(path, sync);
}
static void maintenance_sealed_batch(const char *path, int sync, int tail) {
  const char *name = "sealed-batch";
  const size_t bytes = 4 * PS_CHUNK;
  const unsigned char versions = tail ? 3 : 6;
  const uint64_t active = versions + 1;
  ps_pouch_state_options o = shared_options(0, sync);
  lc_pouch *writer = NULL, *worker = NULL;
  lc_pouch_state_write_result written = {0};
  lc_pouch_state_read_result pinned = {0};
  lc_pouch_maintenance_options maintain = {0};
  lc_pouch_maintenance_result result = {0};
  ps_namespace_status status;
  void *ns = NULL;
  lc_error e = {0};
  o.initial_capacity = o.maximum_capacity = PS_DEFAULT_CAPACITY;
  o.logical.compaction_min_reclaimable_bytes = PS_PAGE;
  o.logical.compaction_interval_seconds = 3600;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &writer, &e), &e);
  input first = source(bytes, 7);
  ok(put(writer, name, "kept", &first, NULL, &written, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  for (unsigned char version = 1; version <= versions; ++version) {
    input current = source(bytes, version);
    ok(put(writer, name, "latest", &current, NULL, &written, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &written);
    if (!tail && version == 1)
      ok(lc_pouch_state_read(writer, name, "latest", &pinned, &e), &e);
  }
  if (tail) {
    /* Leave two obsolete sealed sources and an obsolete active tail. */
    ok(lc_pouch_state_delete(writer, name, "latest", NULL, &written, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &written);
  }
  o.logical.background_compaction_enabled = 1;
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &worker, &e), &e);
  ok(worker->storage.ops->namespace_open(worker->storage.context, name, 0, &ns,
                                         &e),
     &e);
  ok(ps_namespace_status_get(ns, &status, &e), &e);
  REQUIRE(status.bound_segments == active && status.active_segment == active);
  maintain.ns = name;
  maintain.background = 1;
  ok(lc_pouch_maintenance_run(worker, &maintain, &result, &e), &e);
  ok(ps_namespace_status_get(ns, &status, &e), &e);
  REQUIRE(status.bound_segments == (tail ? 2 : 3) &&
          status.active_segment == active);
  REQUIRE(result.compacted && result.cleanup_pending_count);
  lc_pouch_maintenance_result_cleanup(&allocator, &result);
  if (!tail) {
    drain(pinned.body, bytes, 1, &e);
    lc_pouch_state_read_result_cleanup(&allocator, &pinned);
  }
  ok(lc_pouch_maintenance_run(worker, &maintain, &result, &e), &e);
  REQUIRE(result.compacted);
  lc_pouch_maintenance_result_cleanup(&allocator, &result);
  ok(ps_namespace_status_get(ns, &status, &e), &e);
  REQUIRE(status.bound_segments == 2 &&
          status.active_segment == active + (tail ? 1 : 0));
  worker->storage.ops->namespace_close(worker->storage.context, ns);
  lc_pouch_close(worker);
  lc_pouch_close(writer);
  REQUIRE(live == 0);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &writer, &e), &e);
  read_value(writer, name, "kept", bytes, 7, 1, &e);
  if (tail) {
    ok(lc_pouch_state_read(writer, name, "latest", &pinned, &e), &e);
    REQUIRE(!pinned.found);
    lc_pouch_state_read_result_cleanup(&allocator, &pinned);
  } else
    read_value(writer, name, "latest", bytes, versions, versions, &e);
  lc_pouch_close(writer);
  REQUIRE(live == 0 && unlink(path) == 0);
  lc_error_cleanup(&e);
}
typedef struct maintenance_probe {
  ps_coordination_guard *handoff;
  size_t conflicts;
} maintenance_probe;
static int maintenance_attempt(void *context, int fd, int cmd,
                               struct flock *lock) {
  maintenance_probe *probe = context;
  /* Report an unexpected blocking catalog acquisition as contention instead
   * of parking the fixture on authority that only this thread can release. */
  int rc = fcntl(fd, cmd == F_OFD_SETLKW ? F_OFD_SETLK : cmd, lock);
  if (rc < 0 && (cmd == F_OFD_SETLK || cmd == F_OFD_SETLKW) &&
      lock->l_type == F_WRLCK && (errno == EAGAIN || errno == EACCES)) {
    int reason = errno;
    ++probe->conflicts;
    ps_coordination_unlock(probe->handoff);
    probe->handoff = NULL;
    errno = reason;
  }
  return rc;
}
static void maintenance_busy_namespace(const char *path) {
  static const char *names[] = {"occupied", "available"};
  const size_t bytes = 4 * PS_CHUNK;
  ps_pouch_state_options o = shared_options(0, 0);
  lc_pouch *writer = NULL, *worker = NULL;
  lc_pouch_state_write_result written = {0};
  lc_pouch_maintenance_options maintain = {0};
  lc_pouch_maintenance_result result = {0};
  ps_namespace *ns = NULL;
  ps_namespace_info identity;
  ps_coordination_guard *held = NULL, *other = NULL;
  ps_root *root;
  ps_space *space;
  ps_coordination *coordination;
  maintenance_probe probe = {0};
  ps_coordination_io io = {&probe, maintenance_attempt};
  lc_error e = {0};
  o.initial_capacity = o.maximum_capacity = PS_DEFAULT_CAPACITY;
  o.logical.compaction_min_reclaimable_bytes = PS_PAGE;
  o.logical.compaction_interval_seconds = 3600;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &writer, &e), &e);
  for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); ++i)
    for (unsigned char version = 1; version <= 2; ++version) {
      input body = source(bytes, version);
      ok(put(writer, names[i], "key", &body, NULL, &written, &e), &e);
      lc_pouch_state_write_result_cleanup(&allocator, &written);
    }
  o.coordination_io = &io;
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &worker, &e), &e);
  /* Drive each background-policy pass on this thread. */
  worker->background_compaction_enabled = 1;
  root = ps_pouch_state_root(writer);
  space = ps_root_space(root);
  coordination = ps_space_coordination(space);
  ok(ps_coordination_lock(coordination, PS_COORDINATION_NAMESPACE_STATE,
                          ps_namespace_name_hash(names[0]), 0, &held, &e),
     &e);
  probe.conflicts = 0;
  maintain.ns = names[0];
  maintain.background = 1;
  ok(lc_pouch_maintenance_run(worker, &maintain, &result, &e), &e);
  REQUIRE(result.skipped && result.cleanup_pending_count &&
          probe.conflicts == 1);
  lc_pouch_maintenance_result_cleanup(&allocator, &result);

  ok(ps_root_namespace_acquire(root, names[1], 0, &ns, &e), &e);
  ok(ps_namespace_identity(ns, &identity, &e), &e);
  ps_namespace_release(ns);
  ok(ps_coordination_lock(coordination, PS_COORDINATION_COLLECTION_CATALOG,
                          identity.owner, 0, &other, &e),
     &e);
  maintain.ns = names[1];
  ok(lc_pouch_maintenance_run(worker, &maintain, &result, &e), &e);
  REQUIRE(result.compacted && result.cleanup_deleted_count &&
          probe.conflicts == 1);
  lc_pouch_maintenance_result_cleanup(&allocator, &result);
  ps_coordination_unlock(other);

  ok(ps_coordination_lock(coordination, PS_COORDINATION_ALLOCATION, 0, 1,
                          &other, &e),
     &e);
  ps_readiness_set_pressure(space, 1);
  ps_coordination_unlock(other);
  probe.handoff = held;
  maintain.ns = names[0];
  ok(lc_pouch_maintenance_run(worker, &maintain, &result, &e), &e);
  REQUIRE(result.compacted && result.cleanup_deleted_count &&
          probe.conflicts == 2 && !probe.handoff);
  lc_pouch_maintenance_result_cleanup(&allocator, &result);
  for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); ++i)
    read_value(writer, names[i], "key", bytes, 2, 2, &e);
  lc_pouch_close(worker);
  lc_pouch_close(writer);
  REQUIRE(live == 0 && unlink(path) == 0);
  lc_error_cleanup(&e);
}
static void maintenance_append_pressure(const char *path, int sync) {
  const char *name = "append-pressure";
  const size_t bytes = 4 * PS_CHUNK;
  ps_pouch_state_options o = shared_options(0, sync);
  lc_pouch *writer = NULL, *peer = NULL;
  lc_pouch_state_write_result written = {0};
  lc_pouch_state_read_result pinned = {0};
  ps_namespace *ns = NULL;
  ps_namespace_view *view = NULL;
  ps_namespace_status status;
  ps_budget *pressure = NULL;
  ps_budget_plan plan = {5 * PS_MIB, 0, 0, 0};
  ps_space *space;
  lc_error e = {0};
  o.initial_capacity = o.maximum_capacity = PS_DEFAULT_CAPACITY;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &writer, &e), &e);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &peer, &e), &e);
  input kept = source(bytes, 7), before = source(bytes, 31);
  input after = source(bytes, 47), progress = source(17, 61);
  ok(put(writer, name, "kept", &kept, NULL, &written, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  ok(put(writer, name, "latest", &before, NULL, &written, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  ok(lc_pouch_state_read(peer, name, "latest", &pinned, &e), &e);
  for (unsigned char seed = 34; seed < 38; ++seed) {
    input superseded = source(bytes, seed);
    ok(put(writer, name, "latest", &superseded, NULL, &written, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &written);
  }
  ok(put(writer, name, "latest", &after, NULL, &written, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);

  space = ps_root_space(ps_pouch_state_root(peer));
  ok(ps_root_namespace_acquire(ps_pouch_state_root(peer), name, 0, &ns, &e),
     &e);
  ok(ps_namespace_status_get(ns, &status, &e), &e);
  REQUIRE(status.bound_segments == 7 && status.active_segment == 7);
  ok(ps_refresh(space, &e), &e);
  ok(ps_budget_open(space, &plan, &pressure, &e), &e);
  REQUIRE(ps_maintenance_pressure_requested(space));
  ok(ps_namespace_view_open(ns, &view, &e), &e);
  ok(put(writer, name, "progress", &progress, NULL, &written, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  ok(ps_namespace_status_get(ns, &status, &e), &e);
  REQUIRE(status.bound_segments == 8 && status.active_segment == 8);
  ps_namespace_view_close(view);

  progress = source(17, 73);
  ok(put(writer, name, "progress", &progress, NULL, &written, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  ok(ps_namespace_status_get(ns, &status, &e), &e);
  REQUIRE(status.bound_segments == 4 && status.active_segment == 8);
  progress = source(17, 85);
  ok(put(writer, name, "progress", &progress, NULL, &written, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  ok(ps_namespace_status_get(ns, &status, &e), &e);
  REQUIRE(status.bound_segments == 3 && status.active_segment == 8);
  ps_space *writer_space = ps_root_space(ps_pouch_state_root(writer));
  ok(ps_refresh(writer_space, &e), &e);
  ok(ps_checkpoint(writer_space, &e), &e);
  drain(pinned.body, bytes, 31, &e);
  lc_pouch_state_read_result_cleanup(&allocator, &pinned);
  ok(ps_budget_close(pressure, &e), &e);
  ps_namespace_release(ns);
  lc_pouch_close(peer);
  lc_pouch_close(writer);
  REQUIRE(live == 0);

  ok(ps_pouch_state_open(path, 0, &allocator, &o, &writer, &e), &e);
  read_value(writer, name, "kept", bytes, 7, 1, &e);
  read_value(writer, name, "latest", bytes, 47, 6, &e);
  read_value(writer, name, "progress", 17, 85, 3, &e);
  lc_pouch_close(writer);
  REQUIRE(live == 0 && unlink(path) == 0);
  lc_error_cleanup(&e);
}
static void maintenance_pressure_rotation(const char *path, int sync) {
  const char *churn = "rotation-churn", *retained = "rotation-retained";
  const size_t bytes = 64 * 1024;
  ps_pouch_state_options o = shared_options(0, sync);
  lc_pouch *writer = NULL, *peer = NULL;
  lc_pouch_state_write_result written = {0};
  lc_pouch_state_read_result pinned = {0};
  ps_namespace *ns = NULL;
  ps_namespace_append *append = NULL;
  ps_budget *pressure = NULL;
  ps_budget_plan plan = {0};
  ps_namespace_status before, after;
  lc_error e = {0};
  int needed;
  uint64_t available;

  o.logical.segment_target_bytes = PS_MIB;
  o.initial_capacity = o.maximum_capacity = PS_DEFAULT_CAPACITY;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &writer, &e), &e);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &peer, &e), &e);
  for (unsigned char seed = 1; seed <= 8; ++seed) {
    char key[16];
    REQUIRE(snprintf(key, sizeof(key), "kept-%u", (unsigned)seed) > 0);
    input replaced = source(bytes, seed);
    input live_body = source(bytes, seed);
    ok(put(writer, churn, "key", &replaced, NULL, &written, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &written);
    ok(put(writer, retained, key, &live_body, NULL, &written, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &written);
  }
  ps_root *root = ps_pouch_state_root(writer);
  ps_space *space = ps_root_space(root);
  ok(ps_root_namespace_acquire(root, churn, 0, &ns, &e), &e);
  ok(ps_namespace_checkpoint_flush(ns, &e), &e);
  ok(ps_checkpoint(space, &e), &e);
  ok(ps_namespace_status_get(ns, &before, &e), &e);
  REQUIRE(before.active_segment == 1 && before.tail >= PS_MIB / 2 &&
          before.tail < PS_MIB && !ps_maintenance_pressure_requested(space));
  ok(lc_pouch_state_read(peer, churn, "key", &pinned, &e), &e);

  /* Leave only protected headroom. This small append can reuse its current
   * piece after the speculative successor plan declines admission. */
  ok(ps_maintenance_pressure(space, 1, &needed, &available, &e), &e);
  REQUIRE(!needed && available > PS_MIB);
  plan.payload_bytes = available;
  ok(ps_budget_open(space, &plan, &pressure, &e), &e);
  REQUIRE(ps_maintenance_pressure_requested(space));
  ok(ps_namespace_append_begin(ns, PS_MIB, 1, PS_APPEND_PREFIX, NULL, &append,
                               &e),
     &e);
  REQUIRE(ps_namespace_append_segment(append) == before.active_segment);
  ps_namespace_append_close(append);
  ok(ps_budget_close(pressure, &e), &e);

  input failed = source(bytes, 9);
  failed.fail_after = PS_CHUNK;
  REQUIRE(put(writer, churn, "key", &failed, NULL, &written, &e) ==
          LC_ERR_TRANSPORT);
  clear(&e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  ok(ps_namespace_status_get(ns, &after, &e), &e);
  REQUIRE(after.active_segment == before.active_segment &&
          after.tail == before.tail && after.bound_segments == 2);
  read_value(peer, churn, "key", bytes, 8, 8, &e);

  input next = source(bytes, 10);
  ok(put(peer, churn, "key", &next, NULL, &written, &e), &e);
  REQUIRE(next.offset == bytes && written.version == 9);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  REQUIRE(storage_info(writer, churn, &e).active_segment == 2);
  input live_body = source(17, 11);
  ok(put(writer, retained, "extra", &live_body, NULL, &written, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  REQUIRE(storage_info(writer, retained, &e).active_segment == 1);

  input progress = source(17, 12);
  ok(put(peer, churn, "extra", &progress, NULL, &written, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
  ok(ps_namespace_status_get(ns, &after, &e), &e);
  REQUIRE(after.active_segment == 2 && after.bound_segments == 1);
  drain(pinned.body, bytes, 8, &e);
  lc_pouch_state_read_result_cleanup(&allocator, &pinned);
  ps_namespace_release(ns);
  lc_pouch_close(peer);
  lc_pouch_close(writer);
  REQUIRE(live == 0);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &writer, &e), &e);
  read_value(writer, churn, "key", bytes, 10, 9, &e);
  read_value(writer, churn, "extra", 17, 12, 1, &e);
  read_value(writer, retained, "kept-8", bytes, 8, 1, &e);
  lc_pouch_close(writer);
  REQUIRE(live == 0 && !unlink(path));
  lc_error_cleanup(&e);
}
static void maintenance(const char *path, const char *directory) {
  lc_error e;
  lc_error_init(&e);
  maintenance_empty(path);
  maintenance_metadata(path);
  maintenance_sealed_batch(path, 0, 0);
  maintenance_sealed_batch(path, 1, 0);
  maintenance_sealed_batch(path, 0, 1);
  maintenance_busy_namespace(path);
  for (int crypto = 0; crypto < 4; ++crypto)
    for (int sync = 0; sync < 2; ++sync) {
      ps_pouch_state_options o = options(crypto, sync);
      o.logical.segment_target_bytes = 8 * PS_MIB;
      lc_pouch *p = NULL;
      ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
      projection_fixture(p, &e);
      lc_pouch_state_read_result pinned = {0};
      ok(lc_pouch_state_read(p, "projection", "a-state", &pinned, &e), &e);
      ps_pouch_compaction_result result;
      ok(ps_pouch_state_compact(p, "projection", &result, &e), &e);
      REQUIRE(!result.skipped && result.records == 5 && result.snapshot &&
              result.boundary == 1 &&
              result.body_bytes <= result.copied_bytes &&
              result.metadata_bytes < 65536 &&
              result.copied_bytes <= 16 * PS_CHUNK);
      ok(ps_metadata_repack(ps_root_space(ps_pouch_state_root(p)), &e), &e);
      /* The bounded pass preserves the resident projection and logical body
       * positions while publishing smaller physical mappings. */
      read_value(p, "projection", "a-state", 65569, 34, 2, &e);
      read_value(p, "projection", "z-object", 1048601, 35, 2, &e);
      drain(pinned.body, 65569, 34, &e);
      lc_pouch_state_read_result_cleanup(&allocator, &pinned);
      uint64_t first = result.snapshot;
      uint64_t empty = storage_info(p, "projection", &e).active_segment;
      ok(ps_pouch_state_compact(p, "projection", &result, &e), &e);
      /* If the bounded sweep rotated, cover its empty successor without a
       * manufactured state/query record. Otherwise preserve the checkpoint.
       */
      REQUIRE(
          result.boundary == empty &&
          (empty == 1 ? result.snapshot == first : result.snapshot > first) &&
          result.records == 5 && !result.metadata_bytes &&
          result.copied_bytes <= 16 * PS_CHUNK);
      uint64_t boundary = storage_info(p, "projection", &e).active_segment;
      projection_put(p, "a-state", 31, 99, 0, 12, &e);
      projection_put(p, "tail", 31, 77, 0, 13, &e);
      projection_meta(p, "z-object", "tail-object", 0, 14, &e);
      ok(ps_pouch_state_compact(p, "projection", &result, &e), &e);
      REQUIRE(result.records == 6 && result.boundary == boundary);
      projection_readback(p, &e);
      empty = storage_info(p, "projection", &e).active_segment;
      ok(ps_pouch_state_compact(p, "projection", &result, &e), &e);
      REQUIRE(result.records == 6 && result.boundary == empty &&
              !result.metadata_bytes && result.copied_bytes <= 16 * PS_CHUNK);
      projection_readback(p, &e);
      for (unsigned int pass = 0; result.pending_sources && pass < 64; ++pass) {
        ok(ps_pouch_state_compact(p, "projection", &result, &e), &e);
        REQUIRE(result.copied_bytes <= 16 * PS_CHUNK);
        projection_readback(p, &e);
      }
      REQUIRE(!result.pending_sources);
      void *ns = NULL;
      ok(p->storage.ops->namespace_open(p->storage.context, "projection", 0,
                                        &ns, &e),
         &e);
      ok(ps_namespace_sources_visit(ns, maintenance_reserved, NULL, &e), &e);
      p->storage.ops->namespace_close(p->storage.context, ns);
      one_file(directory);
      lc_pouch_close(p);
      REQUIRE(live == 0);
      ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
      projection_readback(p, &e);
      lc_pouch_close(p);
      REQUIRE(live == 0 && unlink(path) == 0);
    }
  lc_error_cleanup(&e);
}
static void maintenance_fixture(lc_pouch *p, lc_error *e) {
  projection_put(p, "a-state", 65569, 1, 0, 1, e);
  projection_put(p, "z-object", 65569, 2, 1, 2, e);
  projection_put(p, "a-state", 65569, 3, 0, 3, e);
  projection_meta(p, "a-state", "keep", 0, 4, e);
  projection_meta(p, "l-placeholder", "lease", 1, 5, e);
  projection_put(p, "m-delete", 31, 4, 0, 6, e);
  lc_pouch_state_write_result w = {0};
  ok(lc_pouch_state_delete(p, "projection", "m-delete", NULL, &w, e), e);
  REQUIRE(w.index_seq == 7);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  projection_put(p, "n-state", 0, 5, 0, 8, e);
}
static void maintenance_readback(lc_pouch *p, lc_error *e) {
  read_value(p, "projection", "a-state", 65569, 3, 2, e);
  read_value(p, "projection", "z-object", 65569, 2, 1, e);
  read_value(p, "projection", "n-state", 0, 5, 1, e);
  lc_pouch_state_read_result r = {0};
  ok(lc_pouch_state_read_metadata(p, "projection", "m-delete", &r, e), e);
  REQUIRE(!r.found);
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  ok(lc_pouch_state_read_metadata(p, "projection", "a-state", &r, e), e);
  REQUIRE(r.index_seq == 4 && r.metadata_length == 4 &&
          !memcmp(r.metadata, "keep", 4));
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  ok(lc_pouch_state_read_metadata(p, "projection", "l-placeholder", &r, e), e);
  REQUIRE(r.found && !r.has_body && !r.version && r.metadata_length == 5);
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  lc_pouch_generation seq;
  ok(lc_pouch_state_index_seq(p, "projection", &seq, e), e);
  REQUIRE(seq == 8);
  ok(lc_pouch_state_query_index_seq(p, "projection", &seq, e), e);
  REQUIRE(seq == 8);
}
static ssize_t maintenance_io_read(void *context, int fd, void *p, size_t n,
                                   off_t at) {
  io_fault *f = context;
  if (io_fails(f))
    return -1;
  return io_read(context, fd, p, n, at);
}
static size_t maintenance_failure(const char *path, size_t nth, int kind,
                                  int durable, int partial) {
  lc_error e;
  lc_error_init(&e);
  io_fault f = {0};
  ps_io io = {&f,         kind == 2 ? maintenance_io_read : io_read,
              io_write,   io_sync,
              io_reserve, NULL};
  ps_pouch_state_options o = options(0, durable);
  o.logical.segment_target_bytes = 8 * PS_MIB;
  o.io = &io;
  lc_pouch *p = NULL;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  maintenance_fixture(p, &e);
  allocation = 0;
  fail_at = nth;
  f.fail = nth;
  f.partial = partial;
  if (!kind)
    __atomic_store_n(&armed, 1, __ATOMIC_RELEASE);
  else
    f.armed = 1;
  ps_pouch_compaction_result result;
  int rc = ps_pouch_state_compact(p, "projection", &result, &e);
  __atomic_store_n(&armed, 0, __ATOMIC_RELEASE);
  f.armed = 0;
  size_t total = kind ? f.calls : allocation;
  if (nth == SIZE_MAX)
    ok(rc, &e);
  else {
    REQUIRE(total >= nth);
    REQUIRE(rc == LC_OK || rc == LC_ERR_NOMEM || rc == LC_ERR_TRANSPORT);
  }
  if (rc == LC_OK)
    REQUIRE(result.records == 5 && result.snapshot && !result.skipped);
  clear(&e);
  lc_pouch_close(p);
  REQUIRE(live == 0);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  maintenance_readback(p, &e);
  /* Retry reconciles either the previous or a newly committed topology. */
  ok(ps_pouch_state_compact(p, "projection", &result, &e), &e);
  maintenance_readback(p, &e);
  lc_pouch_close(p);
  REQUIRE(live == 0 && unlink(path) == 0);
  lc_error_cleanup(&e);
  return total;
}
static void maintenance_faults(const char *path, int io) {
  size_t cases = 0;
  fixture_barriers_model(1);
  for (int durable = 0; durable < 2; ++durable)
    for (int kind = io ? 1 : 0; kind <= (io ? 2 : 0); ++kind)
      for (int partial = 0; partial <= (io ? 1 : 0); ++partial) {
        size_t count =
            maintenance_failure(path, SIZE_MAX, kind, durable, partial);
        for (size_t nth = 1; nth <= count; ++nth)
          (void)maintenance_failure(path, nth, kind, durable, partial);
        cases += count;
      }
  fixture_barriers_model(0);
  printf("maintenance %s failure sites: %lu\n", io ? "I/O" : "allocation",
         (unsigned long)cases);
}
typedef struct maintenance_hold {
  io_fault io;
  int armed, ready, release, done, piece;
  lc_pouch *pouch;
  ps_pouch_compaction_result result;
} maintenance_hold;
static ssize_t maintenance_held_write(void *context, int fd, const void *p,
                                      size_t n, off_t at) {
  maintenance_hold *h = context;
  uint32_t magic = 0;
  if (n >= LC_POUCH_RECORD_HEADER_BYTES)
    memcpy(&magic, p, sizeof(magic));
  if (h->piece && n >= 8 && !memcmp(p, "LCPSMAPR", 8) &&
      __atomic_exchange_n(&h->armed, 0, __ATOMIC_ACQ_REL)) {
    __atomic_store_n(&h->ready, 1, __ATOMIC_RELEASE);
    while (!__atomic_load_n(&h->release, __ATOMIC_ACQUIRE))
      sched_yield();
  }
  if (!h->piece && magic == LC_POUCH_RECORD_MAGIC &&
      __atomic_load_n(&h->armed, __ATOMIC_ACQUIRE)) {
    lc_pouch_record_header header;
    lc_error error;
    lc_error_init(&error);
    int rc = lc_pouch_record_header_decode(p, &header, &error);
    if (rc == LC_OK && header.type == LC_POUCH_STATE_RECORD_STATE_LINK &&
        header.key_len == 7 && n >= LC_POUCH_RECORD_HEADER_BYTES + 7 &&
        (!memcmp((const unsigned char *)p + LC_POUCH_RECORD_HEADER_BYTES,
                 "a-state", 7) ||
         !memcmp((const unsigned char *)p + LC_POUCH_RECORD_HEADER_BYTES,
                 "n-state", 7)) &&
        __atomic_exchange_n(&h->armed, 0, __ATOMIC_ACQ_REL)) {
      __atomic_store_n(&h->ready, 1, __ATOMIC_RELEASE);
      while (!__atomic_load_n(&h->release, __ATOMIC_ACQUIRE))
        sched_yield();
    }
    lc_error_cleanup(&error);
  }
  return io_write(&h->io, fd, p, n, at);
}
static void *maintenance_worker(void *context) {
  maintenance_hold *h = context;
  lc_error e;
  lc_error_init(&e);
  ok(ps_pouch_state_compact(h->pouch, "projection", &h->result, &e), &e);
  lc_error_cleanup(&e);
  __atomic_store_n(&h->done, 1, __ATOMIC_RELEASE);
  return NULL;
}
static void maintenance_tail_readback(lc_pouch *p, uint64_t index,
                                      uint64_t query, lc_error *e) {
  lc_pouch_state_read_result r = {0};
  lc_pouch_generation seq;
  read_value(p, "projection", "a-state", 65569, 3, 2, e);
  read_value(p, "projection", "z-object", 65569, 2, 1, e);
  read_value(p, "peer", "live", 31, 9, 1, e);
  ok(lc_pouch_state_read_metadata(p, "projection", "a-state", &r, e), e);
  REQUIRE(r.index_seq == 9 && r.metadata_length == 4 &&
          !memcmp(r.metadata, "tail", 4));
  lc_pouch_state_read_result_cleanup(&allocator, &r);
  ok(lc_pouch_state_index_seq(p, "projection", &seq, e), e);
  REQUIRE(seq == index);
  ok(lc_pouch_state_query_index_seq(p, "projection", &seq, e), e);
  REQUIRE(seq == query);
}
static void maintenance_concurrency(const char *path, const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int sync = 0; sync < 2; ++sync) {
    maintenance_hold h = {0};
    ps_io io = {&h, io_read, maintenance_held_write, io_sync, io_reserve, NULL};
    ps_pouch_state_options o = options(0, sync);
    o.logical.segment_target_bytes = 8 * PS_MIB;
    o.io = &io;
    lc_pouch *p = NULL;
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
    maintenance_fixture(p, &e);
    lc_pouch_state_read_result pinned = {0};
    ok(lc_pouch_state_read(p, "projection", "a-state", &pinned, &e), &e);
    projection_meta(p, "a-state", "tail", 0, 9, &e);
    /* Keep the link record out-of-line so its private write can be paused
     * before journal publication takes allocator authority. */
    unsigned char metadata[PS_KEY_RECORD_INLINE_MAX] = {0};
    lc_pouch_state_write_options large = {.has_metadata = 1,
                                          .metadata = metadata,
                                          .metadata_length = sizeof(metadata)};
    input pending = source(0, 5);
    lc_pouch_state_write_result pending_result = {0};
    ok(put(p, "projection", "n-state", &pending, &large, &pending_result, &e),
       &e);
    REQUIRE(pending_result.index_seq == 10);
    lc_pouch_state_write_result_cleanup(&allocator, &pending_result);
    h.pouch = p;
    __atomic_store_n(&h.armed, 1, __ATOMIC_RELEASE);
    pthread_t thread;
    REQUIRE(pthread_create(&thread, NULL, maintenance_worker, &h) == 0);
    while (!__atomic_load_n(&h.ready, __ATOMIC_ACQUIRE) &&
           !__atomic_load_n(&h.done, __ATOMIC_ACQUIRE))
      sched_yield();
    REQUIRE(__atomic_load_n(&h.ready, __ATOMIC_ACQUIRE));
    /* A held metadata write retains no root publication authority. A sibling
     * commits and an already admitted body read completes before release. */
    input in = source(31, 9);
    lc_pouch_state_write_result w = {0};
    ok(put(p, "peer", "live", &in, NULL, &w, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    read_value(p, "peer", "live", 31, 9, 1, &e);
    drain(pinned.body, 65569, 3, &e);
    lc_pouch_state_read_result_cleanup(&allocator, &pinned);
    REQUIRE(!__atomic_load_n(&h.done, __ATOMIC_ACQUIRE));
    __atomic_store_n(&h.release, 1, __ATOMIC_RELEASE);
    REQUIRE(pthread_join(thread, NULL) == 0);
    maintenance_tail_readback(p, 10, 10, &e);
    void *ns = NULL;
    ps_namespace_status status;
    ok(p->storage.ops->namespace_open(p->storage.context, "projection", 0, &ns,
                                      &e),
       &e);
    ok(ps_namespace_status_get(ns, &status, &e), &e);
    REQUIRE(status.bound_segments == 2 && !status.tail &&
            !status.bound_bodies && status.checkpoint_keys == 5);
    p->storage.ops->namespace_close(p->storage.context, ns);
    ps_pouch_compaction_result result;
    ok(ps_pouch_state_compact(p, "projection", &result, &e), &e);
    REQUIRE(result.copied_bytes <= 16 * PS_CHUNK && !result.metadata_bytes &&
            result.boundary == status.active_segment);
    /* A bounded piece sweep reports remaining grants after rotation. Keep
     * driving the public operation until that advertised debt is discharged.
     */
    for (unsigned int pass = 0; result.pending_sources && pass < 64; ++pass) {
      ok(ps_pouch_state_compact(p, "projection", &result, &e), &e);
      REQUIRE(result.copied_bytes <= 16 * PS_CHUNK && !result.metadata_bytes);
      maintenance_tail_readback(p, 10, 10, &e);
    }
    REQUIRE(!result.pending_sources);
    maintenance_tail_readback(p, 10, 10, &e);
    one_file(directory);
    lc_pouch_close(p);
    REQUIRE(live == 0);
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
    maintenance_tail_readback(p, 10, 10, &e);
    lc_pouch_close(p);
    REQUIRE(live == 0 && unlink(path) == 0);
  }
  lc_error_cleanup(&e);
}
static void maintenance_piece_concurrency(const char *path,
                                          const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int sync = 0; sync < 2; ++sync) {
    maintenance_hold h = {0};
    ps_io io = {&h, io_read, maintenance_held_write, io_sync, io_reserve, NULL};
    ps_pouch_state_options o = options(0, sync);
    lc_pouch *p = NULL;
    lc_pouch_state_read_result pinned = {0};
    lc_pouch_state_write_result written = {0};
    ps_pouch_compaction_result result;
    pthread_t thread;
    o.logical.segment_target_bytes = 8 * PS_MIB;
    o.io = &io;
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
    maintenance_fixture(p, &e);
    ok(lc_pouch_state_read(p, "projection", "a-state", &pinned, &e), &e);
    h.pouch = p;
    h.piece = 1;
    __atomic_store_n(&h.armed, 1, __ATOMIC_RELEASE);
    REQUIRE(pthread_create(&thread, NULL, maintenance_worker, &h) == 0);
    while (!__atomic_load_n(&h.ready, __ATOMIC_ACQUIRE) &&
           !__atomic_load_n(&h.done, __ATOMIC_ACQUIRE))
      sched_yield();
    REQUIRE(__atomic_load_n(&h.ready, __ATOMIC_ACQUIRE));
    /* An actual encoded map copy is held outside logical mutation authority.
     * A lease metadata update in this namespace, a sibling write and an
     * already admitted body must all finish before releasing the copy. */
    projection_meta(p, "a-state", "tail", 0, 9, &e);
    input in = source(31, 9);
    ok(put(p, "peer", "live", &in, NULL, &written, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &written);
    drain(pinned.body, 65569, 3, &e);
    lc_pouch_state_read_result_cleanup(&allocator, &pinned);
    REQUIRE(!__atomic_load_n(&h.done, __ATOMIC_ACQUIRE));
    __atomic_store_n(&h.release, 1, __ATOMIC_RELEASE);
    REQUIRE(pthread_join(thread, NULL) == 0);
    REQUIRE(h.result.copied_bytes && h.result.body_bytes &&
            h.result.body_bytes <= h.result.copied_bytes &&
            h.result.copied_bytes <= 16 * PS_CHUNK);
    maintenance_tail_readback(p, 9, 8, &e);
    uint64_t active = storage_info(p, "projection", &e).active_segment;
    ok(ps_pouch_state_compact(p, "projection", &result, &e), &e);
    REQUIRE(result.records == 5 && result.boundary == active);
    maintenance_tail_readback(p, 9, 8, &e);
    one_file(directory);
    lc_pouch_close(p);
    REQUIRE(live == 0);
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
    maintenance_tail_readback(p, 9, 8, &e);
    lc_pouch_close(p);
    REQUIRE(live == 0 && unlink(path) == 0);
  }
  lc_error_cleanup(&e);
}
typedef struct maintenance_shutdown {
  io_fault io;
  lc_pouch *pouch;
  pthread_mutex_t mutex;
  pthread_cond_t changed;
  int abrupt, hold_sync, saw_map, entered, release;
  size_t later_syncs;
} maintenance_shutdown;
static void maintenance_shutdown_hold(maintenance_shutdown *stop) {
  pthread_mutex_lock(&stop->mutex);
  REQUIRE(!stop->entered);
  stop->entered = 1;
  pthread_cond_broadcast(&stop->changed);
  while (!__atomic_load_n(&stop->release, __ATOMIC_ACQUIRE))
    pthread_cond_wait(&stop->changed, &stop->mutex);
  pthread_mutex_unlock(&stop->mutex);
}
static ssize_t maintenance_shutdown_write(void *context, int fd, const void *p,
                                          size_t n, off_t at) {
  maintenance_shutdown *stop = context;
  if (n >= 8 && !memcmp(p, "LCPSMAPR", 8) &&
      !__atomic_exchange_n(&stop->saw_map, 1, __ATOMIC_ACQ_REL)) {
    if (!stop->hold_sync)
      maintenance_shutdown_hold(stop);
  }
  return io_write(&stop->io, fd, p, n, at);
}
static int maintenance_shutdown_sync(void *context, int fd) {
  maintenance_shutdown *stop = context;
  if (__atomic_load_n(&stop->release, __ATOMIC_ACQUIRE))
    __atomic_fetch_add(&stop->later_syncs, 1, __ATOMIC_RELAXED);
  else if (stop->hold_sync && __atomic_load_n(&stop->saw_map, __ATOMIC_ACQUIRE))
    maintenance_shutdown_hold(stop);
  return io_sync(&stop->io, fd);
}
static void *shutdown_maintenance_owner(void *context) {
  maintenance_shutdown *stop = context;
  if (stop->abrupt) {
    lc_error e = {0};
    ok(lc_pouch_abort(stop->pouch, &e), &e);
    lc_error_cleanup(&e);
  }
  lc_pouch_close(stop->pouch);
  return NULL;
}
static void maintenance_close(const char *path, int durable, int hold_sync,
                              int abrupt) {
  maintenance_shutdown stop = {.mutex = PTHREAD_MUTEX_INITIALIZER,
                               .changed = PTHREAD_COND_INITIALIZER,
                               .abrupt = abrupt,
                               .hold_sync = hold_sync};
  ps_io io = {&stop,
              read_fail,
              maintenance_shutdown_write,
              maintenance_shutdown_sync,
              io_reserve,
              NULL};
  ps_pouch_state_options o = shared_options(0, durable);
  lc_pouch *p = NULL;
  lc_error e = {0};
  ps_namespace *ns = NULL;
  pthread_t closer;
  struct timespec deadline;
  o.logical.segment_target_bytes = 8 * PS_MIB;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  maintenance_fixture(p, &e);
  ok(ps_root_namespace_acquire(ps_pouch_state_root(p), "projection", 0, &ns,
                               &e),
     &e);
  ok(ps_namespace_checkpoint_flush(ns, &e), &e);
  ps_namespace_release(ns);
  ok(ps_flush(ps_root_space(ps_pouch_state_root(p)), &e), &e);
  lc_pouch_close(p);
  REQUIRE(!live);

  o.io = &io;
  o.logical.background_compaction_enabled = 1;
  o.logical.compaction_interval_seconds = 1;
  o.logical.compaction_min_reclaimable_bytes = PS_PAGE;
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  REQUIRE(!clock_gettime(CLOCK_REALTIME, &deadline));
  deadline.tv_sec += 15;
  pthread_mutex_lock(&stop.mutex);
  while (!stop.entered)
    REQUIRE(!pthread_cond_timedwait(&stop.changed, &stop.mutex, &deadline));
  pthread_mutex_unlock(&stop.mutex);
  stop.pouch = p;
  REQUIRE(!pthread_create(&closer, NULL, shutdown_maintenance_owner, &stop));
  while (!lc_pouch_compaction_stopping(p))
    sched_yield();
  pthread_mutex_lock(&stop.mutex);
  __atomic_store_n(&stop.release, 1, __ATOMIC_RELEASE);
  pthread_cond_broadcast(&stop.changed);
  pthread_mutex_unlock(&stop.mutex);
  REQUIRE(!pthread_join(closer, NULL));
  REQUIRE(!stop.later_syncs && !live);
  REQUIRE(!pthread_cond_destroy(&stop.changed));
  REQUIRE(!pthread_mutex_destroy(&stop.mutex));

  o.io = NULL;
  o.logical.background_compaction_enabled = 0;
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  maintenance_readback(p, &e);
  ps_pouch_compaction_result resumed;
  ok(ps_pouch_state_compact(p, "projection", &resumed, &e), &e);
  REQUIRE(resumed.copied_bytes || resumed.reclaimed_sources);
  maintenance_readback(p, &e);
  lc_pouch_close(p);
  REQUIRE(!live && !unlink(path));
  lc_error_cleanup(&e);
}
typedef struct checksum_span {
  lc_pouch_state_payload_span span;
  char leaf[40];
} checksum_span;
static int checksum_capture(void *context, const lc_pouch_state_entry *r,
                            lc_error *e) {
  checksum_span *s = context;
  (void)e;
  if (r->key && !strcmp(r->key, "a-state")) {
    REQUIRE(r->found && r->payload_span.present &&
            strlen(r->payload_span.container_leaf) < sizeof(s->leaf));
    s->span = r->payload_span;
    strcpy(s->leaf, r->payload_span.container_leaf);
    s->span.container_leaf = s->leaf;
  }
  return LC_OK;
}
typedef struct checksum_io {
  io_fault io;
  int corrupt;
} checksum_io;
static ssize_t checksum_read(void *context, int fd, void *p, size_t n,
                             off_t at) {
  checksum_io *f = context;
  ssize_t got = io_read(&f->io, fd, p, n, at);
  if (got > 0 && f->corrupt) {
    ((unsigned char *)p)[0] ^= 1;
    f->corrupt = 0;
  }
  return got;
}
static void checksum_drain(lc_source *s, uint64_t length, int mismatch,
                           lc_error *e) {
  unsigned char bytes[997];
  uint64_t count = 0;
  size_t n;
  while ((n = s->read(s, bytes, sizeof(bytes), e)) != 0)
    count += n;
  if (mismatch) {
    REQUIRE(e->code == LC_ERR_PROTOCOL && count < length);
    clear(e);
    REQUIRE(!s->read(s, bytes, sizeof(bytes), e) && e->code == LC_ERR_PROTOCOL);
    clear(e);
  } else {
    ok(e->code, e);
    REQUIRE(count == length);
  }
}
static void maintenance_checksums(const char *path) {
  lc_error e;
  lc_error_init(&e);
  for (int crypto = 0; crypto < 4; ++crypto)
    for (int checkpointed = 0; checkpointed < 2; ++checkpointed) {
      checksum_io f = {0};
      ps_io io = {&f, checksum_read, io_write, io_sync, io_reserve, NULL};
      ps_pouch_state_options o = options(crypto, 0);
      o.logical.segment_target_bytes = 8 * PS_MIB;
      o.io = &io;
      lc_pouch *p = NULL;
      ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
      maintenance_fixture(p, &e);
      if (checkpointed)
        ok(ps_pouch_state_compact(p, "projection", NULL, &e), &e);
      void *ns = NULL;
      ps_namespace_view *view = NULL;
      lc_pouch_state_snapshot *capture = NULL;
      checksum_span span = {0};
      ok(p->storage.ops->namespace_open(p->storage.context, "projection", 0,
                                        &ns, &e),
         &e);
      ok(ps_namespace_view_open(ns, &view, &e), &e);
      ok(lc_pouch_state_snapshot_capture(p, replay_snapshot, view, &capture,
                                         &e),
         &e);
      ok(lc_pouch_state_snapshot_visit(capture, checksum_capture, &span, &e),
         &e);
      lc_pouch_state_snapshot_close(capture);
      ps_namespace_view_close(view);
      REQUIRE(span.span.present && span.span.payload_length &&
              !strncmp(span.leaf, "seg-", 4));
      lc_source *encoded = NULL, *clone = NULL, *wrong = NULL;
      size_t before = f.io.read_bytes;
      ok(p->storage.ops->source_open(
             p->storage.context, ns, span.leaf, span.span.payload_offset,
             span.span.payload_length, span.span.payload_crc, &encoded, &e),
         &e);
      REQUIRE(f.io.read_bytes == before);
      f.corrupt = 1;
      checksum_drain(encoded, span.span.payload_length, 1, &e);
      before = f.io.read_bytes;
      ok(p->storage.ops->source_clone(p->storage.context, encoded, &clone, &e),
         &e);
      REQUIRE(f.io.read_bytes == before);
      checksum_drain(clone, span.span.payload_length, 0, &e);
      ok(encoded->reset(encoded, &e), &e);
      checksum_drain(encoded, span.span.payload_length, 0, &e);
      ok(p->storage.ops->source_open(
             p->storage.context, ns, span.leaf, span.span.payload_offset,
             span.span.payload_length, span.span.payload_crc ^ 1, &wrong, &e),
         &e);
      checksum_drain(wrong, span.span.payload_length, 1, &e);
      wrong->close(wrong);
      wrong = NULL;
      REQUIRE(p->storage.ops->source_open(p->storage.context, ns, span.leaf,
                                          span.span.payload_offset, 0, 1,
                                          &wrong, &e) == LC_ERR_PROTOCOL &&
              !wrong);
      clear(&e);
      ok(encoded->reset(encoded, &e), &e);
      ok(clone->reset(clone, &e), &e);
      p->storage.ops->namespace_close(p->storage.context, ns);
      lc_pouch_close(p);
      checksum_drain(encoded, span.span.payload_length, 0, &e);
      checksum_drain(clone, span.span.payload_length, 0, &e);
      encoded->close(encoded);
      clone->close(clone);
      REQUIRE(live == 0 && unlink(path) == 0);
    }
  lc_error_cleanup(&e);
}
static void staged_open(const char *path, int multifile, int create,
                        ps_pouch_state_options *o, lc_pouch **p, lc_error *e) {
  if (multifile)
    ok(lc_pouch_open(path, &allocator, &o->logical, p, e), e);
  else
    ok(ps_pouch_state_open(path, create, &allocator, o, p, e), e);
}
static int staged_prepare(const lc_pouch_state_metadata_view *committed,
                          const lc_pouch_state_metadata_view *staged,
                          const lc_pouch_state_metadata_view *lease,
                          void *context, lc_pouch_state_write_options *o,
                          int *apply, lc_error *e) {
  (void)committed;
  (void)staged;
  (void)lease;
  (void)o;
  (void)e;
  *apply = context == NULL;
  return LC_OK;
}
/* Deliberately publish only DECISION, as in an interrupted native batch. The
 * fixture is closed immediately so no resident projection can mask it. */
static lc_pouch_generation staged_decision(lc_pouch *p, unsigned char kind,
                                           lc_error *e) {
  const char *key = "key/.staging/attempt";
  unsigned char meta[39] = {0};
  lc_pouch_record_io io;
  lc_pouch_storage_append append = {0};
  lc_pouch_namespace_manifest manifest = {0};
  void *ns = NULL;
  lc_pouch_generation index;
  int fd = -1;
  ok(lc_pouch_state_index_seq(p, "staged", &index, e), e);
  ++index;
  meta[0] = 2;
  meta[18] = kind;
  memcpy(meta + 27, "ISCL", 4); /* Little-endian LCSI. */
  for (size_t i = 0; i < 8; ++i)
    meta[31 + i] = (unsigned char)(index >> (8 * i));
  if (p->storage.ops) {
    ok(p->storage.ops->namespace_open(p->storage.context, "staged", 0, &ns, e),
       e);
    ok(p->storage.ops->append_begin(
           p->storage.context, ns, 1, 32 + strlen(key) + sizeof(meta),
           LC_POUCH_STORAGE_APPEND_COMPLETE, NULL, &append, e),
       e);
    io = append.io;
  } else {
    char path[1800];
    ok(lc_pouch_namespace_manifest_open(&allocator, p->root_path, "staged",
                                        &manifest, NULL, NULL, e),
       e);
    REQUIRE(snprintf(path, sizeof(path), "%s/segments/%s",
                     manifest.namespace_path,
                     manifest.active_segment) < (int)sizeof(path));
    fd = open(path, O_WRONLY | O_APPEND);
    REQUIRE(fd >= 0);
    io = lc_pouch_record_file_io(fd);
  }
  lc_pouch_record_header h = {0};
  unsigned char header_bytes[32];
  struct iovec parts[3];
  h.type = 5;
  h.key_len = strlen(key);
  h.meta_len = sizeof(meta);
  lc_pouch_record_header_encode(&h, header_bytes);
  parts[0].iov_base = header_bytes;
  parts[0].iov_len = sizeof(header_bytes);
  parts[1].iov_base = (void *)key;
  parts[1].iov_len = strlen(key);
  parts[2].iov_base = meta;
  parts[2].iov_len = sizeof(meta);
  ok(lc_pouch_record_io_append(io, parts, 3, e), e);
  if (p->storage.ops) {
    ok(p->storage.ops->append_commit(p->storage.context, &append,
                                     LC_POUCH_STORAGE_COMMIT_DEFAULT, e),
       e);
    p->storage.ops->append_close(p->storage.context, &append);
    p->storage.ops->namespace_close(p->storage.context, ns);
  } else {
    REQUIRE(fdatasync(fd) == 0 && close(fd) == 0);
    lc_pouch_namespace_manifest_cleanup(&allocator, &manifest);
  }
  return index;
}
static size_t staged_failed_empty(lc_source *source, void *bytes, size_t count,
                                  lc_error *e) {
  (void)source;
  (void)bytes;
  (void)count;
  (void)lc_error_set(e, LC_ERR_TRANSPORT, 0, "delete intent producer failed",
                     NULL, NULL, "test");
  return 0;
}
static void staged_put(lc_pouch *p, const char *txn, size_t length,
                       unsigned char seed, lc_pouch_generation version,
                       int object, int prepared, int marker, lc_error *e) {
  input in = source(length, seed);
  lc_pouch_state_write_options o = {0};
  lc_pouch_state_write_result w = {0};
  o.has_logical_version = 1;
  o.logical_version = version;
  o.object_record = object;
  o.staged_delete_marker = marker;
  if (marker) {
    o.has_metadata = 1;
    o.metadata = (const unsigned char *)"intent";
    o.metadata_length = 6;
  }
  o.has_retention = !marker;
  o.retention = marker ? 0 : -3600;
  in.pub.impl = &in;
  if (prepared)
    ok(lc_pouch_state_stage_write_prepared(p, "staged", "key", txn, "key",
                                           &in.pub, &o, staged_prepare, NULL,
                                           NULL, NULL, &w, e),
       e);
  else
    ok(lc_pouch_state_stage_write(p, "staged", "key", txn, &in.pub, &o, &w, e),
       e);
  REQUIRE(w.version == version && in.offset == length);
  if (marker)
    REQUIRE(!w.has_body && !w.bytes && !w.cipher_bytes && !w.descriptor &&
            w.metadata_length == 6 && !memcmp(w.metadata, "intent", 6));
  lc_pouch_state_write_result_cleanup(&allocator, &w);
}
static void staged_absent(lc_pouch *p, const char *key, lc_error *e) {
  lc_pouch_state_read_result r = {0};
  ok(lc_pouch_state_read_metadata(p, "staged", key, &r, e), e);
  REQUIRE(!r.found);
  lc_pouch_state_read_result_cleanup(&allocator, &r);
}
typedef struct checkpoint_replay_observation {
  size_t decisions, values;
  lc_pouch_generation state, query;
} checkpoint_replay_observation;
static int observe_checkpoint_replay(void *context, uint64_t segment,
                                     const lc_pouch_state_entry *entry,
                                     lc_error *e) {
  checkpoint_replay_observation *seen = context;
  (void)e;
  REQUIRE(!segment);
  if (entry->decision)
    ++seen->decisions;
  else if (!entry->control)
    ++seen->values;
  if (entry->index_seq > seen->state)
    seen->state = entry->index_seq;
  if (entry->query_index_seq > seen->query)
    seen->query = entry->query_index_seq;
  return LC_OK;
}
static void checkpoint_decision_projection(const char *path) {
  for (int durable = 0; durable <= 1; ++durable) {
    lc_error e = {0};
    ps_pouch_state_options o = shared_options(durable ? 3 : 0, durable);
    lc_pouch *writer = NULL, *peer = NULL;
    void *ns = NULL;
    lc_pouch_state_write_result written = {0};
    checkpoint_replay_observation state = {0}, full = {0};
    lc_pouch_storage_namespace_info state_info, full_info;
    lc_pouch_generation decision, query, recovered;
    input body = source(59, 27);
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &writer, &e), &e);
    ok(put(writer, "staged", "visible", &body, NULL, &written, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &written);
    staged_put(writer, "attempt", 31, 13, 1, 0, 0, 0, &e);
    ok(lc_pouch_state_query_index_seq(writer, "staged", &query, &e), &e);
    decision = staged_decision(writer, 2, &e);
    ok(writer->storage.ops->namespace_open(writer->storage.context, "staged", 0,
                                           &ns, &e),
       &e);
    ok(ps_namespace_checkpoint_flush(ns, &e), &e);
    ok(writer->storage.ops->replay(writer->storage.context, ns, &state_info,
                                   LC_POUCH_STORAGE_REPLAY_STATE,
                                   observe_checkpoint_replay, &state, &e),
       &e);
    ok(writer->storage.ops->replay(writer->storage.context, ns, &full_info,
                                   LC_POUCH_STORAGE_REPLAY_FULL,
                                   observe_checkpoint_replay, &full, &e),
       &e);
    REQUIRE(state_info.checkpoint_epoch &&
            state_info.checkpoint_epoch == full_info.checkpoint_epoch &&
            state_info.tail == full_info.tail && state.values == 2 &&
            state.values == full.values && !state.decisions &&
            full.decisions == 1 && state.state == decision &&
            state.state == full.state && state.query == query &&
            state.query == full.query);
    writer->storage.ops->namespace_close(writer->storage.context, ns);
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &peer, &e), &e);
    staged_absent(peer, "key/.staging/attempt", &e);
    read_value(peer, "staged", "visible", 59, 27, 1, &e);
    ok(lc_pouch_state_index_seq(peer, "staged", &recovered, &e), &e);
    REQUIRE(recovered == decision + 1);
    ok(lc_pouch_state_query_index_seq(peer, "staged", &recovered, &e), &e);
    REQUIRE(recovered == query);
    lc_pouch_close(peer);
    lc_pouch_close(writer);
    REQUIRE(!live && !unlink(path));
    lc_error_cleanup(&e);
  }
}
static int staged_clock_enabled;
static lc_pouch_unix_seconds staged_clock_now;
int __real_clock_gettime(clockid_t, struct timespec *);
int __wrap_clock_gettime(clockid_t id, struct timespec *out) {
  if (id == CLOCK_REALTIME &&
      __atomic_load_n(&staged_clock_enabled, __ATOMIC_ACQUIRE)) {
    out->tv_sec =
        (time_t)__atomic_fetch_add(&staged_clock_now, 1, __ATOMIC_RELAXED);
    out->tv_nsec = 0;
    return 0;
  }
  return __real_clock_gettime(id, out);
}
typedef struct stage_order {
  unsigned char live[31];
  size_t next;
} stage_order;

static int stage_order_visit(const lc_pouch_state_visit_entry *entry,
                             void *context, lc_error *e) {
  stage_order *order = context;
  char expected[40];
  (void)e;
  while (order->next < sizeof(order->live) && !order->live[order->next])
    ++order->next;
  REQUIRE(order->next < sizeof(order->live));
  REQUIRE(snprintf(expected, sizeof(expected), "s/%02zu/.staging/attempt",
                   order->next) < (int)sizeof(expected));
  REQUIRE(!strcmp(entry->key, expected) && entry->has_payload);
  ++order->next;
  return LC_OK;
}

static void staging_order_retirement(const char *path) {
  ps_pouch_state_options o = options(0, 0);
  lc_pouch *p = NULL;
  lc_error e = {0};
  stage_order order = {0};
  char key[16];
  staged_open(path, 0, 1, &o, &p, &e);
  for (size_t i = 0; i < sizeof(order.live); ++i) {
    size_t at = 17 * i % sizeof(order.live);
    input in = source(17, (unsigned char)at);
    lc_pouch_state_write_result written = {0};
    REQUIRE(snprintf(key, sizeof(key), "s/%02zu", at) < (int)sizeof(key));
    in.pub.impl = &in;
    ok(lc_pouch_state_stage_write(p, "stage-order", key, "attempt", &in.pub,
                                  NULL, &written, &e),
       &e);
    lc_pouch_state_write_result_cleanup(&allocator, &written);
    order.live[at] = 1;
  }
  for (size_t i = 0; i < sizeof(order.live); ++i) {
    size_t at = 12 * i % sizeof(order.live);
    int discarded;
    if (i == 15) {
      lc_pouch_close(p);
      REQUIRE(!live);
      staged_open(path, 0, 0, &o, &p, &e);
    }
    REQUIRE(snprintf(key, sizeof(key), "s/%02zu", at) < (int)sizeof(key));
    ok(lc_pouch_state_discard_staged(p, "stage-order", key, "attempt",
                                     &discarded, &e),
       &e);
    REQUIRE(discarded);
    order.live[at] = 0;
    order.next = 0;
    ok(lc_pouch_state_visit_prefix(p, "stage-order", "s/", stage_order_visit,
                                   &order, &e),
       &e);
    while (order.next < sizeof(order.live) && !order.live[order.next])
      ++order.next;
    REQUIRE(order.next == sizeof(order.live));
  }
  lc_pouch_close(p);
  REQUIRE(!live && unlink(path) == 0);
  lc_error_cleanup(&e);
}
static void staging(const char *path, const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int multifile = 0; multifile < 2; ++multifile)
    for (int crypto = 0; crypto < 4; ++crypto)
      for (int sync = 0; sync < 2; ++sync)
        for (int object = 0; object < 2; ++object) {
          char native[1400];
          ps_pouch_state_options o = options(crypto, sync);
          lc_pouch *p = NULL;
          lc_pouch_state_write_options write = {0};
          lc_pouch_state_write_result w = {0};
          lc_pouch_state_read_result r = {0}, held = {0}, stage_held = {0};
          lc_pouch_generation query, index, next;
          int discarded;
          o.logical.segment_target_bytes = 1;
          REQUIRE(snprintf(native, sizeof(native), "%s/staged-%d-%d-%d",
                           directory, crypto, sync,
                           object) < (int)sizeof(native));
          const char *root = multifile ? native : path;
          staged_open(root, multifile, 1, &o, &p, &e);
          write.object_record = object;
          input in = source(31, 11);
          ok(put(p, "staged", "key", &in, &write, &w, &e), &e);
          char *etag = lc_strdup_with_allocator(&allocator, w.etag);
          REQUIRE(etag);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          ok(lc_pouch_state_query_index_seq(p, "staged", &query, &e), &e);
          staged_put(p, "attempt", 65569, 12, 2, object, 1, 0, &e);
          read_value(p, "staged", "key", 31, 11, 1, &e);
          read_value(p, "staged", "key/.staging/attempt", 65569, 12, 2, &e);
          ok(lc_pouch_state_query_index_seq(p, "staged", &next, &e), &e);
          REQUIRE(next == query);
          if (!multifile) {
            ok(ps_pouch_state_compact(p, "staged", NULL, &e), &e);
            read_value(p, "staged", "key/.staging/attempt", 65569, 12, 2, &e);
          }
          REQUIRE(lc_pouch_state_promote_staged(p, "staged", "key", "attempt",
                                                "wrong", &w,
                                                &e) == LC_ERR_INVALID);
          clear(&e);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          /* A stage with no decision survives repeated cold recovery. */
          for (int cold = 0; cold < 2; ++cold) {
            ok(lc_pouch_state_index_seq(p, "staged", &index, &e), &e);
            lc_pouch_close(p);
            REQUIRE(live == 1); /* The copied precondition is caller-owned. */
            staged_open(root, multifile, 0, &o, &p, &e);
            ok(lc_pouch_state_recover_staged_decisions(p, "staged", &e), &e);
            ok(lc_pouch_state_index_seq(p, "staged", &next, &e), &e);
            REQUIRE(next == index);
            read_value(p, "staged", "key/.staging/attempt", 65569, 12, 2, &e);
          }
          ok(lc_pouch_state_read(p, "staged", "key", &held, &e), &e);
          ok(lc_pouch_state_read(p, "staged", "key/.staging/attempt",
                                 &stage_held, &e),
             &e);
          lc_pouch_unix_seconds clock, earliest, latest;
          ok(lc_pouch_now_unix(&clock, &e), &e);
          /* Promotion resolves TTL against its commit clock, not the separate
           * maintenance time() used by updated_at. Deliberately separate and
           * step that clock, then bracket the selected deadline. */
          __atomic_store_n(&staged_clock_now, clock + 3600, __ATOMIC_RELAXED);
          __atomic_store_n(&staged_clock_enabled, 1, __ATOMIC_RELEASE);
          ok(lc_pouch_now_unix(&earliest, &e), &e);
          ok(lc_pouch_state_promote_staged(p, "staged", "key", "attempt", etag,
                                           &w, &e),
             &e);
          ok(lc_pouch_now_unix(&latest, &e), &e);
          __atomic_store_n(&staged_clock_enabled, 0, __ATOMIC_RELEASE);
          if (w.version != 2 || w.retention < earliest + 3600 ||
              w.retention > latest + 3600)
            fprintf(stderr,
                    "staged timing: version=%llu retention=%lld updated=%lld "
                    "commit=[%lld,%lld]\n",
                    (unsigned long long)w.version, (long long)w.retention,
                    (long long)w.updated_at_unix, (long long)earliest,
                    (long long)latest);
          REQUIRE(w.version == 2 && w.retention >= earliest + 3600 &&
                  w.retention <= latest + 3600);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          lc_free_with_allocator(&allocator, etag);
          read_value(p, "staged", "key", 65569, 12, 2, &e);
          staged_absent(p, "key/.staging/attempt", &e);
          lc_pouch_close(p);
          drain(held.body, 31, 11, &e);
          drain(stage_held.body, 65569, 12, &e);
          lc_pouch_state_read_result_cleanup(&allocator, &held);
          lc_pouch_state_read_result_cleanup(&allocator, &stage_held);
          REQUIRE(!live);
          staged_open(root, multifile, 0, &o, &p, &e);
          sequence_recovery_compact(p, "staged", multifile, &e);
          read_value(p, "staged", "key", 65569, 12, 2, &e);
          /* Decisions from a previous key lifetime cannot retire a new one.
           * Use another completed attempt without compacting its decision. */
          staged_put(p, "reuse", 31, 13, 3, object, 0, 0, &e);
          ok(lc_pouch_state_commit_staged(p, "staged", "key", "reuse", &w, &e),
             &e);
          REQUIRE(w.version == 3);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          staged_put(p, "reuse", 31, 14, 4, object, 0, 0, &e);
          lc_pouch_close(p);
          REQUIRE(!live);
          staged_open(root, multifile, 0, &o, &p, &e);
          ok(lc_pouch_state_recover_staged_decisions(p, "staged", &e), &e);
          read_value(p, "staged", "key/.staging/reuse", 31, 14, 4, &e);
          ok(lc_pouch_state_commit_staged(p, "staged", "key", "reuse", &w, &e),
             &e);
          REQUIRE(w.version == 4);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          ok(lc_pouch_state_commit_staged(p, "staged", "key", "reuse", &w, &e),
             &e);
          REQUIRE(!w.version && !w.etag);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          staged_put(p, "discard", 31, 15, 5, object, 0, 0, &e);
          for (int repeat = 0; repeat < 2; ++repeat) {
            ok(lc_pouch_state_discard_staged(p, "staged", "key", "discard",
                                             &discarded, &e),
               &e);
            REQUIRE(discarded == !repeat);
          }
          read_value(p, "staged", "key", 31, 14, 4, &e);
          {
            lc_pouch_state_write_options invalid = {0};
            input nonempty = source(1, 0);
            nonempty.pub.impl = &nonempty;
            invalid.staged_delete_marker = 1;
            invalid.object_record = object;
            REQUIRE(lc_pouch_state_stage_write(
                        p, "staged", "key", "nonempty-delete", &nonempty.pub,
                        &invalid, &w, &e) == LC_ERR_INVALID);
            clear(&e);
            lc_pouch_state_write_result_cleanup(&allocator, &w);
            staged_absent(p, "key/.staging/nonempty-delete", &e);
            lc_source failed = {0};
            failed.read = staged_failed_empty;
            for (int nullable = 0; nullable < 2; ++nullable) {
              REQUIRE(lc_pouch_state_stage_write(
                          p, "staged", "key", "failed-delete", &failed,
                          &invalid, &w,
                          nullable ? NULL : &e) == LC_ERR_TRANSPORT);
              clear(&e);
              lc_pouch_state_write_result_cleanup(&allocator, &w);
              staged_absent(p, "key/.staging/failed-delete", &e);
            }
            failed.read = NULL;
            REQUIRE(lc_pouch_state_stage_write(
                        p, "staged", "key", "failed-delete", &failed, &invalid,
                        &w, &e) == LC_ERR_INVALID);
            clear(&e);
            lc_pouch_state_write_result_cleanup(&allocator, &w);
            staged_absent(p, "key/.staging/failed-delete", &e);
          }
          staged_put(p, "delete", 0, 0, 5, object, 0, 1, &e);
          ok(lc_pouch_state_read_metadata(p, "staged", "key/.staging/delete",
                                          &r, &e),
             &e);
          REQUIRE(r.found && r.staged_delete_marker && !r.has_body &&
                  !r.bytes && !r.cipher_bytes && !r.descriptor);
          lc_pouch_state_read_result_cleanup(&allocator, &r);
          ok(lc_pouch_state_commit_staged(p, "staged", "key", "delete", &w, &e),
             &e);
          REQUIRE(w.version == 5);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          staged_absent(p, "key", &e);
          ok(lc_pouch_state_query_index_seq(p, "staged", &query, &e), &e);
          staged_put(p, "delete-absent", 0, 0, 1, object, 0, 1, &e);
          ok(lc_pouch_state_commit_staged(p, "staged", "key", "delete-absent",
                                          &w, &e),
             &e);
          REQUIRE(!w.version);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          ok(lc_pouch_state_query_index_seq(p, "staged", &next, &e), &e);
          REQUIRE(next == query);
          /* Prepared META must preserve absence instead of inventing a body. */
          if (!object) {
            lc_pouch_state_write_options meta = {0};
            meta.has_metadata = 1;
            meta.metadata = (const unsigned char *)"lease";
            meta.metadata_length = 5;
            ok(lc_pouch_state_stage_metadata_prepared(
                   p, "staged", "key", "meta", "key", &meta, staged_prepare,
                   NULL, &w, &e),
               &e);
            REQUIRE(!w.version && !w.has_body);
            lc_pouch_state_write_result_cleanup(&allocator, &w);
            ok(lc_pouch_state_commit_staged(p, "staged", "key", "meta", &w, &e),
               &e);
            REQUIRE(!w.version && !w.has_body);
            lc_pouch_state_write_result_cleanup(&allocator, &w);
            ok(lc_pouch_state_read_metadata(p, "staged", "key", &r, &e), &e);
            REQUIRE(r.found && !r.has_body && r.metadata_length == 5);
            lc_pouch_state_read_result_cleanup(&allocator, &r);
          }
          staged_put(p, "recreate", 31, 16, 1, object, 1, 0, &e);
          ok(lc_pouch_state_promote_staged(p, "staged", "key", "recreate", NULL,
                                           &w, &e),
             &e);
          REQUIRE(w.version == 1);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          sequence_recovery_compact(p, "staged", multifile, &e);
          lc_pouch_close(p);
          REQUIRE(!live);
          staged_open(root, multifile, 0, &o, &p, &e);
          read_value(p, "staged", "key", 31, 16, 1, &e);
          if (object) {
            ok(lc_pouch_state_query_index_seq(p, "staged", &next, &e), &e);
            REQUIRE(!next);
          }
          lc_pouch_close(p);
          REQUIRE(!live);
          if (!multifile)
            REQUIRE(unlink(path) == 0);
        }
  lc_error_cleanup(&e);
}
static int
staged_recovery_prepare(const lc_pouch_state_metadata_view *committed,
                        const lc_pouch_state_metadata_view *staged,
                        const lc_pouch_state_metadata_view *lease,
                        void *context, lc_pouch_state_write_options *o,
                        int *apply, lc_error *e) {
  (void)lease;
  (void)context;
  (void)o;
  (void)e;
  REQUIRE(committed->found && !staged->found);
  *apply = 0;
  return LC_OK;
}
static void staging_recovery(const char *path, const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int multifile = 0; multifile < 2; ++multifile)
    for (int crypto = 0; crypto <= 3; crypto += 3)
      for (int sync = 0; sync < 2; ++sync)
        for (unsigned char decision = 1; decision <= 2; ++decision) {
          char native[1400];
          ps_pouch_state_options o = options(crypto, sync);
          o.logical.segment_target_bytes = 1;
          lc_pouch *p = NULL;
          lc_pouch_state_write_result w = {0};
          lc_pouch_generation query, next;
          int discarded;
          REQUIRE(snprintf(native, sizeof(native), "%s/recover-%d-%d-%d",
                           directory, crypto, sync,
                           decision) < (int)sizeof(native));
          const char *root = multifile ? native : path;
          staged_open(root, multifile, 1, &o, &p, &e);
          staged_put(p, "attempt", 31, 11, 99, 0, 0, 0, &e);
          ok(lc_pouch_state_commit_staged(p, "staged", "key", "attempt", &w,
                                          &e),
             &e);
          lc_pouch_state_write_result_cleanup(&allocator, &w);
          /* This later lifetime has a lower public generation. Its newer
           * decision must supersede the old generation-100 decision. */
          staged_put(p, "attempt", 31, 12, 1, 0, 0, 0, &e);
          staged_put(p, "pending", 31, 13, 1, 0, 0, 0, &e);
          ok(lc_pouch_state_query_index_seq(p, "staged", &query, &e), &e);
          lc_pouch_generation index = staged_decision(p, decision, &e);
          lc_pouch_close(p);
          REQUIRE(!live);
          staged_open(root, multifile, 0, &o, &p, &e);
          /* Both namespace callbacks and normal reads must enter only after
           * recovery. Alternate the first cold operation across fixtures. */
          if (decision == 2) {
            lc_pouch_state_write_options meta = {0};
            ok(lc_pouch_state_stage_metadata_prepared(
                   p, "staged", "key", "attempt", "key", &meta,
                   staged_recovery_prepare, NULL, &w, &e),
               &e);
            REQUIRE(!w.version && !w.etag);
            lc_pouch_state_write_result_cleanup(&allocator, &w);
          }
          staged_absent(p, "key/.staging/attempt", &e);
          read_value(p, "staged", "key/.staging/pending", 31, 13, 1, &e);
          read_value(p, "staged", "key", 31, 11, 99, &e);
          for (int repeat = 0; repeat < 2; ++repeat) {
            ok(lc_pouch_state_recover_staged_decisions(p, "staged", &e), &e);
            ok(lc_pouch_state_index_seq(p, "staged", &next, &e), &e);
            REQUIRE(next == index + 1);
            ok(lc_pouch_state_query_index_seq(p, "staged", &next, &e), &e);
            REQUIRE(next == query);
          }
          ok(lc_pouch_state_discard_staged(p, "staged", "key", "pending",
                                           &discarded, &e),
             &e);
          REQUIRE(discarded);
          sequence_recovery_compact(p, "staged", multifile, &e);
          lc_pouch_close(p);
          REQUIRE(!live);
          staged_open(root, multifile, 0, &o, &p, &e);
          staged_absent(p, "key/.staging/attempt", &e);
          staged_absent(p, "key/.staging/pending", &e);
          read_value(p, "staged", "key", 31, 11, 99, &e);
          lc_pouch_close(p);
          REQUIRE(!live);
          if (!multifile)
            REQUIRE(unlink(path) == 0);
        }
  lc_error_cleanup(&e);
}
static size_t staging_failure(const char *path, size_t nth, int crypto,
                              int sync, int operation, int kind, int rotating) {
  io_fault f = {0};
  ps_io io = {&f, io_read, io_write, io_sync, io_reserve, NULL};
  ps_pouch_state_options o = options(crypto, sync);
  lc_pouch *p = NULL;
  lc_error e;
  lc_error_init(&e);
  o.io = &io;
  o.logical.segment_target_bytes = rotating ? 1 : 8 * PS_MIB;
  staged_open(path, 0, 1, &o, &p, &e);
  lc_pouch_state_write_result w = {0};
  input in = source(31, 11);
  ok(put(p, "staged", "key", &in, NULL, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  staged_put(p, "attempt", operation == 3 ? 0 : 65569, 12, 2, 0, 0,
             operation == 3, &e);
  if (operation == 4) {
    (void)staged_decision(p, 2, &e);
    lc_pouch_close(p);
    REQUIRE(!live);
    staged_open(path, 0, 0, &o, &p, &e);
  }
  lc_pouch_state_write_options write = {0};
  write.has_logical_version = 1;
  write.logical_version = 3;
  in = source(65569, 13);
  in.pub.impl = &in;
  allocation = f.calls = 0;
  fail_at = f.fail = nth;
  f.partial = kind == 2;
  f.armed = kind != 0;
  __atomic_store_n(&armed, !kind, __ATOMIC_RELEASE);
  int discarded = 0, rc;
  if (!operation)
    rc = lc_pouch_state_stage_write(p, "staged", "key", "attempt", &in.pub,
                                    &write, &w, &e);
  else if (operation == 2)
    rc = lc_pouch_state_discard_staged(p, "staged", "key", "attempt",
                                       &discarded, &e);
  else if (operation == 4)
    rc = lc_pouch_state_recover_staged_decisions(p, "staged", &e);
  else
    rc = lc_pouch_state_commit_staged(p, "staged", "key", "attempt", &w, &e);
  __atomic_store_n(&armed, 0, __ATOMIC_RELEASE);
  f.armed = 0;
  size_t count = kind ? f.calls : allocation;
  if (rc != LC_OK && rc != LC_ERR_NOMEM && !(kind && rc == LC_ERR_TRANSPORT))
    fprintf(stderr,
            "staging fault nth=%lu crypto=%d sync=%d op=%d kind=%d "
            "rc=%d message=%s\n",
            (unsigned long)nth, crypto, sync, operation, kind, rc,
            e.message ? e.message : "?");
  REQUIRE(rc == LC_OK || rc == LC_ERR_NOMEM ||
          (kind && rc == LC_ERR_TRANSPORT));
  if (nth == SIZE_MAX)
    ok(rc, &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  clear(&e);
  lc_pouch_close(p);
  REQUIRE(!live);
  staged_open(path, 0, 0, &o, &p, &e);
  lc_pouch_state_read_result committed = {0}, staged = {0};
  ok(lc_pouch_state_read_metadata(p, "staged", "key", &committed, &e), &e);
  ok(lc_pouch_state_read_metadata(p, "staged", "key/.staging/attempt", &staged,
                                  &e),
     &e);
  /* Every selected prefix has a coherent participant/decision pair. A failed
   * acknowledgement may select either complete state, never a half commit. */
  if (!operation) {
    REQUIRE(committed.found && committed.version == 1 && staged.found &&
            (staged.version == 2 || staged.version == 3));
    if (rc == LC_OK)
      REQUIRE(staged.version == 3);
    read_value(p, "staged", "key/.staging/attempt", 65569,
               staged.version == 3 ? 13 : 12, staged.version, &e);
  } else if (operation == 1) {
    REQUIRE(committed.found && ((committed.version == 1 && staged.found) ||
                                (committed.version == 2 && !staged.found)));
    if (rc == LC_OK)
      REQUIRE(committed.version == 2);
    read_value(p, "staged", "key", committed.version == 1 ? 31 : 65569,
               committed.version == 1 ? 11 : 12, committed.version, &e);
  } else if (operation == 2 || operation == 4) {
    REQUIRE(committed.found && committed.version == 1);
    REQUIRE(!staged.found || operation == 2);
    if (rc == LC_OK) {
      REQUIRE(!staged.found);
      if (operation == 2)
        REQUIRE(discarded);
    }
  } else {
    REQUIRE((committed.found && committed.version == 1 && staged.found &&
             staged.staged_delete_marker) ||
            (!committed.found && !staged.found));
    if (rc == LC_OK)
      REQUIRE(!committed.found);
  }
  int pending = staged.found;
  lc_pouch_generation final_version = !operation ? staged.version
                                      : operation == 2 || operation == 4 ? 1
                                                                         : 2;
  unsigned char final_seed = operation == 2 || operation == 4    ? 11
                             : !operation && staged.version == 3 ? 13
                                                                 : 12;
  lc_pouch_state_read_result_cleanup(&allocator, &committed);
  lc_pouch_state_read_result_cleanup(&allocator, &staged);
  if (pending) {
    if (operation == 2)
      ok(lc_pouch_state_discard_staged(p, "staged", "key", "attempt",
                                       &discarded, &e),
         &e);
    else
      ok(lc_pouch_state_commit_staged(p, "staged", "key", "attempt", &w, &e),
         &e);
  }
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  sequence_recovery_compact(p, "staged", 0, &e);
  lc_pouch_close(p);
  REQUIRE(!live);
  staged_open(path, 0, 0, &o, &p, &e);
  staged_absent(p, "key/.staging/attempt", &e);
  if (operation == 3)
    staged_absent(p, "key", &e);
  else
    read_value(p, "staged", "key",
               operation == 2 || operation == 4 ? 31 : 65569, final_seed,
               final_version, &e);
  lc_pouch_close(p);
  REQUIRE(!live && unlink(path) == 0);
  lc_error_cleanup(&e);
  return count;
}
static void staging_faults(const char *path, int recovery, int rotating) {
  size_t total = 0;
  fixture_barriers_model(1);
  for (int crypto = 0; crypto <= 3; crypto += 3)
    for (int sync = 0; sync < 2; ++sync)
      for (int operation = recovery ? 4 : 0; operation < (recovery ? 5 : 4);
           ++operation)
        for (int kind = 0; kind < 3; ++kind) {
          size_t count = staging_failure(path, SIZE_MAX, crypto, sync,
                                         operation, kind, rotating);
          for (size_t nth = 1; nth <= count; ++nth)
            (void)staging_failure(path, nth, crypto, sync, operation, kind,
                                  rotating);
          total += count;
        }
  fixture_barriers_model(0);
  printf("staged publication failure sites: %lu\n", (unsigned long)total);
}
static int staged_crash_armed;
static uint32_t staged_revision_u32(const void *bytes) {
  const unsigned char *p = bytes;
  return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) |
         ((uint32_t)p[3] << 24);
}
/* A terminal revision retires the stage with removal or a tombstone. For a
 * pending stage the fixture also recognizes target and coverage publication. */
static size_t staged_terminal_revision(const void *bytes, size_t length,
                                       off_t at, int folded) {
  const unsigned char *p = bytes;
  size_t cursor = REVISION_HEADER_BYTES, members;
  int terminal = 0, coverage = 0, key = 0;
  if (at < PS_JOURNAL_OFFSET || at >= PS_DATA ||
      length < REVISION_HEADER_BYTES ||
      staged_revision_u32(p) != REVISION_MAGIC)
    return 0;
  REQUIRE(staged_revision_u32(p + 4) == length);
  members = staged_revision_u32(p + 16);
  for (size_t i = 0; i < members; ++i) {
    REQUIRE(length - cursor >= REVISION_MEMBER_BYTES);
    size_t member = staged_revision_u32(p + cursor);
    REQUIRE(member >= REVISION_MEMBER_BYTES && member <= length - cursor);
    if (staged_revision_u32(p + cursor + 4) == PS_KEY_METADATA) {
      key = 1;
      if (member == REVISION_MEMBER_BYTES)
        terminal = 1; /* Physical removal contains no extent or reserve. */
      else {
        REQUIRE(member >= REVISION_MEMBER_BYTES + 8);
        terminal |=
            !staged_revision_u32(p + cursor + REVISION_MEMBER_BYTES) &&
            !staged_revision_u32(p + cursor + REVISION_MEMBER_BYTES + 4);
      }
    } else if (staged_revision_u32(p + cursor + 4) == PS_NAMESPACE_CHECKPOINT)
      coverage = 1;
    cursor += member;
  }
  REQUIRE(cursor == length);
  return terminal || (folded && key && coverage) ? members : 0;
}
static ssize_t staged_crash_write(void *context, int fd, const void *bytes,
                                  size_t length, off_t at) {
  (void)context;
  if (staged_crash_armed && staged_terminal_revision(bytes, length, at, 0)) {
    size_t first = REVISION_HEADER_BYTES +
                   staged_revision_u32((const unsigned char *)bytes +
                                       REVISION_HEADER_BYTES);
    REQUIRE(first < length);
    REQUIRE(pwrite(fd, bytes, first, at) == (ssize_t)first);
    _exit(77);
  }
  return pwrite(fd, bytes, length, at);
}
/* The revision header and first ownership member are complete, but the
 * remaining members are absent. No publication cleanup gets to run. */
static void staging_crash(const char *path) {
  io_fault fault = {0};
  ps_io io = {&fault, io_read, staged_crash_write, io_sync, io_reserve, NULL};
  ps_pouch_state_options o = options(0, 0);
  lc_pouch *p = NULL;
  lc_pouch_state_write_result w = {0};
  lc_pouch_state_read_result current = {0}, staged = {0};
  lc_error e;
  lc_error_init(&e);
  o.io = &io;
  o.logical.segment_target_bytes = 8 * PS_MIB;
  staged_open(path, 0, 1, &o, &p, &e);
  input in = source(31, 11);
  ok(put(p, "staged", "key", &in, NULL, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  staged_put(p, "attempt", 31, 12, 2, 0, 0, 0, &e);
  lc_pouch_close(p);
  REQUIRE(!live);
  pid_t child = fork();
  REQUIRE(child >= 0);
  if (!child) {
    staged_open(path, 0, 0, &o, &p, &e);
    read_value(p, "staged", "key/.staging/attempt", 31, 12, 2, &e);
    staged_crash_armed = 1;
    ok(lc_pouch_state_commit_staged(p, "staged", "key", "attempt", &w, &e), &e);
    _exit(78);
  }
  int status;
  REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status) &&
          WEXITSTATUS(status) == 77);
  staged_open(path, 0, 0, &o, &p, &e);
  ok(lc_pouch_state_read_metadata(p, "staged", "key", &current, &e), &e);
  ok(lc_pouch_state_read_metadata(p, "staged", "key/.staging/attempt", &staged,
                                  &e),
     &e);
  fprintf(stderr, "interrupted active batch: public=%llu staged=%d\n",
          (unsigned long long)current.version, staged.found);
  REQUIRE((current.version == 1 && staged.found) ||
          (current.version == 2 && !staged.found));
  REQUIRE(current.version == 1 && staged.found);
  lc_pouch_state_read_result_cleanup(&allocator, &current);
  lc_pouch_state_read_result_cleanup(&allocator, &staged);
  ok(lc_pouch_state_commit_staged(p, "staged", "key", "attempt", &w, &e), &e);
  REQUIRE(w.version == 2);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  staged_absent(p, "key/.staging/attempt", &e);
  lc_pouch_close(p);
  REQUIRE(!live);
  staged_open(path, 0, 0, &o, &p, &e);
  read_value(p, "staged", "key", 31, 12, 2, &e);
  staged_absent(p, "key/.staging/attempt", &e);
  lc_pouch_close(p);
  REQUIRE(!live && unlink(path) == 0);
  lc_error_cleanup(&e);
}
static void staging_pending_reserve(const char *path) {
  ps_pouch_state_options o = options(0, 0);
  lc_pouch *p = NULL;
  lc_pouch_state_write_result w = {0};
  lc_pouch_state_read_result held = {0};
  lc_error e = {0};
  uint64_t selected, durable;
  staged_open(path, 0, 1, &o, &p, &e);
  ps_root *root = ps_pouch_state_root(p);
  ps_space *space = ps_root_space(root);
  ps_namespace *ns = NULL;
  input in = source(31, 11);
  ok(put(p, "staged", "key", &in, NULL, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  ok(ps_root_namespace_acquire(root, "staged", 0, &ns, &e), &e);
  ok(ps_namespace_checkpoint_flush(ns, &e), &e);
  size_t baseline = space->reserve_count;
  staged_put(p, "attempt", 31, 12, 2, 0, 0, 0, &e);
  REQUIRE(space->reserve_count == baseline + 1);
  ok(lc_pouch_state_read(p, "staged", "key/.staging/attempt", &held, &e), &e);
  REQUIRE(held.found && held.body && held.version == 2);
  ok(lc_pouch_state_commit_staged(p, "staged", "key", "attempt", &w, &e), &e);
  ok(ps_publication_prefix(space, &selected, &durable, &e), &e);
  REQUIRE(w.version == 2 && durable < selected &&
          space->reserve_count == baseline + 1);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  /* A new lifetime of the same staged key has its own deletion obligation. */
  staged_put(p, "attempt", 31, 13, 3, 0, 0, 0, &e);
  REQUIRE(space->reserve_count == baseline + 2);
  ok(lc_pouch_state_commit_staged(p, "staged", "key", "attempt", &w, &e), &e);
  ok(ps_publication_prefix(space, &selected, &durable, &e), &e);
  REQUIRE(w.version == 3 && durable < selected &&
          space->reserve_count == baseline + 2);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  ok(ps_flush(space, &e), &e);
  ok(ps_namespace_checkpoint_flush(ns, &e), &e);
  ok(ps_publication_prefix(space, &selected, &durable, &e), &e);
  REQUIRE(durable == selected && space->reserve_count == baseline);
  staged_absent(p, "key/.staging/attempt", &e);
  read_value(p, "staged", "key", 31, 13, 3, &e);
  ps_namespace_release(ns);
  lc_pouch_close(p);
  drain(held.body, 31, 12, &e);
  lc_pouch_state_read_result_cleanup(&allocator, &held);
  REQUIRE(!live);
  staged_open(path, 0, 0, &o, &p, &e);
  staged_absent(p, "key/.staging/attempt", &e);
  read_value(p, "staged", "key", 31, 13, 3, &e);
  lc_pouch_close(p);
  REQUIRE(!live && unlink(path) == 0);
  lc_error_cleanup(&e);
}
typedef struct batch_crash_model {
  unsigned char *stable, *dirty, *scratch;
  size_t calls, stop, terminal_members;
  int armed, cut, folded;
} batch_crash_model;
static int batch_crash_here(batch_crash_model *m) {
  return m->armed && ++m->calls == m->stop;
}
static ssize_t batch_model_read(void *context, int fd, void *p, size_t n,
                                off_t at) {
  (void)context;
  return pread(fd, p, n, at);
}
static ssize_t batch_model_write(void *context, int fd, const void *p, size_t n,
                                 off_t at) {
  batch_crash_model *m = context;
  int cut = batch_crash_here(m);
  size_t boundary = 0;
  size_t members = m->armed ? staged_terminal_revision(p, n, at, m->folded) : 0;
  if (members) {
    REQUIRE(!m->terminal_members);
    m->terminal_members = members;
  }
  if (members && m->cut >= 3) {
    boundary = m->cut == 3 ? REVISION_HEADER_BYTES / 2 : REVISION_HEADER_BYTES;
    for (int record = 0; record < m->cut - 4; ++record) {
      REQUIRE(n - boundary >= REVISION_MEMBER_BYTES);
      boundary += staged_revision_u32((const unsigned char *)p + boundary);
    }
    REQUIRE(boundary < n);
    cut = 1;
  }
  if (cut && !m->cut)
    _exit(77);
  size_t want = boundary ? boundary : cut && m->cut == 2 && n > 1 ? n / 2 : n;
  ssize_t written = pwrite(fd, p, want, at);
  REQUIRE(written == (ssize_t)want && at >= 0 &&
          (uint64_t)at + want <= PS_DEFAULT_CAPACITY);
  if (written)
    for (size_t page = (size_t)at / PS_PAGE;
         page <= ((size_t)at + (size_t)written - 1) / PS_PAGE; ++page)
      m->dirty[page] = 1;
  if (cut)
    _exit(77);
  return written;
}
static int batch_model_sync(void *context, int fd) {
  batch_crash_model *m = context;
  int cut = batch_crash_here(m);
  if (cut && m->cut != 1)
    _exit(77);
  if (fdatasync(fd) != 0)
    return -1;
  /* Only pages written since the last successful barrier enter the model's
   * durable image. The test never copies the whole container per barrier. */
  for (size_t page = 0; page < PS_DEFAULT_CAPACITY / PS_PAGE; ++page)
    if (m->dirty[page]) {
      REQUIRE(pread(fd, m->scratch, PS_PAGE, (off_t)(page * PS_PAGE)) ==
              PS_PAGE);
      memcpy(m->stable + page * PS_PAGE, m->scratch, PS_PAGE);
      m->dirty[page] = 0;
    }
  if (cut)
    _exit(77);
  return 0;
}
static int batch_model_reserve(void *context, int fd, off_t at, off_t n) {
  batch_crash_model *m = context;
  int cut = batch_crash_here(m);
  if (cut && m->cut != 1)
    _exit(77);
  int rc = fallocate(fd, 0, at, n);
  if (cut) {
    REQUIRE(!rc);
    _exit(77);
  }
  return rc;
}
static void batch_crash_verify(const char *path, ps_pouch_state_options *o,
                               int operation, int acknowledged, lc_error *e) {
  lc_pouch *p = NULL;
  lc_pouch_state_write_result w = {0};
  lc_pouch_state_read_result value = {0}, staged = {0};
  o->io = NULL;
  staged_open(path, 0, 0, o, &p, e);
  ok(lc_pouch_state_read_metadata(p, "staged", "key", &value, e), e);
  ok(lc_pouch_state_read_metadata(p, "staged", "key/.staging/attempt", &staged,
                                  e),
     e);
  int complete = !staged.found;
  int valid = !operation ? value.found && value.version == (complete ? 2U : 1U)
              : operation == 1 ? value.found && value.version == 1
              : complete       ? !value.found
                               : value.found && value.version == 1;
  if (!valid || (acknowledged && o->logical.durable_sync && !complete))
    fprintf(stderr,
            "batch recovery path=%s op=%d ack=%d sync=%d found=%d version=%llu "
            "stage=%d\n",
            path, operation, acknowledged, o->logical.durable_sync, value.found,
            (unsigned long long)value.version, staged.found);
  REQUIRE(valid);
  if (!operation) {
    REQUIRE(value.found && value.version == (complete ? 2 : 1));
    read_value(p, "staged", "key", 31, complete ? 12 : 11, complete ? 2 : 1, e);
  } else if (operation == 1) {
    REQUIRE(value.found && value.version == 1);
    read_value(p, "staged", "key", 31, 11, 1, e);
  } else {
    REQUIRE(complete ? !value.found : value.found && value.version == 1);
    if (!complete)
      read_value(p, "staged", "key", 31, 11, 1, e);
  }
  if (!complete) {
    REQUIRE(staged.version == 2 &&
            staged.staged_delete_marker == (operation == 2));
    if (operation != 2)
      read_value(p, "staged", "key/.staging/attempt", 31, 12, 2, e);
  }
  if (acknowledged && o->logical.durable_sync)
    REQUIRE(complete);
  lc_pouch_state_read_result_cleanup(&allocator, &value);
  lc_pouch_state_read_result_cleanup(&allocator, &staged);
  int discarded;
  if (!complete) {
    if (operation == 1)
      ok(lc_pouch_state_discard_staged(p, "staged", "key", "attempt",
                                       &discarded, e),
         e);
    else
      ok(lc_pouch_state_commit_staged(p, "staged", "key", "attempt", &w, e), e);
  }
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  staged_absent(p, "key/.staging/attempt", e);
  sequence_recovery_compact(p, "staged", 0, e);
  lc_pouch_close(p);
  REQUIRE(!live);
  staged_open(path, 0, 0, o, &p, e);
  staged_absent(p, "key/.staging/attempt", e);
  if (operation == 2)
    staged_absent(p, "key", e);
  else
    read_value(p, "staged", "key", 31, operation ? 11 : 12, operation ? 1 : 2,
               e);
  lc_pouch_close(p);
  REQUIRE(!live);
}
typedef struct batch_crash_counts {
  size_t calls, members;
} batch_crash_counts;
static batch_crash_counts batch_crash_case(const char *path, size_t stop,
                                           int cut, int crypto, int sync,
                                           int rotating, int operation) {
  int folded = operation == 3;
  if (stop == SIZE_MAX)
    fprintf(stderr, "batch crash baseline crypto=%d sync=%d rotate=%d op=%d\n",
            crypto, sync, rotating, operation);
  char image_path[1500];
  REQUIRE(snprintf(image_path, sizeof(image_path), "%s-stable", path) <
          (int)sizeof(image_path));
  int image = open(image_path, O_RDWR | O_CREAT | O_EXCL, 0600);
  REQUIRE(image >= 0 && ftruncate(image, PS_DEFAULT_CAPACITY) == 0);
  batch_crash_model m = {0};
  m.folded = folded;
  if (folded)
    operation = 0;
  m.stable = mmap(NULL, PS_DEFAULT_CAPACITY, PROT_READ | PROT_WRITE, MAP_SHARED,
                  image, 0);
  m.dirty = calloc(PS_DEFAULT_CAPACITY / PS_PAGE, 1);
  m.scratch = malloc(PS_PAGE);
  REQUIRE(m.stable != MAP_FAILED && m.dirty && m.scratch);
  ps_io io = {&m,
              batch_model_read,
              batch_model_write,
              batch_model_sync,
              batch_model_reserve,
              NULL};
  ps_pouch_state_options o = options(crypto, sync);
  o.io = &io;
  o.initial_capacity = o.maximum_capacity = PS_DEFAULT_CAPACITY;
  o.logical.segment_target_bytes = rotating ? 1 : 8 * PS_MIB;
  lc_error e;
  lc_error_init(&e);
  lc_pouch *p = NULL;
  staged_open(path, 0, 1, &o, &p, &e);
  lc_pouch_state_write_result w = {0};
  input in = source(31, 11);
  ok(put(p, "staged", "key", &in, NULL, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  if (folded) {
    ps_namespace *ns = NULL;
    ok(ps_root_namespace_acquire(ps_pouch_state_root(p), "staged", 0, &ns, &e),
       &e);
    ok(ps_namespace_checkpoint_flush(ns, &e), &e);
    ps_namespace_release(ns);
  }
  staged_put(p, "attempt", operation == 2 ? 0 : 31, 12, 2, 0, 0, operation == 2,
             &e);
  /* Establish the seed independently of structural barriers. In particular,
   * a NoSync bodyless intent need not have reached the durable image yet. */
  ok(ps_flush(ps_root_space(ps_pouch_state_root(p)), &e), &e);
  lc_pouch_close(p);
  REQUIRE(!live);
  int report[2];
  REQUIRE(pipe(report) == 0);
  pid_t child = fork();
  REQUIRE(child >= 0);
  if (!child) {
    REQUIRE(close(report[0]) == 0);
    staged_open(path, 0, 0, &o, &p, &e);
    lc_pouch_state_read_result r = {0};
    ok(lc_pouch_state_read_metadata(p, "staged", "key/.staging/attempt", &r,
                                    &e),
       &e);
    REQUIRE(r.found);
    lc_pouch_state_read_result_cleanup(&allocator, &r);
    m.calls = 0;
    m.stop = stop;
    m.cut = cut;
    m.armed = 1;
    int discarded;
    if (operation == 1) {
      ok(lc_pouch_state_discard_staged(p, "staged", "key", "attempt",
                                       &discarded, &e),
         &e);
      REQUIRE(discarded);
    } else {
      ok(lc_pouch_state_commit_staged(p, "staged", "key", "attempt", &w, &e),
         &e);
      REQUIRE(w.version == 2);
    }
    batch_crash_counts counts = {m.calls, m.terminal_members};
    REQUIRE(write(report[1], &counts, sizeof(counts)) == sizeof(counts));
    _exit(0); /* Deliberately skip Pouch close and any cleanup durability. */
  }
  REQUIRE(close(report[1]) == 0);
  int status;
  REQUIRE(waitpid(child, &status, 0) == child && WIFEXITED(status));
  int acknowledged = WEXITSTATUS(status) == 0;
  batch_crash_counts counts = {0};
  ssize_t got = read(report[0], &counts, sizeof(counts));
  REQUIRE(close(report[0]) == 0);
  if (stop != SIZE_MAX && (acknowledged || WEXITSTATUS(status) != 77 || got))
    fprintf(stderr,
            "batch cut not reached stop=%lu cut=%d crypto=%d sync=%d rotate=%d "
            "op=%d status=%d calls=%lu\n",
            (unsigned long)stop, cut, crypto, sync, rotating, operation, status,
            (unsigned long)counts.calls);
  REQUIRE(stop == SIZE_MAX
              ? acknowledged && got == sizeof(counts)
              : !acknowledged && WEXITSTATUS(status) == 77 && !got);
  REQUIRE(munmap(m.stable, PS_DEFAULT_CAPACITY) == 0 && close(image) == 0);
  free(m.dirty);
  free(m.scratch);
  /* The real file models process death with surviving page cache. The image
   * independently models loss of every write not covered by a successful sync.
   */
  batch_crash_verify(path, &o, operation, acknowledged, &e);
  batch_crash_verify(image_path, &o, operation, acknowledged, &e);
  REQUIRE(unlink(path) == 0 && unlink(image_path) == 0);
  lc_error_cleanup(&e);
  return counts;
}
static void staging_crash_matrix(const char *path, int crypto, int sync,
                                 int rotating) {
  size_t cases = 0, sites = 0;
  int operations = rotating ? 3 : 4;
  for (int operation = 0; operation < operations; ++operation) {
    batch_crash_counts counts =
        batch_crash_case(path, SIZE_MAX, 0, crypto, sync, rotating, operation);
    REQUIRE(counts.calls && counts.members > 1);
    if (operation == 3)
      REQUIRE(counts.members == 2);
    ++cases;
    sites += counts.calls;
    for (size_t stop = 1; stop <= counts.calls; ++stop)
      for (int cut = 0; cut < 3; ++cut) {
        (void)batch_crash_case(path, stop, cut, crypto, sync, rotating,
                               operation);
        ++cases;
      }
    /* Cut the native revision header and every partial member prefix,
     * including the coverage member after the logical transaction members. */
    for (int cut = 3; cut <= (int)counts.members + 3; ++cut) {
      (void)batch_crash_case(path, 0, cut, crypto, sync, rotating, operation);
      ++cases;
    }
  }
  printf("batch process-death/lost-write cases: %lu; operation sites: %lu\n",
         (unsigned long)cases, (unsigned long)sites);
}
#include "abandoned_pouch_cases.h"
#include "body_select_client_cases.h"
#include "ordered_read_cases.h"
static void shared_state(const char *path, const char *directory) {
  for (int durable = 0; durable <= 1; ++durable) {
    lc_error e = {0};
    ps_pouch_state_options o = shared_options(durable ? 3 : 0, durable);
    lc_pouch *a = NULL, *b = NULL;
    lc_pouch_state_write_result w = {0};
    lc_pouch_state_read_result old = {0}, current = {0};
    lc_pouch_state_write_options expected = {0}, metadata = {0};
    input in = source(41, 1);
    gate held = {PTHREAD_MUTEX_INITIALIZER, PTHREAD_COND_INITIALIZER, 0, 0};
    pthread_t thread;
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &a, &e), &e);
    ok(put(a, "held", "key", &in, NULL, &w, &e), &e);
    REQUIRE(w.version == 1 && w.index_seq == 1);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &b, &e), &e);
    ok(lc_pouch_state_read(b, "held", "key", &old, &e), &e);
    REQUIRE(old.found && old.version == 1 && old.bytes == 41);
    job writer = {a, &held, 0, 0, 0, 0};
    REQUIRE(pthread_create(&thread, NULL, held_writer, &writer) == 0);
    pthread_mutex_lock(&held.mutex);
    while (!held.entered)
      pthread_cond_wait(&held.changed, &held.mutex);
    pthread_mutex_unlock(&held.mutex);
    in = source(43, 3);
    expected.has_expected_version = 1;
    expected.expected_version = 1;
    REQUIRE(put(b, "held", "key", &in, &expected, &w, &e) == LC_ERR_PENDING);
    REQUIRE(in.calls == 0);
    clear(&e);
    REQUIRE(lc_pouch_state_read_metadata(b, "held", "key", &current, &e) ==
            LC_ERR_PENDING);
    clear(&e);
    ok(put(b, "independent", "key", &in, NULL, &w, &e), &e);
    REQUIRE(w.version == 1 && w.index_seq == 1);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    pthread_mutex_lock(&held.mutex);
    held.released = 1;
    pthread_cond_broadcast(&held.changed);
    pthread_mutex_unlock(&held.mutex);
    REQUIRE(pthread_join(thread, NULL) == 0);
    REQUIRE(writer.rc == LC_OK);
    pthread_mutex_destroy(&held.mutex);
    pthread_cond_destroy(&held.changed);

    in = source(45, 5);
    REQUIRE(put(b, "held", "key", &in, &expected, &w, &e) == LC_ERR_INVALID);
    REQUIRE(in.calls == 0);
    clear(&e);
    ok(lc_pouch_state_read_metadata(b, "held", "key", &current, &e), &e);
    REQUIRE(current.found && current.version == 2 && current.index_seq == 2);
    lc_pouch_state_read_result_cleanup(&allocator, &current);
    metadata.has_expected_version = 1;
    metadata.expected_version = 2;
    metadata.has_metadata = 1;
    metadata.metadata = (const unsigned char *)"peer";
    metadata.metadata_length = 4;
    ok(lc_pouch_state_update_metadata(b, "held", "key", &metadata, &w, &e), &e);
    REQUIRE(w.version == 2 && w.index_seq == 3);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    /* The publishing handle retains its initialized projection. The peer
     * must rebuild from the selected checkpoint even though the tail agrees. */
    fail_shared_view = 1;
    ok(lc_pouch_state_read_metadata(b, "held", "key", &current, &e), &e);
    REQUIRE(current.index_seq == 3 && fail_shared_view);
    lc_pouch_state_read_result_cleanup(&allocator, &current);
    REQUIRE(lc_pouch_state_read_metadata(a, "held", "key", &current, &e) ==
            LC_ERR_TRANSPORT);
    REQUIRE(!current.found && !fail_shared_view);
    clear(&e);
    ok(lc_pouch_state_read_metadata(a, "held", "key", &current, &e), &e);
    REQUIRE(current.found && current.version == 2 && current.index_seq == 3 &&
            current.metadata_length == 4 &&
            !memcmp(current.metadata, "peer", 4));
    lc_pouch_state_read_result_cleanup(&allocator, &current);
    drain(old.body, 41, 1, &e);
    lc_pouch_state_read_result_cleanup(&allocator, &old);

    in.pub.impl = &in;
    ok(lc_pouch_state_stage_write(b, "held", "transactional", "attempt",
                                  &in.pub, NULL, &w, &e),
       &e);
    REQUIRE(w.index_seq == 4);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    ok(lc_pouch_state_commit_staged(a, "held", "transactional", "attempt", &w,
                                    &e),
       &e);
    REQUIRE(w.version == 1 && w.index_seq > 4);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    read_value(b, "held", "transactional", 45, 5, 1, &e);
    lc_pouch_close(b);
    lc_pouch_close(a);
    REQUIRE(live == 0);
    one_file(directory);
    a = NULL;
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &a, &e), &e);
    read_value(a, "held", "transactional", 45, 5, 1, &e);
    read_value(a, "independent", "key", 43, 3, 1, &e);
    lc_pouch_close(a);
    REQUIRE(live == 0 && unlink(path) == 0);
    clear(&e);
  }
}
typedef struct replay_probe {
  const lc_pouch_storage_ops *storage;
  size_t full, suffix, applied, fail_at;
  size_t delta, selected, fail_slot;
  int fail_code, missing_slot;
} replay_probe;
typedef struct replay_probe_visit {
  lc_pouch_storage_visit_fn visit;
  void *context;
  size_t seen;
} replay_probe_visit;
static replay_probe *active_replay_probe;
static int count_full_replay(void *context, void *ns,
                             lc_pouch_storage_namespace_info *info,
                             enum lc_pouch_storage_replay_mode mode,
                             lc_pouch_storage_visit_fn visit, void *opaque,
                             lc_error *e) {
  ++active_replay_probe->full;
  return active_replay_probe->storage->replay(context, ns, info, mode, visit,
                                              opaque, e);
}
static int count_suffix_record(void *context, uint64_t segment,
                               const lc_pouch_state_entry *record,
                               lc_error *e) {
  replay_probe_visit *probe = context;
  int rc;
  if (++probe->seen == active_replay_probe->fail_at)
    return lc_error_set(e, active_replay_probe->fail_code, 0,
                        "injected suffix replay failure", NULL, NULL, "test");
  rc = probe->visit(probe->context, segment, record, e);
  if (rc == LC_OK)
    ++active_replay_probe->applied;
  return rc;
}
static int count_suffix_replay(void *context, void *ns,
                               const lc_pouch_storage_namespace_info *info,
                               uint64_t start, lc_pouch_storage_visit_fn visit,
                               void *opaque, lc_error *e) {
  replay_probe_visit probe = {visit, opaque, 0};
  ++active_replay_probe->suffix;
  return active_replay_probe->storage->replay_suffix(
      context, ns, info, start, count_suffix_record, &probe, e);
}
typedef struct refresh_probe {
  const lc_pouch_storage_state_refresh *refresh;
  size_t seen;
} refresh_probe;
static void count_refresh_begin(void *context, int incremental,
                                lc_pouch_storage_state_slot *slots,
                                size_t count) {
  refresh_probe *probe = context;
  if (incremental)
    ++active_replay_probe->delta;
  else
    ++active_replay_probe->full;
  probe->refresh->begin(probe->refresh->context, incremental, slots, count);
}
static int count_refresh_slot(void *context, uint64_t slot,
                              const lc_pouch_state_entry *entry, lc_error *e) {
  refresh_probe *probe = context;
  if (++probe->seen == active_replay_probe->fail_slot)
    return lc_error_set(e, LC_ERR_NOMEM, 0, "injected changed-slot failure",
                        NULL, NULL, "test");
  int rc = probe->refresh->selected(probe->refresh->context, slot, entry, e);
  if (rc == LC_OK)
    ++active_replay_probe->selected;
  return rc;
}
static int forward_refresh_record(void *context, uint64_t segment,
                                  const lc_pouch_state_entry *entry,
                                  lc_error *e) {
  refresh_probe *probe = context;
  return probe->refresh->visit(probe->refresh->context, segment, entry, e);
}
static int count_refresh_state(void *context, void *ns,
                               lc_pouch_storage_namespace_info *info,
                               const lc_pouch_storage_state_refresh *refresh,
                               lc_error *e) {
  lc_pouch_storage_state_refresh counted = *refresh;
  refresh_probe probe = {refresh, 0};
  lc_pouch_storage_state_slot *missing = NULL;
  counted.context = &probe;
  counted.begin = count_refresh_begin;
  counted.selected = count_refresh_slot;
  counted.visit = forward_refresh_record;
  if (active_replay_probe->missing_slot) {
    REQUIRE(refresh->previous_count);
    missing = malloc(refresh->previous_count * sizeof(*missing));
    REQUIRE(missing);
    memcpy(missing, refresh->previous,
           refresh->previous_count * sizeof(*missing));
    missing[refresh->previous_count - 1].id = UINT64_MAX;
    counted.previous = missing;
    active_replay_probe->missing_slot = 0;
  }
  int rc = active_replay_probe->storage->refresh_state(context, ns, info,
                                                       &counted, e);
  free(missing);
  return rc;
}
static void delta_put(lc_pouch *pouch, const char *key, unsigned char seed,
                      lc_error *e) {
  lc_pouch_state_write_result result = {0};
  input in = source(59, seed);
  ok(put(pouch, "delta", key, &in, NULL, &result, e), e);
  lc_pouch_state_write_result_cleanup(&allocator, &result);
}
static void shared_state_delta(const char *path) {
  for (int durable = 0; durable <= 1; ++durable) {
    lc_error e = {0};
    ps_pouch_state_options o = shared_options(durable ? 3 : 0, durable);
    lc_pouch *a = NULL, *b = NULL;
    lc_pouch_state_read_result held = {0}, read = {0};
    lc_pouch_storage_ops storage;
    replay_probe probe = {0};
    ps_namespace *ns = NULL;
    ps_namespace_view *stale = NULL;
    lc_pouch_storage_namespace_info original, changed;
    lc_pouch_state_write_options metadata = {0};
    lc_pouch_state_write_result write = {0};
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &a, &e), &e);
    for (unsigned int i = 0; i < 6; ++i) {
      char key[16];
      snprintf(key, sizeof(key), "base-%u", i);
      delta_put(a, key, (unsigned char)i, &e);
    }
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &b, &e), &e);
    probe.storage = b->storage.ops;
    storage = *probe.storage;
    storage.replay = count_full_replay;
    storage.replay_suffix = count_suffix_replay;
    storage.refresh_state = count_refresh_state;
    active_replay_probe = &probe;
    b->storage.ops = &storage;
    ok(lc_pouch_state_read(b, "delta", "base-0", &held, &e), &e);
    REQUIRE(held.found && held.version == 1 && probe.full == 1 &&
            !probe.suffix);
    delta_put(a, "new", 6, &e);
    delta_put(a, "base-0", 7, &e);
    ok(lc_pouch_state_read_metadata(b, "delta", "base-0", &read, &e), &e);
    REQUIRE(read.found && read.version == 2 && read.index_seq == 8 &&
            probe.full == 1 && probe.suffix == 1 && probe.applied == 2);
    lc_pouch_state_read_result_cleanup(&allocator, &read);
    read_value(b, "delta", "base-5", 59, 5, 1, &e);
    read_value(b, "delta", "new", 59, 6, 1, &e);
    drain(held.body, 59, 0, &e);
    lc_pouch_state_read_result_cleanup(&allocator, &held);

    delta_put(a, "base-1", 8, &e);
    delta_put(a, "base-2", 9, &e);
    probe.fail_at = 2;
    probe.fail_code = LC_ERR_NOMEM;
    REQUIRE(lc_pouch_state_read_metadata(b, "delta", "base-2", &read, &e) ==
            LC_ERR_NOMEM);
    REQUIRE(!read.found && probe.full == 1 && probe.suffix == 2 &&
            probe.applied == 3);
    clear(&e);
    probe.fail_at = 0;
    read_value(b, "delta", "base-1", 59, 8, 2, &e);
    read_value(b, "delta", "base-2", 59, 9, 2, &e);
    REQUIRE(probe.full == 2 && probe.suffix == 2);

    ok(ps_root_namespace_acquire(ps_pouch_state_root(a), "delta", 0, &ns, &e),
       &e);
    ok(ps_namespace_projection(ns, &original, &e), &e);
    metadata.has_metadata = 1;
    metadata.metadata = (const unsigned char *)"at fixed tail";
    metadata.metadata_length = 13;
    ok(lc_pouch_state_update_metadata(a, "delta", "base-0", &metadata, &write,
                                      &e),
       &e);
    lc_pouch_state_write_result_cleanup(&allocator, &write);
    ok(ps_namespace_projection(ns, &changed, &e), &e);
    REQUIRE(changed.tail == original.tail &&
            changed.checkpoint_epoch > original.checkpoint_epoch);
    ok(lc_pouch_state_read_metadata(b, "delta", "base-0", &read, &e), &e);
    REQUIRE(read.found && read.version == 2 && read.index_seq == 11 &&
            read.metadata_length == 13 &&
            !memcmp(read.metadata, "at fixed tail", 13) && probe.full == 3 &&
            probe.suffix == 2);
    lc_pouch_state_read_result_cleanup(&allocator, &read);
    ok(ps_namespace_rotate(ns, changed.active_segment, &e), &e);
    REQUIRE(ps_namespace_view_suffix_open(ns, &changed, 0, &stale, &e) ==
                LC_ERR_PENDING &&
            !stale);
    clear(&e);
    ps_namespace_release(ns);
    delta_put(a, "rotated", 10, &e);
    read_value(b, "delta", "rotated", 59, 10, 1, &e);
    REQUIRE(probe.full == 4 && probe.suffix == 2);

    delta_put(a, "base-5", 11, &e);
    delta_put(a, "rotated", 12, &e);
    probe.fail_at = 2;
    probe.fail_code = LC_ERR_PENDING;
    read_value(b, "delta", "rotated", 59, 12, 2, &e);
    read_value(b, "delta", "base-5", 59, 11, 2, &e);
    REQUIRE(probe.full == 5 && probe.suffix == 3 && probe.applied == 4);
    b->storage.ops = probe.storage;
    active_replay_probe = NULL;
    lc_pouch_close(b);
    lc_pouch_close(a);
    REQUIRE(live == 0 && unlink(path) == 0);
  }
}
static void delta_metadata(lc_pouch *pouch, const char *name, const char *key,
                           const char *value, lc_error *e) {
  lc_pouch_state_write_options options = {0};
  lc_pouch_state_write_result written = {0};
  options.has_metadata = 1;
  options.metadata = (const unsigned char *)value;
  options.metadata_length = strlen(value);
  ok(lc_pouch_state_update_metadata(pouch, name, key, &options, &written, e),
     e);
  lc_pouch_state_write_result_cleanup(&allocator, &written);
}
static void expect_delta_metadata(lc_pouch *pouch, const char *name,
                                  const char *key, const char *value,
                                  lc_error *e) {
  lc_pouch_state_read_result read = {0};
  ok(lc_pouch_state_read_metadata(pouch, name, key, &read, e), e);
  REQUIRE(read.found && read.metadata_length == strlen(value) &&
          !memcmp(read.metadata, value, read.metadata_length));
  lc_pouch_state_read_result_cleanup(&allocator, &read);
}
static void shared_state_checkpoint_refresh(const char *path) {
  for (int durable = 0; durable <= 1; ++durable) {
    lc_error e = {0};
    ps_pouch_state_options o = shared_options(durable ? 3 : 0, durable);
    lc_pouch *a = NULL, *b = NULL;
    ps_namespace *ns = NULL;
    lc_pouch_state_read_result held = {0}, read = {0};
    lc_pouch_state_write_result written = {0};
    lc_pouch_storage_ops storage;
    lc_pouch_generation peer_index, local_index, peer_query, local_query;
    replay_probe probe = {0};
    ok(ps_pouch_state_open(path, 1, &allocator, &o, &a, &e), &e);
    for (unsigned int i = 0; i < 6; ++i) {
      char key[16];
      snprintf(key, sizeof(key), "base-%u", i);
      delta_put(a, key, (unsigned char)i, &e);
    }
    ok(ps_root_namespace_acquire(ps_pouch_state_root(a), "delta", 0, &ns, &e),
       &e);
    ok(lc_pouch_state_with_namespace_lock(a, "delta", checkpoint_locked, ns,
                                          &e),
       &e);
    ps_namespace_release(ns);
    ok(ps_pouch_state_open(path, 0, &allocator, &o, &b, &e), &e);
    probe.storage = b->storage.ops;
    storage = *probe.storage;
    storage.refresh_state = count_refresh_state;
    active_replay_probe = &probe;
    b->storage.ops = &storage;
    ok(lc_pouch_state_read(b, "delta", "base-0", &held, &e), &e);
    REQUIRE(held.found && held.version == 1 && probe.full == 1 &&
            !probe.delta && probe.selected == 6);

    delta_put(a, "base-0", 17, &e);
    delta_metadata(a, "delta", "base-1", "peer-1", &e);
    read_value(b, "delta", "base-0", 59, 17, 2, &e);
    expect_delta_metadata(b, "delta", "base-1", "peer-1", &e);
    REQUIRE(probe.full == 1 && probe.delta == 1 && probe.selected == 8);

    delta_metadata(b, "delta", "base-2", "local-2", &e);
    delta_metadata(b, "delta", "local", "local-new", &e);
    delta_metadata(a, "delta", "base-3", "peer-3", &e);
    expect_delta_metadata(b, "delta", "base-2", "local-2", &e);
    expect_delta_metadata(b, "delta", "local", "local-new", &e);
    expect_delta_metadata(b, "delta", "base-3", "peer-3", &e);
    REQUIRE(probe.full == 1 && probe.delta == 2 && probe.selected == 11);
    ok(lc_pouch_state_index_seq(a, "delta", &peer_index, &e), &e);
    ok(lc_pouch_state_query_index_seq(a, "delta", &peer_query, &e), &e);
    ok(lc_pouch_state_index_seq(b, "delta", &local_index, &e), &e);
    ok(lc_pouch_state_query_index_seq(b, "delta", &local_query, &e), &e);
    REQUIRE(peer_index == local_index && peer_query == local_query);

    storage.replay_suffix = count_suffix_replay;
    delta_put(a, "base-0", 19, &e);
    read_value(b, "delta", "base-0", 59, 19, 3, &e);
    REQUIRE(probe.full == 1 && probe.delta == 2 && probe.suffix == 1 &&
            probe.selected == 11);
    ok(ps_root_namespace_acquire(ps_pouch_state_root(a), "delta", 0, &ns, &e),
       &e);
    ok(lc_pouch_state_with_namespace_lock(a, "delta", checkpoint_locked, ns,
                                          &e),
       &e);
    ps_namespace_release(ns);
    read_value(b, "delta", "base-0", 59, 19, 3, &e);
    REQUIRE(probe.full == 1 && probe.delta == 3 && probe.selected == 12);

    delta_metadata(a, "delta", "base-4", "peer-4", &e);
    ok(lc_pouch_state_delete(a, "delta", "base-5", NULL, &written, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &written);
    probe.fail_slot = 2;
    REQUIRE(lc_pouch_state_read_metadata(b, "delta", "base-4", &read, &e) ==
            LC_ERR_NOMEM);
    REQUIRE(!read.found && probe.full == 1 && probe.delta == 4 &&
            probe.selected == 13);
    clear(&e);
    probe.fail_slot = 0;
    expect_delta_metadata(b, "delta", "base-4", "peer-4", &e);
    ok(lc_pouch_state_read_metadata(b, "delta", "base-5", &read, &e), &e);
    REQUIRE(!read.found && probe.full == 2 && probe.delta == 4 &&
            probe.selected == 20);
    lc_pouch_state_read_result_cleanup(&allocator, &read);
    drain(held.body, 59, 0, &e);
    lc_pouch_state_read_result_cleanup(&allocator, &held);

    delta_metadata(a, "delta", "base-1", "after-conflict", &e);
    probe.missing_slot = 1;
    expect_delta_metadata(b, "delta", "base-1", "after-conflict", &e);
    REQUIRE(probe.full == 3 && probe.delta == 4 && probe.selected == 27 &&
            !probe.missing_slot);

    delta_metadata(a, "metadata-only", "first", "before", &e);
    delta_metadata(a, "metadata-only", "second", "keep", &e);
    expect_delta_metadata(b, "metadata-only", "first", "before", &e);
    REQUIRE(probe.full == 4 && probe.selected == 29);
    delta_metadata(a, "metadata-only", "first", "after", &e);
    expect_delta_metadata(b, "metadata-only", "first", "after", &e);
    expect_delta_metadata(b, "metadata-only", "second", "keep", &e);
    REQUIRE(probe.full == 4 && probe.delta == 5 && probe.selected == 30);
    b->storage.ops = probe.storage;
    active_replay_probe = NULL;
    lc_pouch_close(b);
    lc_pouch_close(a);
    REQUIRE(!live && !unlink(path));
    lc_error_cleanup(&e);
  }
}
static void shared_state_committed_index_failure(const char *path) {
  lc_error e = {0};
  ps_pouch_state_options o = shared_options(0, 0);
  lc_pouch *pouch = NULL;
  lc_pouch_state_write_options write = {0};
  lc_pouch_state_write_result result = {0};
  input body = source(59, 17);
  o.logical.query_indexing_enabled = 1;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &pouch, &e), &e);
  delta_put(pouch, "before", 16, &e);
  write.query_index_operation_active = 1;
  REQUIRE(put(pouch, "delta", "committed", &body, &write, &result, &e) ==
          LC_ERR_INVALID);
  REQUIRE(body.calls && e.message && strstr(e.message, "requires an id"));
  clear(&e);
  lc_pouch_state_write_result_cleanup(&allocator, &result);
  read_value(pouch, "delta", "committed", 59, 17, 1, &e);
  read_value(pouch, "delta", "before", 59, 16, 1, &e);
  lc_pouch_close(pouch);
  REQUIRE(live == 0 && unlink(path) == 0);
}
typedef struct abandoned_producer {
  int notify, started;
} abandoned_producer;
static size_t append_then_wait(lc_source *source, void *buffer, size_t bytes,
                               lc_error *e) {
  abandoned_producer *producer = source->impl;
  (void)e;
  if (!producer->started) {
    producer->started = 1;
    memset(buffer, 'X', bytes);
    return bytes;
  }
  REQUIRE(write(producer->notify, "W", 1) == 1);
  for (;;)
    pause();
}
static void shared_state_child(const char *path, int notify) {
  ps_pouch_state_options o = shared_options(0, 1);
  lc_pouch *p = NULL;
  lc_error e = {0};
  lc_pouch_state_write_result result = {0};
  abandoned_producer producer = {notify, 0};
  lc_source source = {0};
  source.impl = &producer;
  source.read = append_then_wait;
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  (void)lc_pouch_state_write(p, "shared", "key", &source, NULL, &result, &e);
  fprintf(stderr, "abandoned writer returned: %s\n",
          e.message ? e.message : "?");
  _exit(1);
}
static void shared_state_crash(const char *path) {
  lc_error e = {0};
  ps_pouch_state_options o = shared_options(0, 1);
  lc_pouch *p = NULL;
  lc_pouch_state_read_result current = {0};
  lc_pouch_state_write_result w = {0};
  input in = source(41, 1);
  int notify[2], status;
  char byte;
  ok(ps_pouch_state_open(path, 1, &allocator, &o, &p, &e), &e);
  ok(put(p, "shared", "key", &in, NULL, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  REQUIRE(pipe(notify) == 0);
  pid_t child = fork();
  REQUIRE(child >= 0);
  if (child == 0) {
    char fd[24];
    REQUIRE(close(notify[0]) == 0);
    snprintf(fd, sizeof(fd), "%d", notify[1]);
    execlp(executable_path, executable_path, "--shared-state-child", path, fd,
           (char *)NULL);
    _exit(127);
  }
  REQUIRE(close(notify[1]) == 0);
  REQUIRE(read(notify[0], &byte, 1) == 1 && byte == 'W');
  REQUIRE(lc_pouch_state_read_metadata(p, "shared", "key", &current, &e) ==
          LC_ERR_PENDING);
  clear(&e);
  REQUIRE(kill(child, SIGKILL) == 0 && waitpid(child, &status, 0) == child &&
          WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
  REQUIRE(close(notify[0]) == 0);
  read_value(p, "shared", "key", 41, 1, 1, &e);
  in = source(43, 2);
  ok(put(p, "shared", "key", &in, NULL, &w, &e), &e);
  REQUIRE(w.version == 2 && w.index_seq == 2);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  lc_pouch_close(p);
  ok(ps_pouch_state_open(path, 0, &allocator, &o, &p, &e), &e);
  read_value(p, "shared", "key", 43, 2, 2, &e);
  lc_pouch_close(p);
  REQUIRE(live == 0 && unlink(path) == 0);
  clear(&e);
}
static void legacy_state_import(const char *path, const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int codec = 0; codec < 4; ++codec) {
    char legacy[1400];
    ps_pouch_state_options o = options(codec, 0);
    lc_pouch *source_pouch = NULL, *target = NULL;
    lc_pouch_state_write_result w = {0};
    lc_pouch_state_read_result r = {0};
    lc_pouch_state_write_options meta = {0};
    lc_pouch_retention_work retention = {0};
    lc_pouch_generation index, query, observed;
    char xid[LC_XID_STRING_SIZE];
    char *marker, *outbox_key, *state_key;
    size_t body_length = codec == 0 ? 12 * PS_MIB + 3 : 262147;
    input in = source(body_length, 4);
    o.logical.segment_target_bytes = 1;
    REQUIRE(snprintf(legacy, sizeof(legacy), "%s/legacy-%d", directory, codec) <
            (int)sizeof(legacy));
    ok(lc_pouch_open(legacy, &allocator, &o.logical, &source_pouch, &e), &e);
    ok(put(source_pouch, "tenant/log", "live", &in, NULL, &w, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    in = source(19, 8);
    ok(put(source_pouch, "tenant/log", "deleted", &in, NULL, &w, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    ok(lc_pouch_state_delete(source_pouch, "tenant/log", "deleted", NULL, &w,
                             &e),
       &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    sequence_recovery_compact(source_pouch, "tenant/log", 1, &e);
    meta.has_metadata = 1;
    meta.metadata = (const unsigned char *)"imported";
    meta.metadata_length = 8;
    meta.has_retention = 1;
    meta.retention = 4102444800LL;
    ok(lc_pouch_state_update_metadata(source_pouch, "tenant/log", "live", &meta,
                                      &w, &e),
       &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    staged_put(source_pouch, "pending", 65569, 5, 1, 0, 0, 0, &e);
    ok(lc_xid_new(xid, &e), &e);
    ok(lc_pouch_retention_work_write(source_pouch, "tenant/log",
                                     LC_POUCH_RETENTION_ACTIVE, xid, "live", 2,
                                     1, &e),
       &e);
    ok(lc_pouch_outbox_state_reclaim_marker_write(source_pouch, "tenant/log",
                                                  "pending", "outbox/key",
                                                  "state/key", &e),
       &e);
    ok(lc_pouch_state_index_seq(source_pouch, "tenant/log", &index, &e), &e);
    ok(lc_pouch_state_query_index_seq(source_pouch, "tenant/log", &query, &e),
       &e);

    ok(ps_pouch_state_open(path, 1, &allocator, &o, &target, &e), &e);
    ok(ps_pouch_import_legacy(source_pouch, target, NULL, &e), &e);
    ok(target->storage.ops->flush(target->storage.context, &e), &e);
    lc_pouch_close(target);
    lc_pouch_close(source_pouch);
    REQUIRE(!live);

    ok(ps_pouch_state_open(path, 0, &allocator, &o, &target, &e), &e);
    read_value(target, "tenant/log", "live", body_length, 4, 1, &e);
    if (codec == 0) {
      struct stat info;
      REQUIRE(stat(path, &info) == 0 && (uint64_t)info.st_size > body_length &&
              info.st_size % PS_MIB == 0);
    }
    ok(lc_pouch_state_read_metadata(target, "tenant/log", "live", &r, &e), &e);
    REQUIRE(r.retention == meta.retention && r.metadata_length == 8 &&
            !memcmp(r.metadata, "imported", 8));
    lc_pouch_state_read_result_cleanup(&allocator, &r);
    ok(lc_pouch_state_read_metadata(target, "tenant/log", "deleted", &r, &e),
       &e);
    REQUIRE(!r.found);
    lc_pouch_state_read_result_cleanup(&allocator, &r);
    ok(lc_pouch_state_index_seq(target, "tenant/log", &observed, &e), &e);
    REQUIRE(observed == index);
    ok(lc_pouch_state_query_index_seq(target, "tenant/log", &observed, &e), &e);
    REQUIRE(observed == query);
    ok(lc_pouch_retention_work_read(target, "tenant/log", &retention, &e), &e);
    REQUIRE(retention.present && retention.phase == LC_POUCH_RETENTION_ACTIVE &&
            !strcmp(retention.key, "live") && !strcmp(retention.txn_id, xid) &&
            retention.fencing_token == 2 && retention.state_version == 1);
    lc_pouch_retention_work_cleanup(target, &retention);
    ok(lc_pouch_outbox_state_reclaim_marker_take(
           target, "tenant/log", NULL, &marker, &outbox_key, &state_key, &e),
       &e);
    REQUIRE(marker && outbox_key && state_key && !strcmp(marker, "pending") &&
            !strcmp(outbox_key, "outbox/key") &&
            !strcmp(state_key, "state/key"));
    lc_free_with_allocator(&allocator, marker);
    lc_free_with_allocator(&allocator, outbox_key);
    lc_free_with_allocator(&allocator, state_key);
    read_value(target, "staged", "key/.staging/pending", 65569, 5, 1, &e);
    ok(lc_pouch_state_commit_staged(target, "staged", "key", "pending", &w, &e),
       &e);
    REQUIRE(w.version == 1);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    read_value(target, "staged", "key", 65569, 5, 1, &e);
    staged_absent(target, "key/.staging/pending", &e);
    lc_pouch_close(target);
    REQUIRE(!live && unlink(path) == 0);
  }
  lc_error_cleanup(&e);
}

static void legacy_collection_import(const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int codec = 0; codec < 4; ++codec) {
    ps_pouch_state_options o = options(codec, 0);
    char legacy[1400], *endpoint = NULL;
    const char *endpoints[1];
    lc_client_config config;
    lc_collection_config collection_config;
    lc_collection_head_res before, after;
    lc_collection_append_req append = {0};
    lc_collection_append_res result;
    lc_collection_read_res rows;
    lc_pouch_maintenance_result maintenance = {0};
    lc_client *client = NULL;
    lc_collection *collection = NULL;
    lc_source *body = NULL;
    lc_sink *sink = NULL;
    const void *bytes;
    size_t length;

    REQUIRE(snprintf(legacy, sizeof(legacy), "%s/legacy-%d", directory, codec) <
            (int)sizeof(legacy));
    ok(lc_pouch_endpoint_build(legacy, NULL, 0, &endpoint, &e), &e);
    endpoints[0] = endpoint;
    lc_client_config_init(&config);
    config.allocator = allocator;
    config.endpoints = endpoints;
    config.endpoint_count = 1;
    config.pouch_compression = o.logical.compression;
    config.pouch_crypto_key = o.logical.crypto_key;
    ok(lc_pouch_legacy_client_open(&config, &client, &e), &e);
    lc_collection_config_init(&collection_config);
    collection_config.ns = "tenant/log";
    collection_config.name = "Journal";
    ok(lc_client_create_collection(client, &collection_config, &collection, &e),
       &e);
    append.append_id = "snapshot-entry";
    ok(lc_source_from_memory("{\"a\":1}", 7, &body, &e), &e);
    ok(lc_collection_append_staged(collection, &append, body, &result, &e), &e);
    lc_source_close(body);
    REQUIRE(result.position == 1);
    ok(lc_collection_compact(collection, 1, 0, &maintenance, &e), &e);
    REQUIRE(maintenance.compacted);
    lc_pouch_maintenance_result_cleanup(&allocator, &maintenance);
    append.append_id = "tail-entry";
    ok(lc_source_from_memory("{\"a\":2}", 7, &body, &e), &e);
    ok(lc_collection_append(collection, &append, body, &result, &e), &e);
    lc_source_close(body);
    REQUIRE(result.position == 2);
    ok(lc_collection_head(collection, &before, &e), &e);
    lc_collection_close(collection);
    lc_client_close(client);
    REQUIRE(!live);

    int rc = lc_client_open(&config, &client, &e);
    if (rc != LC_OK && e.detail)
      fprintf(stderr, "%s\n", e.detail);
    ok(rc, &e);
    ok(lc_client_open_collection(client, &collection_config, &collection, &e),
       &e);
    ok(lc_collection_head(collection, &after, &e), &e);
    REQUIRE(!strcmp(after.collection_id, before.collection_id) &&
            after.upper_position == 2 && after.live_count == 2);
    ok(lc_sink_to_memory(&sink, &e), &e);
    lc_collection_read_res_init(&rows);
    ok(lc_collection_read(collection, NULL, sink, &rows, &e), &e);
    ok(lc_sink_memory_bytes(sink, &bytes, &length, &e), &e);
    REQUIRE(length == 16 && !memcmp(bytes, "{\"a\":1}\n{\"a\":2}\n", length));
    lc_collection_read_res_cleanup(&rows);
    lc_sink_close(sink);
    append.append_id = "snapshot-entry";
    ok(lc_source_from_memory("{\"a\":1}", 7, &body, &e), &e);
    ok(lc_collection_append_staged(collection, &append, body, &result, &e), &e);
    lc_source_close(body);
    REQUIRE(result.duplicate && result.position == 1);
    lc_collection_close(collection);
    lc_client_close(client);
    lc_pouch_endpoint_free(endpoint);
    REQUIRE(!live && unlink(legacy) == 0);
  }
  lc_error_cleanup(&e);
}

typedef struct history_observation {
  ps_namespace *ns;
  unsigned int generations;
  int metadata;
} history_observation;

static int check_history_source(void *context,
                                const ps_namespace_source *source,
                                lc_error *e) {
  history_observation *history = context;
  ps_namespace_window *window = NULL;
  lc_pouch_state_entry record = {0};
  unsigned char *scratch = NULL;
  ps_frame frame;
  uint64_t next;
  int found, truncated;
  if (source->kind != PS_CATALOG_SEGMENT || !source->tail)
    return LC_OK;
  ok(ps_namespace_read_open(history->ns, source->kind, source->id, 0,
                            source->tail, &window, e),
     e);
  lc_pouch_record_io io = ps_namespace_read_input(window);
  ok(ps_frame_read(io, 0, source->tail, &scratch, &frame, e), e);
  REQUIRE(frame.framed);
  ok(lc_pouch_state_record_read(io, &allocator, source->leaf, frame.start,
                                frame.end, 0, 0, NULL, &record, &next, &found,
                                &truncated, e),
     e);
  REQUIRE(found && !truncated);
  if (!record.control && !strcmp(record.key, "versioned")) {
    REQUIRE(record.payload_span.present);
    if (record.record_type == LC_POUCH_STATE_RECORD_STATE_META)
      history->metadata = 1;
    else if (record.version == 1 || record.version == 2)
      history->generations |= 1U << record.version;
  }
  lc_pouch_state_entry_cleanup(&allocator, &record);
  lc_free_with_allocator(NULL, scratch);
  ps_namespace_read_close(window);
  return LC_OK;
}

static void legacy_history_import(const char *directory) {
  lc_error e;
  lc_error_init(&e);
  for (int codec = 0; codec <= 3; codec += 3) {
    char legacy[1400], *endpoint = NULL;
    const char *endpoints[1];
    lc_pouch_settings settings;
    lc_client_config config;
    ps_pouch_state_options o = options(codec, 0);
    lc_client *client = NULL;
    lc_client_handle *generation;
    lc_pouch *source_pouch, *target = NULL;
    lc_history_consumer *consumer = NULL;
    lc_history_consumer_config history_config;
    lc_history_consumer_position position;
    lc_pouch_state_write_result w = {0};
    lc_pouch_state_write_options meta = {0};
    lc_pouch_maintenance_options maintenance = {0};
    lc_pouch_maintenance_result pass = {0};
    history_observation history = {0};
    input in = source(65569, 1);
    lc_pouch_generation original;
    const char *ns = "history/ns";
    const char *unregistered = "history/unregistered";

    REQUIRE(snprintf(legacy, sizeof(legacy), "%s/legacy-%d", directory, codec) <
            (int)sizeof(legacy));
    ok(lc_pouch_endpoint_build(legacy, NULL, 0, &endpoint, &e), &e);
    endpoints[0] = endpoint;
    lc_client_config_init(&config);
    lc_pouch_settings_init(&settings);
    settings.set_mask = LC_POUCH_SETTING_SEGMENT_TARGET_BYTES |
                        LC_POUCH_SETTING_BACKGROUND_COMPACTION |
                        LC_POUCH_SETTING_QUERY_INDEXING;
    o.logical.segment_target_bytes = settings.segment_target_bytes = 1;
    config.pouch_settings = &settings;
    config.allocator = allocator;
    config.endpoints = endpoints;
    config.endpoint_count = 1;
    config.pouch_compression = o.logical.compression;
    config.pouch_crypto_key = o.logical.crypto_key;
    ok(lc_pouch_legacy_client_open(&config, &client, &e), &e);
    source_pouch = ((lc_client_handle *)client)->pouch;
    ok(put(source_pouch, ns, "versioned", &in, NULL, &w, &e), &e);
    original = w.index_seq;
    lc_pouch_state_write_result_cleanup(&allocator, &w);

    lc_history_consumer_config_init(&history_config);
    history_config.ns = ns;
    history_config.consumer_id = "replica/a";
    history_config.initial_acknowledged_index_seq = original;
    ok(lc_client_new_history_consumer(client, &history_config, &consumer, &e),
       &e);
    lc_history_consumer_close(consumer);
    in = source(31, 2);
    ok(put(source_pouch, ns, "versioned", &in, NULL, &w, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    meta.has_metadata = 1;
    meta.metadata = (const unsigned char *)"tag";
    meta.metadata_length = 3;
    ok(lc_pouch_state_update_metadata(source_pouch, ns, "versioned", &meta, &w,
                                      &e),
       &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    in = source(16, 3);
    ok(put(source_pouch, unregistered, "versioned", &in, NULL, &w, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);
    in = source(8, 4);
    ok(put(source_pouch, unregistered, "versioned", &in, NULL, &w, &e), &e);
    lc_pouch_state_write_result_cleanup(&allocator, &w);

    lc_client_close(client);
    REQUIRE(!live);

    int rc = lc_client_open(&config, &client, &e);
    if (rc != LC_OK && e.detail)
      fprintf(stderr, "%s\n", e.detail);
    ok(rc, &e);
    ok(lc_client_pin_current((lc_client_handle *)client, &generation, &e), &e);
    target = generation->pouch;
    history_config.initial_acknowledged_index_seq = 0;
    ok(lc_client_new_history_consumer(client, &history_config, &consumer, &e),
       &e);
    ok(lc_history_consumer_get_position(consumer, &position, &e), &e);
    REQUIRE(position.acknowledged_index_seq == original &&
            position.current_index_seq > original);
    maintenance.ns = ns;
    maintenance.force = 1;
    ok(lc_pouch_maintenance_run(target, &maintenance, &pass, &e), &e);
    REQUIRE(pass.skipped &&
            !strcmp(pass.diagnostic, "history-consumer-behind"));
    lc_pouch_maintenance_result_cleanup(&allocator, &pass);
    ok(ps_root_namespace_acquire(ps_pouch_state_root(target), ns, 0,
                                 &history.ns, &e),
       &e);
    ok(ps_namespace_sources_visit(history.ns, check_history_source, &history,
                                  &e),
       &e);
    REQUIRE(history.generations == 6 && history.metadata);
    ps_namespace_release(history.ns);
    memset(&history, 0, sizeof(history));
    ok(ps_root_namespace_acquire(ps_pouch_state_root(target), unregistered, 0,
                                 &history.ns, &e),
       &e);
    ok(ps_namespace_sources_visit(history.ns, check_history_source, &history,
                                  &e),
       &e);
    REQUIRE(history.generations == 6);
    ps_namespace_release(history.ns);
    read_value(target, ns, "versioned", 31, 2, 2, &e);

    lc_history_consumer_close(consumer);
    lc_client_handle_release(generation);
    lc_client_close(client);
    client = NULL;
    config.pouch_compression = codec ? "none" : "zlib";
    REQUIRE(lc_client_open(&config, &client, &e) == LC_ERR_PENDING && !client &&
            e.server_code && !strcmp(e.server_code, "pouch_history_pinned"));
    clear(&e);
    config.pouch_compression = o.logical.compression;
    ok(lc_client_open(&config, &client, &e), &e);
    ok(lc_client_pin_current((lc_client_handle *)client, &generation, &e), &e);
    target = generation->pouch;
    ok(lc_client_new_history_consumer(client, &history_config, &consumer, &e),
       &e);
    ok(lc_history_consumer_advance(consumer, position.current_index_seq,
                                   &position, &e),
       &e);
    ok(lc_pouch_maintenance_run(target, &maintenance, &pass, &e), &e);
    REQUIRE(pass.compacted && !pass.skipped);
    lc_pouch_maintenance_result_cleanup(&allocator, &pass);
    ok(lc_history_consumer_unregister(consumer, &e), &e);
    lc_history_consumer_close(consumer);
    lc_client_handle_release(generation);
    lc_client_close(client);
    lc_pouch_endpoint_free(endpoint);
    REQUIRE(!live && unlink(legacy) == 0);
  }
  lc_error_cleanup(&e);
}

static void same_path_migration(const char *path, const char *directory) {
  lc_error e;
  ps_pouch_state_options o = options(3, 0);
  lc_pouch_open_options no_key = o.logical;
  lc_pouch *old = NULL, *opened = NULL;
  lc_pouch_state_write_result w = {0};
  lc_pouch_state_write_options write_options = {0};
  lc_client_config config;
  lc_pouch_settings settings;
  lc_client *client = NULL;
  lc_client_handle *generation;
  const lc_pouch_endpoint_option endpoint_option = {"disable_migration",
                                                    "true"};
  char *endpoint = NULL;
  const char *endpoints[1];
  struct stat info;
  char unknown[1400], fresh[1400];
  input in = source(65569, 9);
  int fd, rc;
  lc_error_init(&e);
  ok(lc_pouch_open(path, &allocator, &o.logical, &old, &e), &e);
  ok(put(old, "default", "value", &in, NULL, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  REQUIRE(ps_pouch_open_managed(path, &allocator, &o.logical, 1, &opened, &e) ==
              LC_ERR_UNSUPPORTED &&
          !opened && !strcmp(e.server_code, "pouch_migration_disabled"));
  clear(&e);
  REQUIRE(ps_pouch_open_managed(path, &allocator, &o.logical, 0, &opened, &e) !=
              LC_OK &&
          !opened);
  clear(&e);
  lc_pouch_close(old);
  old = NULL;
  REQUIRE(stat(path, &info) == 0 && S_ISDIR(info.st_mode));

  REQUIRE(snprintf(unknown, sizeof(unknown), "%s/namespaces/default/notes",
                   path) < (int)sizeof(unknown));
  fd = open(unknown, O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, 0600);
  REQUIRE(fd >= 0 && write(fd, "keep", 4) == 4 && close(fd) == 0);
  REQUIRE(ps_pouch_open_managed(path, &allocator, &o.logical, 0, &opened, &e) ==
              LC_ERR_INVALID &&
          !opened && !strcmp(e.server_code, "pouch_migration_layout"));
  clear(&e);
  REQUIRE(stat(unknown, &info) == 0 && info.st_size == 4);
  REQUIRE(unlink(unknown) == 0);

  no_key.crypto_key = NULL;
  REQUIRE(ps_pouch_open_managed(path, &allocator, &no_key, 0, &opened, &e) !=
              LC_OK &&
          !opened);
  clear(&e);
  REQUIRE(stat(path, &info) == 0 && S_ISDIR(info.st_mode));
  lc_client_config_init(&config);
  lc_pouch_settings_init(&settings);
  ok(lc_pouch_endpoint_build(path, &endpoint_option, 1, &endpoint, &e), &e);
  endpoints[0] = endpoint;
  config.endpoints = endpoints;
  config.endpoint_count = 1;
  config.allocator = allocator;
  config.pouch_crypto_key = o.logical.crypto_key;
  REQUIRE(lc_client_open(&config, &client, &e) == LC_ERR_UNSUPPORTED &&
          !client && !strcmp(e.server_code, "pouch_migration_disabled"));
  clear(&e);
  REQUIRE(stat(path, &info) == 0 && S_ISDIR(info.st_mode));
  settings.set_mask =
      LC_POUCH_SETTING_DISABLE_MIGRATION | LC_POUCH_SETTING_SINGLE_WRITER;
  settings.disable_migration = 0;
  settings.single_writer = 0;
  config.pouch_settings = &settings;
  rc = lc_client_open(&config, &client, &e);
  if (rc != LC_OK && e.detail)
    fprintf(stderr, "%s\n", e.detail);
  ok(rc, &e);
  REQUIRE(stat(path, &info) == 0 && S_ISREG(info.st_mode));
  ok(lc_client_pin_current((lc_client_handle *)client, &generation, &e), &e);
  REQUIRE(!lc_pouch_single_writer_enabled(generation->pouch));
  read_value(generation->pouch, "default", "value", 65569, 9, 1, &e);
  lc_client_handle_release(generation);
  lc_client *peer = NULL;
  ok(lc_client_open(&config, &peer, &e), &e);
  ok(lc_client_pin_current((lc_client_handle *)peer, &generation, &e), &e);
  read_value(generation->pouch, "default", "value", 65569, 9, 1, &e);
  lc_client_handle_release(generation);
  lc_client_close(peer);
  lc_client_close(client);
  lc_pouch_endpoint_free(endpoint);
  REQUIRE(lc_test_pouch_inventory(directory, 0));

  ok(ps_pouch_open_managed(path, &allocator, &o.logical, 1, &opened, &e), &e);
  read_value(opened, "default", "value", 65569, 9, 1, &e);
  lc_pouch_close(opened);
  REQUIRE(snprintf(fresh, sizeof(fresh), "%s/fresh", directory) <
          (int)sizeof(fresh));
  REQUIRE(mkdir(fresh, 0700) == 0);
  ok(ps_pouch_open_managed(fresh, &allocator, &o.logical, 1, &opened, &e), &e);
  REQUIRE(stat(fresh, &info) == 0 && S_ISREG(info.st_mode) &&
          info.st_size == PS_DEFAULT_CAPACITY);
  write_options.disable_compression = 1;
  in = source(12 * PS_MIB, 37);
  ok(put(opened, "default", "large", &in, &write_options, &w, &e), &e);
  lc_pouch_state_write_result_cleanup(&allocator, &w);
  REQUIRE(stat(fresh, &info) == 0 && (uint64_t)info.st_size > 12 * PS_MIB &&
          (uint64_t)info.st_size % PS_MIB == 0);
  ok(opened->storage.ops->flush(opened->storage.context, &e), &e);
  lc_pouch_close(opened);
  ok(ps_pouch_open_managed(fresh, &allocator, &o.logical, 0, &opened, &e), &e);
  read_value(opened, "default", "large", 12 * PS_MIB, 37, 1, &e);
  lc_pouch_close(opened);
  REQUIRE(!live && unlink(fresh) == 0);
  lc_error_cleanup(&e);
}

typedef struct run {
  const char *path, *directory, *mode;
  int codec, profile, durable;
} run;
static void *worker(void *context) {
  run *r = context;
  if (!strcmp(r->mode, "lifecycle"))
    lifecycle(r->path, r->directory);
  else if (!strcmp(r->mode, "legacy-state-import"))
    legacy_state_import(r->path, r->directory);
  else if (!strcmp(r->mode, "legacy-collection-import"))
    legacy_collection_import(r->directory);
  else if (!strcmp(r->mode, "legacy-history-import"))
    legacy_history_import(r->directory);
  else if (!strcmp(r->mode, "same-path-migration"))
    same_path_migration(r->path, r->directory);
  else if (!strcmp(r->mode, "shared-admission"))
    shared_admission(r->path);
  else if (!strcmp(r->mode, "shared-state"))
    shared_state(r->path, r->directory);
  else if (!strcmp(r->mode, "shared-state-delta")) {
    shared_state_delta(r->path);
    shared_state_checkpoint_refresh(r->path);
    shared_state_committed_index_failure(r->path);
  } else if (!strcmp(r->mode, "shared-state-crash"))
    shared_state_crash(r->path);
  else if (!strcmp(r->mode, "body-select"))
    body_select_client(r->path, r->directory);
  else if (!strcmp(r->mode, "faults"))
    faults(r->path);
  else if (!strcmp(r->mode, "concurrency"))
    concurrency(r->path, r->directory, 0);
  else if (!strcmp(r->mode, "staging-concurrency"))
    concurrency(r->path, r->directory, 1);
  else if (!strcmp(r->mode, "io-faults"))
    io_faults(r->path);
  else if (!strcmp(r->mode, "append-hint"))
    append_hint(r->path);
  else if (!strcmp(r->mode, "metadata-hint"))
    metadata_hint(r->path);
  else if (!strcmp(r->mode, "crypto-init"))
    crypto_initialization(r->path);
  else if (!strcmp(r->mode, "durable-scope"))
    durable_scope(r->path, r->directory);
  else if (!strcmp(r->mode, "durable-scope-faults"))
    durable_scope_faults(r->path);
  else if (!strcmp(r->mode, "validation"))
    validation(r->path);
  else if (!strcmp(r->mode, "mutations"))
    mutations(r->path, r->directory);
  else if (!strcmp(r->mode, "mutation-faults"))
    mutation_faults(r->path, 0);
  else if (!strcmp(r->mode, "mutation-io-faults"))
    mutation_faults(r->path, 1);
  else if (!strcmp(r->mode, "mutation-stream-faults"))
    mutation_stream_faults(r->path);
  else if (!strcmp(r->mode, "retention-hint"))
    retention_hint(r->path, r->directory);
  else if (!strcmp(r->mode, "mutation-concurrency"))
    mutation_concurrency(r->path, r->directory);
  else if (!strcmp(r->mode, "mutation-capacity"))
    mutation_capacity(r->path, r->directory);
  else if (!strcmp(r->mode, "key-bounds"))
    key_bounds(r->directory);
  else if (!strcmp(r->mode, "reads"))
    reads(r->path, r->directory);
  else if (!strcmp(r->mode, "ordered-reads") ||
           !strcmp(r->mode, "ordered-compare"))
    ordered_reads(r->path, r->directory, !strcmp(r->mode, "ordered-compare"));
  else if (!strcmp(r->mode, "read-faults"))
    read_faults(r->path, 0);
  else if (!strcmp(r->mode, "read-io-faults"))
    read_faults(r->path, 1);
  else if (!strcmp(r->mode, "read-concurrency"))
    read_concurrency(r->path, r->directory);
  else if (!strcmp(r->mode, "snapshots"))
    snapshots(r->path, r->directory);
  else if (!strcmp(r->mode, "projection"))
    projection(r->path, r->directory);
  else if (!strcmp(r->mode, "projection-faults"))
    projection_faults(r->path);
  else if (!strcmp(r->mode, "projection-concurrency"))
    projection_concurrency(r->path, r->directory);
  else if (!strcmp(r->mode, "sequence-recovery"))
    sequence_recovery(r->path, r->directory, r->profile, r->codec, r->durable);
  else if (!strcmp(r->mode, "lifetimes"))
    lifetimes(r->path, r->directory, r->profile, r->codec);
  else if (!strcmp(r->mode, "lifetime-faults"))
    lifetime_faults(r->path);
  else if (!strcmp(r->mode, "staging")) {
    staging(r->path, r->directory);
    staging_order_retirement(r->path);
  } else if (!strcmp(r->mode, "staging-faults"))
    staging_faults(r->path, 0, 1);
  else if (!strcmp(r->mode, "staging-active-faults"))
    staging_faults(r->path, 0, 0);
  else if (!strcmp(r->mode, "staging-recovery-faults"))
    staging_faults(r->path, 1, 1);
  else if (!strcmp(r->mode, "staging-active-recovery-faults"))
    staging_faults(r->path, 1, 0);
  else if (!strcmp(r->mode, "staging-recovery")) {
    checkpoint_decision_projection(r->path);
    staging_recovery(r->path, r->directory);
  } else if (!strcmp(r->mode, "maintenance"))
    maintenance(r->path, r->directory);
  else if (!strcmp(r->mode, "maintenance-append-pressure")) {
    maintenance_append_pressure(r->path, 0);
    maintenance_append_pressure(r->path, 1);
    maintenance_pressure_rotation(r->path, 0);
    maintenance_pressure_rotation(r->path, 1);
  } else if (!strcmp(r->mode, "maintenance-capacity-schedule"))
    maintenance_capacity_schedule();
  else if (!strcmp(r->mode, "maintenance-checkpoint-batch")) {
    maintenance_checkpoint_batch(r->path, 0);
    maintenance_checkpoint_batch(r->path, 1);
  } else if (!strcmp(r->mode, "maintenance-tail"))
    maintenance_partial_tail(r->path, r->directory, r->codec, r->profile);
  else if (!strcmp(r->mode, "maintenance-abandoned"))
    maintenance_abandoned(r->path, r->directory);
  else if (!strcmp(r->mode, "maintenance-faults"))
    maintenance_faults(r->path, 0);
  else if (!strcmp(r->mode, "maintenance-io-faults"))
    maintenance_faults(r->path, 1);
  else if (!strcmp(r->mode, "maintenance-concurrency"))
    maintenance_concurrency(r->path, r->directory);
  else if (!strcmp(r->mode, "maintenance-piece-concurrency"))
    maintenance_piece_concurrency(r->path, r->directory);
  else if (!strcmp(r->mode, "maintenance-close")) {
    for (int abrupt = 0; abrupt <= 1; ++abrupt)
      for (int durable = 0; durable <= 1; ++durable)
        for (int hold_sync = 0; hold_sync <= 1; ++hold_sync)
          maintenance_close(r->path, durable, hold_sync, abrupt);
  } else if (!strcmp(r->mode, "maintenance-checksums"))
    maintenance_checksums(r->path);
  else
    REQUIRE(0);
  return NULL;
}
int main(int argc, char **argv) {
  char directory[1200], template_path[1200], path[1300], prefix[1100];
  pthread_t thread;
  lc_error e;
  run r = {0};
  if (argc == 4 && !strcmp(argv[1], "--shared-state-child"))
    shared_state_child(argv[2], atoi(argv[3]));
  REQUIRE(argc == 3 || argc == 5 || argc == 6);
  executable_path = argv[0];
  REQUIRE(snprintf(prefix, sizeof(prefix), "%s/pouch-runtime-", argv[1]) <
          (int)sizeof(prefix));
  REQUIRE(snprintf(template_path, sizeof(template_path), "%sXXXXXX", prefix) <
          (int)sizeof(template_path));
  REQUIRE(
      lc_test_tmp_mkdtemp(template_path, directory, sizeof(directory), prefix));
  REQUIRE(!strncmp(directory, prefix, strlen(prefix)));
  REQUIRE(snprintf(path, sizeof(path), "%s/store", directory) <
          (int)sizeof(path));
  r.path = path;
  r.directory = directory;
  r.mode = argv[2];
  if (!strcmp(r.mode, "sequence-recovery") && argc == 3)
    r.codec = r.profile = r.durable = -1;
  else if (!strcmp(r.mode, "lifetimes") ||
           !strcmp(r.mode, "maintenance-tail") ||
           !strcmp(r.mode, "sequence-recovery")) {
    int sequence = !strcmp(r.mode, "sequence-recovery");
    REQUIRE(argc == (sequence ? 6 : 5) && strlen(argv[3]) == 1 &&
            argv[3][0] >= '0' && argv[3][0] <= '3' && strlen(argv[4]) == 1 &&
            argv[4][0] >= '0' && argv[4][0] <= '1');
    r.codec = argv[3][0] - '0';
    r.profile = argv[4][0] - '0';
    if (sequence) {
      REQUIRE(strlen(argv[5]) == 1 && argv[5][0] >= '0' && argv[5][0] <= '1');
      r.durable = argv[5][0] - '0';
    }
    if (!strcmp(r.mode, "maintenance-tail"))
      REQUIRE(r.codec == 0 || r.codec == 3);
  } else if (strcmp(r.mode, "staging-crash-matrix"))
    REQUIRE(argc == 3);
  for (size_t i = 0; i < sizeof(mutation_metadata); ++i)
    mutation_metadata[i] = byte_at(i, 37);
  lc_error_init(&e);
  ok(lc_pouch_crypto_generate_key_string(&crypto_key, &e), &e);
  /* These cases recover a separate image captured at successful barriers. */
  fixture_barriers_model(!strcmp(r.mode, "queue-enqueue-crash") ||
                         !strcmp(r.mode, "durable-scope-crash") ||
                         !strcmp(r.mode, "cold-append-crash") ||
                         !strcmp(r.mode, "nosync-mutation-checkpoint"));
  if (!strcmp(r.mode, "queue-enqueue-crash"))
    queue_enqueue_crash(r.path);
  else if (!strcmp(r.mode, "durable-scope-crash"))
    durable_scope_crash(r.path);
  else if (!strcmp(r.mode, "cold-append-crash")) {
    cold_append_crash(r.path);
    cold_append_crc_mismatch(r.path);
  } else if (!strcmp(r.mode, "nosync-mutation-checkpoint"))
    nosync_mutation_checkpoint(r.path);
  else if (!strcmp(r.mode, "staging-crash")) {
    staging_crash(r.path);
    staging_pending_reserve(r.path);
  } else if (!strcmp(r.mode, "staging-crash-matrix")) {
    REQUIRE(argc == 6 && strlen(argv[3]) == 1 && argv[3][0] >= '0' &&
            argv[3][0] <= '3' && strlen(argv[4]) == 1 && argv[4][0] >= '0' &&
            argv[4][0] <= '1' && strlen(argv[5]) == 1 && argv[5][0] >= '0' &&
            argv[5][0] <= '1');
    staging_crash_matrix(r.path, argv[3][0] - '0', argv[4][0] - '0',
                         argv[5][0] - '0');
  } else {
    REQUIRE(pthread_create(&thread, NULL, worker, &r) == 0);
    REQUIRE(pthread_join(thread, NULL) == 0);
  }
  lc_pouch_crypto_key_string_free(crypto_key);
  fixture_barriers_model(0);
  lc_error_cleanup(&e);
  lc_test_tmp_cleanup_path(directory, prefix);
  REQUIRE(access(directory, F_OK) != 0);
  REQUIRE(!bounds_failed);
  printf("container production state: %lu checks\n", (unsigned long)checks);
  return 0;
}
