#include "backup_collection.h"
#include "collection_reclaim.h"
#include "collection_transform.h"
#include "control.h"
#include "lc_api_internal.h"
#include "lc_collection_catalog_record.h"
#include "lc_collection_internal.h"
#include "lc_collection_storage.h"
#include "pouch_internal.h"
#include "root_internal.h"
#include "workspace_io.h"
#include <errno.h>
#include <string.h>
#include <unistd.h>

static int failure(lc_error *e, int code, const char *text) {
  return lc_error_set(e, code, 0, text, NULL,
                      code == LC_ERR_PROTOCOL ? "collection_corrupt" : NULL,
                      "pouch");
}

void ps_backup_collections_close(ps_backup_collection *list) {
  ps_backup_collection *collection;
  size_t i;
  while (list) {
    collection = list;
    list = collection->next;
    for (i = 0; i < collection->count; ++i)
      ps_collection_segment_close(collection->parts[i].view);
    lc_free_with_allocator(NULL, collection->parts);
    lc_free_with_allocator(NULL, collection);
  }
}

static int capture_parts(ps_space *space, ps_backup_collection *collection,
                         int recover, lc_error *e) {
  ps_collection_resources resources = {0};
  ps_backup_collection_part *part;
  const ps_collection_resource *resource;
  uint64_t expected;
  char leaf[64];
  size_t i;
  int rc =
      ps_collection_resources_capture(space, collection->owner, &resources, e);
  if (rc == LC_OK && resources.count) {
    collection->parts = lc_calloc_with_allocator(NULL, resources.count,
                                                 sizeof(*collection->parts));
    if (!collection->parts)
      rc = failure(e, LC_ERR_NOMEM, "cannot pin backup collection parts");
  }
  for (i = 0; rc == LC_OK && i < resources.count; ++i) {
    resource = &resources.items[i];
    if (resource->kind == PS_CATALOG_CONTROL ||
        !lc_collection_segment_selected(&collection->head, resource->id))
      continue;
    part = &collection->parts[collection->count++];
    part->id = resource->id;
    if (recover && resource->id == collection->head.active) {
      rc = lc_collection_record_leaf(resource->id, leaf, e);
      if (rc == LC_OK)
        rc = ps_collection_segment_open(
            space, resource->binding.stream, 0, &resource->binding.target,
            ps_collection_canonical_recover, leaf, &part->view, e);
    } else
      rc =
          ps_collection_segment_view(space, resource->binding.stream,
                                     &resource->binding.target, &part->view, e);
    if (rc == LC_OK)
      rc = lc_pouch_record_io_tail(ps_collection_segment_io(part->view),
                                   &part->bytes, e);
    if (rc == LC_OK) {
      if (part->bytes > LC_U64_MAX - collection->bytes)
        rc = failure(e, LC_ERR_INVALID, "backup collection exceeds bounds");
      else
        collection->bytes += part->bytes;
    }
  }
  expected = collection->head.active - collection->head.tail_segment + 1;
  if (collection->head.snapshot)
    expected += collection->head.snapshot_extra_parts + 1;
  if (rc == LC_OK && expected != collection->count)
    rc = failure(e, LC_ERR_PROTOCOL, "backup collection is missing parts");
  ps_collection_resources_clear(&resources);
  return rc;
}

static int capture_collection(ps_space *space, const void *name, size_t length,
                              const ps_catalog_info *info, int recover,
                              ps_backup_collection **out, lc_error *e) {
  ps_collection_segment *identity = NULL;
  ps_backup_collection *collection;
  int rc;
  *out = NULL;
  if (!length || length >= LC_COLLECTION_NAME_BYTES || memchr(name, 0, length))
    return failure(e, LC_ERR_PROTOCOL, "invalid backup collection name");
  collection = lc_calloc_with_allocator(NULL, 1, sizeof(*collection));
  if (!collection)
    return failure(e, LC_ERR_NOMEM, "cannot allocate backup collection");
  collection->owner = info->stream.owner;
  rc = ps_collection_head_load(space, collection->owner, NULL,
                               &collection->head, e);
  if (rc == LC_OK && !collection->head.dropped)
    rc = ps_collection_segment_view(space, info->stream, &info->target,
                                    &identity, e);
  if (rc == LC_OK && identity)
    rc = ps_collection_identity_read(identity, collection->owner,
                                     collection->id, collection->name, e);
  if (rc == LC_OK && identity &&
      (strlen(collection->name) != length ||
       memcmp(collection->name, name, length)))
    rc = failure(e, LC_ERR_PROTOCOL, "Pouch backup collection name differs");
  if (rc == LC_OK && identity)
    rc = capture_parts(space, collection, recover, e);
  if (rc == LC_OK && identity)
    *out = collection;
  else
    ps_backup_collections_close(collection);
  ps_collection_segment_close(identity);
  return rc;
}

typedef struct capture_context {
  ps_space *space;
  ps_backup_collection *head;
  int recover;
} capture_context;

static int capture(void *arg, const void *name, size_t length,
                   const ps_catalog_info *info, lc_error *e) {
  capture_context *context = arg;
  ps_backup_collection *collection = NULL;
  int rc = capture_collection(context->space, name, length, info,
                              context->recover, &collection, e);
  if (rc == LC_OK && collection) {
    collection->next = context->head;
    context->head = collection;
  }
  return rc;
}

int ps_backup_collections_capture(ps_namespace *ns, int recover,
                                  ps_backup_collection **out, lc_error *e) {
  capture_context context = {0};
  int rc;
  *out = NULL;
  context.space = ns->root->space;
  context.recover = recover;
  rc = ps_catalog_visit(context.space, ns->identity.owner,
                        PS_CATALOG_COLLECTION, capture, &context, e);
  if (rc == LC_OK)
    *out = context.head;
  else
    ps_backup_collections_close(context.head);
  return rc;
}

int ps_backup_collection_parts(void *arg, ps_collection_import_part_fn fn,
                               void *output, lc_error *e) {
  const ps_backup_collection *collection = arg;
  const ps_backup_collection_part *part;
  size_t i;
  int rc = LC_OK;
  for (i = 0; rc == LC_OK && i < collection->count; ++i) {
    part = &collection->parts[i];
    rc = fn(output, part->id, ps_collection_segment_io(part->view), part->bytes,
            e);
  }
  return rc;
}

int ps_backup_collection_workspace(const char *path, const lc_allocator *a,
                                   lc_pouch_crypto *crypto,
                                   const lc_pouch_crypto *target, ps_io *io,
                                   lc_pouch **pouch, ps_namespace **ns,
                                   lc_error *e) {
  ps_pouch_state_options options = {0};
  const lc_pouch_crypto *protect =
      lc_pouch_crypto_enabled(crypto) ? crypto : target;
  int rc = LC_OK;
  options.logical.single_writer_set = options.logical.single_writer = 1;
  options.logical.background_compaction_enabled_set = 1;
  options.logical.query_indexing_enabled_set = 1;
  options.logical.compression =
      lc_pouch_crypto_compression_enabled(crypto) ? "zlib" : "none";
  options.crypto_source = crypto;
  options.grow_on_write = 1;
  options.defer_workers = 1;
  if (lc_pouch_crypto_enabled(protect)) {
    rc = ps_workspace_io_open(protect, io, e);
    if (rc == LC_OK)
      options.io = io;
  }
  if (rc == LC_OK)
    rc = ps_pouch_state_open(path, 1, a, &options, pouch, e);
  if (rc == LC_OK)
    rc = ps_root_namespace_acquire(ps_pouch_state_root(*pouch), "collections",
                                   1, ns, e);
  return rc;
}

int ps_backup_collection_workspace_close(const char *path, lc_pouch *pouch,
                                         ps_namespace *ns, ps_io *io, int rc,
                                         lc_error *e) {
  ps_namespace_release(ns);
  lc_pouch_close(pouch);
  ps_workspace_io_close(io);
  if (path && unlink(path) != 0 && errno != ENOENT && rc == LC_OK)
    rc = failure(e, LC_ERR_TRANSPORT,
                 "cannot remove private Pouch collection workspace");
  return rc;
}

static int source_part(const void *arg, lc_u64 id, lc_pouch_record_io *out,
                       lc_u64 *tail, lc_error *e) {
  const ps_backup_collection *source = arg;
  size_t i;
  for (i = 0; i < source->count; ++i)
    if (source->parts[i].id == id) {
      *out = ps_collection_segment_io(source->parts[i].view);
      *tail = source->parts[i].bytes;
      return LC_OK;
    }
  return failure(e, LC_ERR_PROTOCOL,
                 "backup source collection part is missing");
}

int ps_backup_collection_rebuild(lc_pouch *pouch, ps_namespace *ns,
                                 const char *name, lc_pouch_crypto *target,
                                 const ps_backup_collection *sealed_source,
                                 ps_space *target_metadata,
                                 ps_backup_collection **out, lc_error *e) {
  ps_collection_conversion *work = NULL;
  ps_collection_transform *transform = NULL;
  ps_collection_transform_result result;
  ps_catalog_view *binding = NULL;
  ps_catalog_info info;
  ps_backup_collection *original = NULL;
  const ps_backup_collection *input;
  char id[LC_XID_STRING_SIZE];
  ps_space *space = ns->root->space;
  size_t length = strlen(name), i;
  int done = 0;
  int rc = ps_catalog_get(space, ns->identity.owner, PS_CATALOG_COLLECTION,
                          name, length, &binding, e);
  *out = NULL;
  if (rc == LC_OK && !binding)
    rc = failure(e, LC_ERR_PROTOCOL, "backup workspace collection is missing");
  if (rc == LC_OK)
    rc = ps_catalog_view_info(binding, &info, e);
  if (rc == LC_OK && !sealed_source)
    rc = capture_collection(space, name, length, &info, 0, &original, e);
  input = sealed_source ? sealed_source : original;
  if (rc == LC_OK && !input)
    rc = failure(e, LC_ERR_PROTOCOL, "backup workspace collection was dropped");
  if (rc == LC_OK)
    rc = ps_migration_fund(space, input->bytes, e);
  if (rc == LC_OK)
    memcpy(id, input->id, sizeof(id));
  ps_backup_collections_close(original);
  if (rc == LC_OK)
    rc = ps_collection_conversion_open(space, info.stream.owner, target, 1,
                                       &work, e);
  if (rc == LC_OK)
    rc = ps_collection_transform_rekey(ns->root, pouch, target, work, id, 65536,
                                       sealed_source ? source_part : NULL,
                                       sealed_source, target_metadata,
                                       &transform, e);
  while (rc == LC_OK && !done)
    rc = ps_collection_transform_step(transform, 256, &done, &result, e);
  ps_collection_transform_close(transform);
  ps_collection_conversion_close(work);
  if (rc == LC_OK)
    rc = capture_collection(space, name, length, &info, 0, out, e);
  if (rc == LC_OK && *out)
    for (i = 0; i < (*out)->count; ++i)
      ps_collection_segment_metadata_scope((*out)->parts[i].view,
                                           target_metadata);
  ps_catalog_view_close(binding);
  return rc;
}
