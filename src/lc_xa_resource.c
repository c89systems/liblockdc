#include "lc_api_internal.h"

#include <unistd.h>

struct lc_xa_resource_impl {
  lc_xa_resource pub;
  lc_xa_driver driver;
  lc_xa_store *store;
  void *native;
  pthread_t thread;
  pid_t process;
  unsigned long references;
  int closed;
};
struct lc_xa_branch_impl {
  lc_xa_branch pub;
  lc_xa_resource *resource;
  void *native;
  unsigned long references;
  int closed;
};
struct lc_xa_operation_impl {
  lc_xa_operation pub;
  lc_xa_resource *resource;
  lc_xa_branch *branch;
  void *native;
  int creates_branch;
  int terminal;
  int terminal_rc;
  lc_xa_result result;
};

static int invalid(lc_error *error, const char *message) {
  return lc_error_set(error, LC_ERR_INVALID, 0L, message, NULL, NULL, "xa");
}
static int owner(lc_xa_resource *resource, lc_error *error) {
  if (resource == NULL || resource->impl->process != getpid() ||
      !pthread_equal(resource->impl->thread, pthread_self()))
    return invalid(error, "XA handle belongs to another process/thread");
  return LC_OK;
}
static void resource_release(lc_xa_resource *resource) {
  if (--resource->impl->references != 0UL)
    return;
  resource->impl->driver.close_blocking(resource->impl->native);
  lc_xa_store_close(resource->impl->store);
  lc_free_with_allocator(NULL, resource);
}
static void branch_release(lc_xa_branch *branch) {
  lc_xa_resource *resource;
  if (--branch->impl->references != 0UL)
    return;
  resource = branch->impl->resource;
  if (branch->impl->native != NULL)
    resource->impl->driver.branch_close(branch->impl->native);
  lc_free_with_allocator(NULL, branch);
  resource_release(resource);
}
static int valid_driver(const lc_xa_driver *driver) {
  return driver != NULL && driver->size >= sizeof(*driver) &&
         driver->abi_version == LC_XA_DRIVER_ABI && driver->resource_kind > 0 &&
         driver->open != NULL && driver->close_blocking != NULL &&
         driver->identity != NULL && driver->register_start != NULL &&
         driver->branch_start != NULL && driver->prepare_start != NULL &&
         driver->resolve_start != NULL && driver->recover_start != NULL &&
         driver->status_start != NULL && driver->inventory_start != NULL &&
         driver->advance != NULL && driver->wait != NULL &&
         driver->result != NULL && driver->cancel != NULL &&
         driver->operation_close_blocking != NULL && driver->borrow != NULL &&
         driver->branch_record != NULL && driver->branch_close != NULL;
}
int lc_xa_resource_open(lc_xa_store *store, const lc_xa_driver *driver,
                        const void *configuration, lc_xa_resource **out,
                        lc_error *error) {
  lc_xa_resource *resource;
  int rc;
  if (out != NULL)
    *out = NULL;
  if (out == NULL || !valid_driver(driver))
    return invalid(error, "XA resource requires a complete supported driver");
  resource = (lc_xa_resource *)lc_calloc_with_allocator(
      NULL, 1U, sizeof(struct lc_xa_resource_impl));
  if (resource == NULL)
    return lc_error_set(error, LC_ERR_NOMEM, 0L, "cannot allocate XA resource",
                        NULL, NULL, NULL);
  resource->impl = (struct lc_xa_resource_impl *)resource;
  resource->identity = lc_xa_resource_identity;
  resource->register_start = lc_xa_resource_register_start;
  resource->branch_start = lc_xa_resource_branch_start;
  resource->recover_start = lc_xa_resource_recover_start;
  resource->status_start = lc_xa_resource_status_start;
  resource->inventory_start = lc_xa_resource_inventory_start;
  resource->close_blocking = lc_xa_resource_close_blocking;
  rc = lc_xa_store_retain(store, error);
  if (rc != LC_OK) {
    lc_free_with_allocator(NULL, resource);
    return rc;
  }
  resource->impl->driver = *driver;
  resource->impl->store = store;
  resource->impl->thread = pthread_self();
  resource->impl->process = getpid();
  resource->impl->references = 1UL;
  rc = driver->open(store, configuration, &resource->impl->native, error);
  if (rc != LC_OK) {
    lc_xa_store_close(store);
    lc_free_with_allocator(NULL, resource);
    return rc;
  }
  *out = resource;
  return LC_OK;
}
const lc_xa_branch_record *lc_xa_resource_identity(lc_xa_resource *resource) {
  return owner(resource, NULL) == LC_OK && !resource->impl->closed
             ? resource->impl->driver.identity(resource->impl->native)
             : NULL;
}

/* Allocate every public shell before native work begins. Taking a successfully
 * created branch never allocates after PREPARE or an irreversible decision. */
static int operation_open(lc_xa_resource *resource, lc_xa_branch *branch,
                          int creates_branch, lc_xa_operation **out,
                          lc_error *error) {
  lc_xa_operation *op;
  if (out != NULL)
    *out = NULL;
  if (owner(resource, error) != LC_OK)
    return LC_ERR_INVALID;
  if (out == NULL || resource->impl->closed ||
      (branch != NULL && branch->impl->closed))
    return invalid(error,
                   "XA receiver is closed or operation output is missing");
  op = (lc_xa_operation *)lc_calloc_with_allocator(
      NULL, 1U, sizeof(struct lc_xa_operation_impl));
  if (op == NULL)
    return lc_error_set(error, LC_ERR_NOMEM, 0L, "cannot allocate XA operation",
                        NULL, NULL, NULL);
  op->impl = (struct lc_xa_operation_impl *)op;
  op->advance = lc_xa_operation_advance;
  op->wait = lc_xa_operation_wait;
  op->result = lc_xa_operation_result;
  op->take_branch = lc_xa_operation_take_branch;
  op->cancel = lc_xa_operation_cancel;
  op->close_blocking = lc_xa_operation_close_blocking;
  op->impl->resource = resource;
  op->impl->creates_branch = creates_branch;
  if (creates_branch) {
    branch = (lc_xa_branch *)lc_calloc_with_allocator(
        NULL, 1U, sizeof(struct lc_xa_branch_impl));
    if (branch == NULL) {
      lc_free_with_allocator(NULL, op);
      return lc_error_set(error, LC_ERR_NOMEM, 0L, "cannot allocate XA branch",
                          NULL, NULL, NULL);
    }
    branch->impl = (struct lc_xa_branch_impl *)branch;
    branch->prepare_start = lc_xa_branch_prepare_start;
    branch->resolve_start = lc_xa_branch_resolve_start;
    branch->borrow = lc_xa_branch_borrow;
    branch->record = lc_xa_branch_record_get;
    branch->close = lc_xa_branch_close;
    branch->impl->resource = resource;
    branch->impl->references = 1UL;
    ++resource->impl->references;
  } else if (branch != NULL)
    ++branch->impl->references;
  op->impl->branch = branch;
  ++resource->impl->references;
  *out = op;
  return LC_OK;
}
static int started(lc_xa_operation *op, int rc, lc_xa_operation **out) {
  if (rc == LC_OK)
    return rc;
  if (op->impl->branch != NULL)
    branch_release(op->impl->branch);
  resource_release(op->impl->resource);
  lc_free_with_allocator(NULL, op);
  *out = NULL;
  return rc;
}

int lc_xa_resource_register_start(lc_xa_resource *resource, int64_t deadline,
                                  lc_xa_operation **out, lc_error *error) {
  int rc = operation_open(resource, NULL, 0, out, error);
  if (rc != LC_OK)
    return rc;
  return started(
      *out,
      resource->impl->driver.register_start(resource->impl->native, deadline,
                                            &(*out)->impl->native, error),
      out);
}
int lc_xa_resource_branch_start(lc_xa_resource *resource, const char *txn_id,
                                int64_t deadline, lc_xa_operation **out,
                                lc_error *error) {
  int rc = operation_open(resource, NULL, 1, out, error);
  if (rc != LC_OK)
    return rc;
  return started(*out,
                 resource->impl->driver.branch_start(
                     resource->impl->native, txn_id, deadline,
                     &(*out)->impl->native, error),
                 out);
}
int lc_xa_resource_recover_start(lc_xa_resource *resource, const char *txn_id,
                                 const char *branch_id, int commit,
                                 int64_t deadline, lc_xa_operation **out,
                                 lc_error *error) {
  int rc = operation_open(resource, NULL, 1, out, error);
  if (rc != LC_OK)
    return rc;
  return started(*out,
                 resource->impl->driver.recover_start(
                     resource->impl->native, txn_id, branch_id, commit,
                     deadline, &(*out)->impl->native, error),
                 out);
}
int lc_xa_resource_status_start(lc_xa_resource *resource, const char *txn_id,
                                const char *branch_id, int64_t deadline,
                                lc_xa_operation **out, lc_error *error) {
  int rc = operation_open(resource, NULL, 0, out, error);
  if (rc != LC_OK)
    return rc;
  return started(*out,
                 resource->impl->driver.status_start(
                     resource->impl->native, txn_id, branch_id, deadline,
                     &(*out)->impl->native, error),
                 out);
}
int lc_xa_resource_inventory_start(lc_xa_resource *resource,
                                   const char *after_gid, size_t limit,
                                   int64_t deadline, lc_xa_operation **out,
                                   lc_error *error) {
  int rc = operation_open(resource, NULL, 0, out, error);
  if (rc != LC_OK)
    return rc;
  return started(*out,
                 resource->impl->driver.inventory_start(
                     resource->impl->native, after_gid, limit, deadline,
                     &(*out)->impl->native, error),
                 out);
}
int lc_xa_branch_prepare_start(lc_xa_branch *branch, int64_t deadline,
                               lc_xa_operation **out, lc_error *error) {
  lc_xa_resource *resource = branch != NULL ? branch->impl->resource : NULL;
  int rc = operation_open(resource, branch, 0, out, error);
  if (rc != LC_OK)
    return rc;
  return started(
      *out,
      resource->impl->driver.prepare_start(branch->impl->native, deadline,
                                           &(*out)->impl->native, error),
      out);
}
int lc_xa_branch_resolve_start(lc_xa_branch *branch, int commit,
                               int64_t deadline, lc_xa_operation **out,
                               lc_error *error) {
  lc_xa_resource *resource = branch != NULL ? branch->impl->resource : NULL;
  int rc = operation_open(resource, branch, 0, out, error);
  if (rc != LC_OK)
    return rc;
  return started(
      *out,
      resource->impl->driver.resolve_start(
          branch->impl->native, commit, deadline, &(*out)->impl->native, error),
      out);
}
int lc_xa_branch_borrow(lc_xa_branch *branch, lc_xa_borrow **out,
                        lc_error *error) {
  if (out != NULL)
    *out = NULL;
  if (branch == NULL || owner(branch->impl->resource, error) != LC_OK)
    return invalid(error, "XA branch belongs to another process/thread");
  if (branch->impl->closed || branch->impl->resource->impl->closed ||
      out == NULL)
    return invalid(error, "XA branch is closed or borrow output is missing");
  return branch->impl->resource->impl->driver.borrow(branch->impl->native, out,
                                                     error);
}
const lc_xa_branch_record *lc_xa_branch_record_get(lc_xa_branch *branch) {
  return branch != NULL && owner(branch->impl->resource, NULL) == LC_OK &&
                 !branch->impl->closed
             ? branch->impl->resource->impl->driver.branch_record(
                   branch->impl->native)
             : NULL;
}
int lc_xa_branch_close(lc_xa_branch *branch, lc_error *error) {
  if (branch == NULL)
    return LC_OK;
  if (owner(branch->impl->resource, error) != LC_OK)
    return LC_ERR_INVALID;
  if (branch->impl->closed)
    return invalid(error, "XA branch is already closed");
  branch->impl->closed = 1;
  branch_release(branch);
  return LC_OK;
}
int lc_xa_resource_close_blocking(lc_xa_resource *resource, lc_error *error) {
  if (resource == NULL)
    return LC_OK;
  if (owner(resource, error) != LC_OK)
    return LC_ERR_INVALID;
  if (resource->impl->closed)
    return invalid(error, "XA resource is already closed");
  resource->impl->closed = 1;
  resource_release(resource);
  return LC_OK;
}

static void snapshot(lc_xa_operation *op) {
  void *branch = NULL;
  if (op->impl->resource->impl->driver.result(op->impl->native,
                                              &op->impl->result, &branch)) {
    op->impl->terminal = 1;
    if (op->impl->creates_branch && op->impl->branch != NULL && branch != NULL)
      op->impl->branch->impl->native = branch;
  }
}
int lc_xa_operation_advance(lc_xa_operation *op, lc_error *error) {
  int rc;
  if (op == NULL || owner(op->impl->resource, error) != LC_OK)
    return invalid(error, "XA operation belongs to another process/thread");
  rc = op->impl->resource->impl->driver.advance(op->impl->native, error);
  snapshot(op);
  if (op->impl->terminal)
    op->impl->terminal_rc = rc;
  return rc;
}
int lc_xa_operation_wait(lc_xa_operation *op, lc_xa_wait *out,
                         lc_error *error) {
  if (op == NULL || owner(op->impl->resource, error) != LC_OK || out == NULL)
    return invalid(error, "XA operation wait requires its owner and output");
  return op->impl->resource->impl->driver.wait(op->impl->native, out, error);
}
const lc_xa_result *lc_xa_operation_result(lc_xa_operation *op) {
  return op != NULL && owner(op->impl->resource, NULL) == LC_OK &&
                 op->impl->terminal
             ? &op->impl->result
             : NULL;
}
int lc_xa_operation_take_branch(lc_xa_operation *op, lc_xa_branch **out,
                                lc_error *error) {
  if (out != NULL)
    *out = NULL;
  if (op == NULL || owner(op->impl->resource, error) != LC_OK || out == NULL)
    return invalid(error, "taking an XA branch requires its owner and output");
  if (!op->impl->terminal || op->impl->terminal_rc != LC_OK ||
      !op->impl->creates_branch || op->impl->branch == NULL ||
      op->impl->branch->impl->native == NULL)
    return invalid(error, "XA operation has no successful unclaimed branch");
  *out = op->impl->branch;
  /* Transfer a caller reference while keeping the native operation's pin.
   * Its provider may still reference the branch until operation close. */
  ++op->impl->branch->impl->references;
  op->impl->creates_branch = 0;
  return LC_OK;
}
int lc_xa_operation_cancel(lc_xa_operation *op, lc_error *error) {
  int rc;
  if (op == NULL || owner(op->impl->resource, error) != LC_OK)
    return invalid(error, "XA operation cancellation requires its owner");
  if (op->impl->terminal)
    return op->impl->resource->impl->driver.cancel(op->impl->native, error);
  rc = op->impl->resource->impl->driver.cancel(op->impl->native, error);
  snapshot(op);
  if (op->impl->terminal)
    op->impl->terminal_rc =
        LC_ERR_INVALID; /* Cancellation cannot transfer a branch. */
  return rc;
}
int lc_xa_operation_close_blocking(lc_xa_operation *op, lc_error *error) {
  lc_xa_resource *resource;
  if (op == NULL)
    return LC_OK;
  if (owner(op->impl->resource, error) != LC_OK)
    return LC_ERR_INVALID;
  resource = op->impl->resource;
  snapshot(op);
  resource->impl->driver.operation_close_blocking(op->impl->native);
  if (op->impl->branch != NULL)
    branch_release(op->impl->branch);
  resource_release(resource);
  lc_free_with_allocator(NULL, op);
  return LC_OK;
}
