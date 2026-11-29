#include "lc_api_internal.h"
#include "lc_pouch_internal.h"
#include "lc_xa_internal.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <unistd.h>

enum {
  REGISTER = 1,
  BEGIN,
  ENROLL,
  ACQUIRE,
  COMMIT,
  ABORT,
  RECOVER,
  RENEW,
  ADOPT,
  RETIRE
};
enum {
  JOURNAL = 1,
  REGISTER_NATIVE,
  BEGIN_DONE,
  ENROLL_READY,
  ENROLL_NATIVE,
  ACQUIRE_READY,
  ACQUIRE_DONE,
  RENEW_DONE,
  COMMIT_READY,
  SEALED,
  PREPARE_NATIVE,
  POUCH_DONE,
  DECISION_DONE,
  RESOLUTION_READY,
  RESOLVE_NATIVE,
  APPLIED,
  RECOVERY_READY,
  DONE,
  RETIRED
};
enum {
  J_BEGIN = 1,
  J_RECOVER,
  J_RENEW,
  J_SEAL,
  J_POUCH,
  J_COMMIT,
  J_ABORT,
  J_SNAPSHOT,
  J_ACQUIRE,
  J_RELEASE,
  J_ADOPT,
  J_RETIRE
};

typedef struct resource_entry {
  struct resource_entry *next;
  lc_xa_resource *resource;
  char id[LC_XID_STRING_SIZE];
} resource_entry;
typedef struct branch_entry {
  struct branch_entry *next;
  resource_entry *resource;
  lc_xa_branch *branch;
  lc_xa_branch_record record;
} branch_entry;
typedef struct outbox_entry {
  struct outbox_entry *next;
  lc_outbox_transaction *transaction;
} outbox_entry;

struct lc_xa_coordinator_impl {
  lc_xa_coordinator pub;
  lc_xa_store *store;
  lc_client *client; /* Pinned by store. */
  pid_t process;
  pthread_t thread;
  unsigned long references;
  long ttl;
  long retention_seconds;
  size_t max_records, job_retired;
  resource_entry *resources;
  lc_xa_coordinator_operation *active;
  lc_xa_transaction *closing_transactions;
  pthread_t worker;
  pthread_mutex_t mutex;
  pthread_cond_t condition;
  int wake[2];
  int stopping, job, job_done, job_rc;
  int job_applied, job_decision;
  char job_id[LC_XID_STRING_SIZE];
  lc_acquire_req job_acquire;
  lc_lease *job_lease;
  lc_xa_snapshot job_snapshot;
  lc_error job_error;
};
struct lc_xa_transaction_impl {
  lc_xa_transaction pub;
  lc_xa_coordinator *coordinator;
  unsigned long references;
  char id[LC_XID_STRING_SIZE];
  branch_entry *branches;
  outbox_entry *outboxes;
  lc_xa_transaction *closing_next;
  int claimed, sealed, terminal, applied_decision;
  int64_t renew_at;
};
struct lc_xa_coordinator_operation_impl {
  lc_xa_coordinator_operation pub;
  lc_xa_coordinator *coordinator;
  lc_xa_transaction *transaction;
  lc_xa_operation *native;
  resource_entry *registration;
  branch_entry *entry, *cursor;
  lc_lease *lease;
  lc_acquire_req acquire;
  char *acquire_ns, *acquire_key, *acquire_owner;
  int kind, state, after_journal, journal_kind, cancelled, creates_transaction;
  int primary_rc, terminal_rc;
  int64_t deadline;
  lc_xa_coordinator_result result;
  lc_xa_snapshot snapshot;
  lc_error failure;
};

static int fail(lc_error *error, int rc, const char *message) {
  return lc_error_set(error, rc, 0L, message, NULL, NULL, "xa-coordinator");
}
static int owner(lc_xa_coordinator *c, lc_error *error) {
  if (c == NULL || c->impl->process != getpid() ||
      !pthread_equal(c->impl->thread, pthread_self()))
    return fail(error, LC_ERR_INVALID,
                "XA coordinator belongs to another process/thread");
  return LC_OK;
}
static int64_t now_ms(void) {
  struct timespec now;
  if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
    return -1;
  return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}
static int copy_error(lc_error *out, const lc_error *in, int rc) {
  return lc_error_set(out, rc, in->http_status, in->message, in->detail,
                      in->server_code, in->correlation_id);
}
static void drain(lc_xa_coordinator *c) {
  char byte;
  ssize_t count;
  do {
    count = read(c->impl->wake[0], &byte, 1U);
  } while (count == 1 || (count < 0 && errno == EINTR));
}
static resource_entry *find_resource(lc_xa_coordinator *c, const char *id) {
  resource_entry *entry;
  if (!lc_xid_is_valid(id))
    return NULL;
  for (entry = c->impl->resources; entry != NULL; entry = entry->next)
    if (strcmp(entry->id, id) == 0)
      return entry;
  return NULL;
}
static void automatic_retire(lc_xa_coordinator *c) {
  lc_client_handle *client = (lc_client_handle *)c->impl->client;
  lc_error error;
  size_t retired;
  lc_error_init(&error);
  if (lc_pouch_client_xa_retire(c->impl->client, c->impl->retention_seconds,
                                c->impl->max_records, &retired,
                                &error) != LC_OK &&
      client->logger != NULL) {
    pslog_field field = pslog_str("error", error.message);
    pslog_warn(client->logger, "xa.history.retirement.error", &field, 1U);
  }
  lc_error_cleanup(&error);
}
static void *journal_worker(void *context) {
  lc_xa_coordinator *c = (lc_xa_coordinator *)context;
  struct timespec next_retirement;
  int job, rc, observed;
  char byte = 'x';
  memset(&next_retirement, 0, sizeof(next_retirement));
  /* Initial maintenance precedes every submitted job, even when the caller
   * queues its first operation before this thread has begun executing. */
  automatic_retire(c);
  if (clock_gettime(CLOCK_REALTIME, &next_retirement) == 0)
    next_retirement.tv_sec += 60;
  for (;;) {
    pthread_mutex_lock(&c->impl->mutex);
    while (!c->impl->stopping && c->impl->job == 0) {
      struct timespec now;
      if (clock_gettime(CLOCK_REALTIME, &now) != 0) {
        pthread_cond_wait(&c->impl->condition, &c->impl->mutex);
        continue;
      }
      if (now.tv_sec >= next_retirement.tv_sec) {
        next_retirement = now;
        next_retirement.tv_sec += 60;
        pthread_mutex_unlock(&c->impl->mutex);
        automatic_retire(c);
        pthread_mutex_lock(&c->impl->mutex);
        continue;
      }
      (void)pthread_cond_timedwait(&c->impl->condition, &c->impl->mutex,
                                   &next_retirement);
    }
    if (c->impl->stopping) {
      pthread_mutex_unlock(&c->impl->mutex);
      return NULL;
    }
    job = c->impl->job;
    pthread_mutex_unlock(&c->impl->mutex);
    lc_error_cleanup(&c->impl->job_error);
    lc_error_init(&c->impl->job_error);
    lc_xa_snapshot_cleanup(&c->impl->job_snapshot);
    c->impl->job_lease = NULL;
    c->impl->job_applied = 0;
    c->impl->job_retired = 0U;
    switch (job) {
    case J_BEGIN:
    case J_ADOPT:
    case J_RECOVER:
      rc = lc_xa_store_claim_blocking(
          c->impl->store, c->impl->job_id, c->impl->ttl,
          job == J_ADOPT ? 2 : job == J_RECOVER, &c->impl->job_snapshot,
          &c->impl->job_error);
      break;
    case J_RENEW:
      rc = lc_xa_store_renew_blocking(c->impl->store, c->impl->job_id,
                                      c->impl->ttl, &c->impl->job_error);
      break;
    case J_SEAL:
      rc = lc_xa_store_seal_blocking(c->impl->store, c->impl->job_id,
                                     &c->impl->job_error);
      break;
    case J_POUCH:
      rc = lc_xa_store_prepare_pouch_blocking(c->impl->store, c->impl->job_id,
                                              &c->impl->job_error);
      break;
    case J_COMMIT:
    case J_ABORT:
      rc = lc_xa_store_decide_blocking(c->impl->store, c->impl->job_id,
                                       job == J_COMMIT, &c->impl->job_error);
      break;
    case J_SNAPSHOT:
      rc = lc_xa_store_snapshot_blocking(c->impl->store, c->impl->job_id,
                                         &c->impl->job_snapshot,
                                         &c->impl->job_error);
      break;
    case J_ACQUIRE:
      rc = lc_acquire(c->impl->client, &c->impl->job_acquire,
                      &c->impl->job_lease, &c->impl->job_error);
      break;
    case J_RETIRE:
      rc = lc_pouch_client_xa_retire(
          c->impl->client, c->impl->retention_seconds, c->impl->max_records,
          &c->impl->job_retired, &c->impl->job_error);
      break;
    default:
      rc = lc_xa_store_release_blocking(c->impl->store, c->impl->job_id,
                                        &c->impl->job_error);
      if (rc == LC_OK && c->impl->max_records != 0U)
        automatic_retire(c);
      break;
    }
    if (rc == LC_OK && (job == J_COMMIT || job == J_ABORT)) {
      c->impl->job_applied = 1;
      c->impl->job_decision =
          job == J_COMMIT ? LC_XA_DECISION_COMMIT : LC_XA_DECISION_ABORT;
    }
    /* Observe the journal after every mutation, even a failed decision call.
     * Cancellation/error must not report an unobserved rollback after COMMIT.
     */
    if (job != J_BEGIN && job != J_ADOPT && job != J_RECOVER &&
        job != J_SNAPSHOT && job != J_RELEASE && job != J_RETIRE) {
      lc_error observation;
      lc_error_init(&observation);
      observed =
          lc_xa_store_snapshot_blocking(c->impl->store, c->impl->job_id,
                                        &c->impl->job_snapshot, &observation);
      if (rc == LC_OK && observed != LC_OK) {
        rc = observed;
        (void)copy_error(&c->impl->job_error, &observation, rc);
      }
      lc_error_cleanup(&observation);
    }
    pthread_mutex_lock(&c->impl->mutex);
    c->impl->job_rc = rc;
    c->impl->job_done = 1;
    c->impl->job = 0;
    /* Publish the wake before allowing another submission to drain it. */
    while (write(c->impl->wake[1], &byte, 1U) < 0 && errno == EINTR) {
    }
    pthread_cond_broadcast(&c->impl->condition);
    pthread_mutex_unlock(&c->impl->mutex);
  }
}
static void journal(lc_xa_coordinator_operation *op, int job, int next) {
  lc_xa_coordinator *c = op->impl->coordinator;
  pthread_mutex_lock(&c->impl->mutex);
  drain(c);
  if (op->impl->transaction != NULL)
    strcpy(c->impl->job_id, op->impl->transaction->impl->id);
  else
    c->impl->job_id[0] = '\0';
  c->impl->job_acquire = op->impl->acquire;
  c->impl->job_done = 0;
  c->impl->job = job;
  pthread_cond_signal(&c->impl->condition);
  pthread_mutex_unlock(&c->impl->mutex);
  op->impl->state = JOURNAL;
  op->impl->after_journal = next;
  op->impl->journal_kind = job;
}

int lc_xa_coordinator_open(lc_client *client,
                           const lc_xa_coordinator_config *config,
                           lc_xa_coordinator **out, lc_error *error) {
  lc_xa_coordinator *c;
  char identity[LC_XID_STRING_SIZE];
  long ttl = config != NULL && config->owner_ttl_seconds != 0L
                 ? config->owner_ttl_seconds
                 : 30L;
  long retention = config != NULL && config->completed_retention_seconds != 0L
                       ? config->completed_retention_seconds
                       : 30L * 24L * 60L * 60L;
  int rc;
  if (client && ((lc_client_handle *)client)->pouch_follow)
    return client->open_xa_coordinator(client, config, out, error);
  if (out != NULL)
    *out = NULL;
  if (out == NULL || ttl <= 0L || (uint64_t)ttl > (~(uint64_t)0U >> 1) / 1000U)
    return fail(
        error, LC_ERR_INVALID,
        "XA coordinator requires output and a positive supported owner TTL");
  if (retention < -1L)
    return fail(error, LC_ERR_INVALID,
                "completed_retention_seconds must be -1, zero or positive");
  c = (lc_xa_coordinator *)lc_calloc_with_allocator(
      NULL, 1U, sizeof(struct lc_xa_coordinator_impl));
  if (c == NULL)
    return fail(error, LC_ERR_NOMEM, "cannot allocate XA coordinator");
  c->impl = (struct lc_xa_coordinator_impl *)c;
  c->retire_start = lc_xa_coordinator_retire_start;
  c->retain = lc_xa_coordinator_retain;
  c->close_blocking = lc_xa_coordinator_close_blocking;
  c->register_start = lc_xa_coordinator_register_start;
  c->resource = lc_xa_coordinator_resource;
  c->begin_start = lc_xa_coordinator_begin_start;
  c->adopt_start = lc_xa_coordinator_adopt_start;
  c->recover_start = lc_xa_coordinator_recover_start;
  c->impl->wake[0] = c->impl->wake[1] = -1;
  rc = lc_xid_new(identity, error);
  if (rc == LC_OK)
    rc = lc_xa_store_open_owned(client, identity, &c->impl->store, error);
  if (rc != LC_OK) {
    lc_free_with_allocator(NULL, c);
    return rc;
  }
  if (pthread_mutex_init(&c->impl->mutex, NULL) != 0) {
    lc_xa_store_close(c->impl->store);
    lc_free_with_allocator(NULL, c);
    return fail(error, LC_ERR_TRANSPORT, "cannot initialize XA journal mutex");
  }
  if (pthread_cond_init(&c->impl->condition, NULL) != 0) {
    pthread_mutex_destroy(&c->impl->mutex);
    lc_xa_store_close(c->impl->store);
    lc_free_with_allocator(NULL, c);
    return fail(error, LC_ERR_TRANSPORT,
                "cannot initialize XA journal condition");
  }
  c->impl->client = client;
  c->impl->process = getpid();
  c->impl->thread = pthread_self();
  c->impl->references = 1UL;
  c->impl->ttl = ttl;
  c->impl->retention_seconds = retention;
  c->impl->max_records = config != NULL ? config->completed_max_records : 0U;
  lc_error_init(&c->impl->job_error);
  if (pipe(c->impl->wake) != 0 ||
      fcntl(c->impl->wake[0], F_SETFL, O_NONBLOCK) < 0 ||
      fcntl(c->impl->wake[1], F_SETFL, O_NONBLOCK) < 0 ||
      fcntl(c->impl->wake[0], F_SETFD, FD_CLOEXEC) < 0 ||
      fcntl(c->impl->wake[1], F_SETFD, FD_CLOEXEC) < 0 ||
      pthread_create(&c->impl->worker, NULL, journal_worker, c) != 0) {
    if (c->impl->wake[0] >= 0)
      close(c->impl->wake[0]);
    if (c->impl->wake[1] >= 0)
      close(c->impl->wake[1]);
    pthread_cond_destroy(&c->impl->condition);
    pthread_mutex_destroy(&c->impl->mutex);
    lc_xa_store_close(c->impl->store);
    lc_free_with_allocator(NULL, c);
    return fail(error, LC_ERR_TRANSPORT, "cannot start XA journal worker");
  }
  *out = c;
  return LC_OK;
}
int lc_xa_coordinator_retain(lc_xa_coordinator *c, lc_error *error) {
  int rc = owner(c, error);
  if (rc != LC_OK)
    return rc;
  if (c->impl->references == ULONG_MAX)
    return fail(error, LC_ERR_INVALID,
                "XA coordinator reference limit reached");
  ++c->impl->references;
  return LC_OK;
}
int lc_xa_coordinator_close_blocking(lc_xa_coordinator *c, lc_error *error) {
  resource_entry *entry;
  if (c == NULL)
    return LC_OK;
  if (owner(c, error) != LC_OK)
    return LC_ERR_INVALID;
  if (--c->impl->references != 0UL)
    return LC_OK;
  pthread_mutex_lock(&c->impl->mutex);
  c->impl->stopping = 1;
  pthread_cond_signal(&c->impl->condition);
  pthread_mutex_unlock(&c->impl->mutex);
  pthread_join(c->impl->worker, NULL);
  while ((entry = c->impl->resources) != NULL) {
    c->impl->resources = entry->next;
    (void)lc_xa_resource_close_blocking(entry->resource, NULL);
    lc_free_with_allocator(NULL, entry);
  }
  close(c->impl->wake[0]);
  close(c->impl->wake[1]);
  pthread_cond_destroy(&c->impl->condition);
  pthread_mutex_destroy(&c->impl->mutex);
  lc_error_cleanup(&c->impl->job_error);
  lc_xa_snapshot_cleanup(&c->impl->job_snapshot);
  lc_xa_store_close(c->impl->store);
  lc_free_with_allocator(NULL, c);
  return LC_OK;
}
lc_xa_resource *lc_xa_coordinator_resource(lc_xa_coordinator *c,
                                           const char *id) {
  resource_entry *entry;
  if (owner(c, NULL) != LC_OK)
    return NULL;
  entry = find_resource(c, id);
  return entry != NULL ? entry->resource : NULL;
}
static void transaction_destroy(lc_xa_transaction *tx) {
  lc_xa_coordinator *c = tx->impl->coordinator;
  branch_entry *entry;
  outbox_entry *outbox;
  while ((entry = tx->impl->branches) != NULL) {
    tx->impl->branches = entry->next;
    (void)lc_xa_branch_close(entry->branch, NULL);
    lc_free_with_allocator(NULL, entry);
  }
  while ((outbox = tx->impl->outboxes) != NULL) {
    tx->impl->outboxes = outbox->next;
    lc_outbox_xa_detach(outbox->transaction);
    lc_free_with_allocator(NULL, outbox);
  }
  if (tx->impl->claimed) {
    /* Final release is explicitly blocking. Wait only for this serialized
     * durability job; native connections were already invalidated above. */
    pthread_mutex_lock(&c->impl->mutex);
    drain(c);
    strcpy(c->impl->job_id, tx->impl->id);
    c->impl->job_done = 0;
    c->impl->job = J_RELEASE;
    pthread_cond_signal(&c->impl->condition);
    while (!c->impl->job_done)
      pthread_cond_wait(&c->impl->condition, &c->impl->mutex);
    pthread_mutex_unlock(&c->impl->mutex);
    drain(c);
  }
  lc_free_with_allocator(NULL, tx);
  (void)lc_xa_coordinator_close_blocking(c, NULL);
}
static void transaction_release(lc_xa_transaction *tx) {
  lc_xa_coordinator *c = tx->impl->coordinator;
  if (--tx->impl->references != 0UL)
    return;
  if (c->impl->active != NULL) {
    tx->impl->closing_next = c->impl->closing_transactions;
    c->impl->closing_transactions = tx;
    return;
  }
  transaction_destroy(tx);
}
int lc_xa_transaction_retain(lc_xa_transaction *tx, lc_error *error) {
  if (tx == NULL || owner(tx->impl->coordinator, error) != LC_OK)
    return fail(error, LC_ERR_INVALID, "XA transaction requires its owner");
  if (tx->impl->references == ULONG_MAX)
    return fail(error, LC_ERR_INVALID,
                "XA transaction reference limit reached");
  ++tx->impl->references;
  return LC_OK;
}
int lc_xa_transaction_close_blocking(lc_xa_transaction *tx, lc_error *error) {
  if (tx == NULL)
    return LC_OK;
  if (owner(tx->impl->coordinator, error) != LC_OK)
    return LC_ERR_INVALID;
  transaction_release(tx);
  return LC_OK;
}
const char *lc_xa_transaction_id(lc_xa_transaction *tx) {
  return tx != NULL && owner(tx->impl->coordinator, NULL) == LC_OK
             ? tx->impl->id
             : NULL;
}

static int operation_open(lc_xa_coordinator *c, lc_xa_transaction *tx, int kind,
                          int64_t deadline, lc_xa_coordinator_operation **out,
                          lc_error *error) {
  lc_xa_coordinator_operation *op;
  int64_t now = now_ms();
  if (out != NULL)
    *out = NULL;
  if (owner(c, error) != LC_OK)
    return LC_ERR_INVALID;
  if (out == NULL || c->impl->active != NULL || now < 0 ||
      (deadline != 0 && deadline != -1 && deadline <= now))
    return fail(
        error, LC_ERR_INVALID,
        "XA operation requires output, idle coordinator and future deadline");
  op = (lc_xa_coordinator_operation *)lc_calloc_with_allocator(
      NULL, 1U, sizeof(struct lc_xa_coordinator_operation_impl));
  if (op == NULL)
    return fail(error, LC_ERR_NOMEM,
                "cannot allocate XA coordinator operation");
  op->impl = (struct lc_xa_coordinator_operation_impl *)op;
  op->advance = lc_xa_coordinator_operation_advance;
  op->wait = lc_xa_coordinator_operation_wait;
  op->result = lc_xa_coordinator_operation_result;
  op->take_transaction = lc_xa_coordinator_operation_take_transaction;
  op->take_lease = lc_xa_coordinator_operation_take_lease;
  op->cancel = lc_xa_coordinator_operation_cancel;
  op->close_blocking = lc_xa_coordinator_operation_close_blocking;
  op->impl->coordinator = c;
  op->impl->kind = kind;
  op->impl->deadline = deadline == 0 ? now + 30000 : deadline;
  lc_error_init(&op->impl->failure);
  ++c->impl->references;
  if (tx != NULL) {
    ++tx->impl->references;
    op->impl->transaction = tx;
    strcpy(op->impl->result.txn_id, tx->impl->id);
  }
  c->impl->active = op;
  *out = op;
  return LC_OK;
}
int lc_xa_coordinator_retire_start(lc_xa_coordinator *c, int64_t deadline,
                                   lc_xa_coordinator_operation **out,
                                   lc_error *error) {
  int rc = operation_open(c, NULL, RETIRE, deadline, out, error);
  if (rc == LC_OK)
    journal(*out, J_RETIRE, RETIRED);
  return rc;
}
static int finish(lc_xa_coordinator_operation *op, int rc, lc_error *error) {
  if (op->impl->result.applied && op->impl->transaction != NULL) {
    outbox_entry *entry;
    op->impl->transaction->impl->terminal = 1;
    op->impl->transaction->impl->applied_decision = op->impl->result.decision;
    for (entry = op->impl->transaction->impl->outboxes; entry != NULL;
         entry = entry->next)
      lc_outbox_xa_applied(entry->transaction, op->impl->result.decision);
  }
  op->impl->state = DONE;
  op->impl->terminal_rc = rc;
  op->impl->result.done = 1;
  if (rc == LC_OK)
    return rc;
  if (op->impl->failure.code != LC_OK)
    return copy_error(error, &op->impl->failure, rc);
  return fail(error, rc,
              "XA operation incomplete or failed; inspect decision and recover "
              "by transaction ID");
}
static int new_transaction(lc_xa_coordinator_operation *op, const char *id,
                           lc_error *error) {
  lc_xa_transaction *tx = (lc_xa_transaction *)lc_calloc_with_allocator(
      NULL, 1U, sizeof(struct lc_xa_transaction_impl));
  int rc;
  if (tx == NULL)
    return fail(error, LC_ERR_NOMEM, "cannot allocate XA transaction");
  tx->impl = (struct lc_xa_transaction_impl *)tx;
  tx->id = lc_xa_transaction_id;
  tx->retain = lc_xa_transaction_retain;
  tx->close_blocking = lc_xa_transaction_close_blocking;
  tx->enroll_start = lc_xa_transaction_enroll_start;
  tx->acquire_start = lc_xa_transaction_acquire_start;
  tx->borrow = lc_xa_transaction_borrow;
  tx->renew_start = lc_xa_transaction_renew_start;
  tx->commit_start = lc_xa_transaction_commit_start;
  tx->rollback_start = lc_xa_transaction_rollback_start;
  tx->impl->coordinator = op->impl->coordinator;
  tx->impl->references = 1UL;
  rc = id != NULL ? LC_OK : lc_xid_new(tx->impl->id, error);
  if (id != NULL)
    strcpy(tx->impl->id, id);
  if (rc != LC_OK) {
    lc_free_with_allocator(NULL, tx);
    return rc;
  }
  ++op->impl->coordinator->impl->references;
  op->impl->transaction = tx;
  op->impl->creates_transaction = 1;
  strcpy(op->impl->result.txn_id, tx->impl->id);
  return LC_OK;
}
int lc_xa_coordinator_register_start(
    lc_xa_coordinator *c, const lc_xa_driver *driver, const void *configuration,
    int64_t deadline, lc_xa_coordinator_operation **out, lc_error *error) {
  lc_xa_coordinator_operation *op;
  const lc_xa_branch_record *identity;
  int rc = operation_open(c, NULL, REGISTER, deadline, out, error);
  if (rc != LC_OK)
    return rc;
  op = *out;
  op->impl->registration = (resource_entry *)lc_calloc_with_allocator(
      NULL, 1U, sizeof(*op->impl->registration));
  if (op->impl->registration == NULL)
    rc = fail(error, LC_ERR_NOMEM, "cannot allocate XA registration");
  else
    rc = lc_xa_resource_open(c->impl->store, driver, configuration,
                             &op->impl->registration->resource, error);
  if (rc == LC_OK) {
    identity = lc_xa_resource_identity(op->impl->registration->resource);
    if (identity == NULL || !lc_xid_is_valid(identity->resource_id) ||
        find_resource(c, identity->resource_id) != NULL)
      rc = fail(error, LC_ERR_INVALID,
                "XA resource ID is invalid or already registered");
    else {
      strcpy(op->impl->registration->id, identity->resource_id);
      strcpy(op->impl->result.resource_id, identity->resource_id);
      rc = lc_xa_resource_register_start(op->impl->registration->resource,
                                         op->impl->deadline, &op->impl->native,
                                         error);
    }
  }
  if (rc != LC_OK) {
    (void)lc_xa_coordinator_operation_close_blocking(op, NULL);
    *out = NULL;
    return rc;
  }
  op->impl->state = REGISTER_NATIVE;
  return LC_OK;
}
static int begin_or_recover(lc_xa_coordinator *c, const char *id, int kind,
                            int64_t deadline, lc_xa_coordinator_operation **out,
                            lc_error *error) {
  int rc = operation_open(c, NULL, kind, deadline, out, error);
  if (rc != LC_OK)
    return rc;
  rc = new_transaction(*out, id, error);
  if (rc != LC_OK) {
    (void)lc_xa_coordinator_operation_close_blocking(*out, NULL);
    *out = NULL;
    return rc;
  }
  journal(*out,
          kind == BEGIN   ? J_BEGIN
          : kind == ADOPT ? J_ADOPT
                          : J_RECOVER,
          kind != RECOVER ? BEGIN_DONE : RECOVERY_READY);
  return LC_OK;
}
int lc_xa_coordinator_begin_start(lc_xa_coordinator *c, int64_t deadline,
                                  lc_xa_coordinator_operation **out,
                                  lc_error *error) {
  return begin_or_recover(c, NULL, BEGIN, deadline, out, error);
}
int lc_xa_coordinator_recover_start(lc_xa_coordinator *c, const char *id,
                                    int64_t deadline,
                                    lc_xa_coordinator_operation **out,
                                    lc_error *error) {
  if (out != NULL)
    *out = NULL;
  if (!lc_xid_is_valid(id))
    return fail(error, LC_ERR_INVALID,
                "XA recovery requires a valid transaction ID");
  return begin_or_recover(c, id, RECOVER, deadline, out, error);
}
int lc_xa_coordinator_adopt_start(lc_xa_coordinator *c, const char *id,
                                  int64_t deadline,
                                  lc_xa_coordinator_operation **out,
                                  lc_error *error) {
  if (out != NULL)
    *out = NULL;
  if (!lc_xid_is_valid(id))
    return fail(error, LC_ERR_INVALID,
                "XA adoption requires a valid global ID");
  return begin_or_recover(c, id, ADOPT, deadline, out, error);
}
int lc_xa_transaction_attach_outbox(lc_xa_transaction *tx,
                                    lc_outbox_transaction *outbox,
                                    lc_client *client, lc_error *error) {
  lc_client_handle *a, *b;
  outbox_entry *entry;
  if (tx == NULL || owner(tx->impl->coordinator, error) != LC_OK ||
      outbox == NULL || client == NULL)
    return fail(error, LC_ERR_INVALID,
                "XA binding requires its owner, outbox and Pouch client");
  if (tx->impl->coordinator->impl->active != NULL ||
      (tx->impl->sealed && !tx->impl->terminal))
    return fail(error, LC_ERR_INVALID,
                "XA binding requires an idle, open or applied transaction");
  a = (lc_client_handle *)client;
  b = (lc_client_handle *)tx->impl->coordinator->impl->client;
  if (!a->is_pouch || a->pouch->root_device != b->pouch->root_device ||
      a->pouch->root_inode != b->pouch->root_inode)
    return fail(error, LC_ERR_INVALID,
                "XA outbox and coordinator must use the same Pouch root");
  entry = (outbox_entry *)lc_calloc_with_allocator(NULL, 1U, sizeof(*entry));
  if (entry == NULL)
    return fail(error, LC_ERR_NOMEM, "cannot retain XA outbox binding");
  if (tx->impl->terminal &&
      lc_outbox_xa_prepare(outbox,
                           tx->impl->applied_decision == LC_XA_DECISION_COMMIT,
                           error) != LC_OK) {
    lc_free_with_allocator(NULL, entry);
    return error != NULL && error->code != LC_OK ? error->code : LC_ERR_INVALID;
  }
  entry->transaction = outbox;
  entry->next = tx->impl->outboxes;
  tx->impl->outboxes = entry;
  if (tx->impl->terminal)
    lc_outbox_xa_applied(outbox, tx->impl->applied_decision);
  return LC_OK;
}
static int transaction_operation(lc_xa_transaction *tx, int kind,
                                 int64_t deadline,
                                 lc_xa_coordinator_operation **out,
                                 lc_error *error) {
  if (out != NULL)
    *out = NULL;
  if (tx == NULL)
    return fail(error, LC_ERR_INVALID, "XA transaction is missing");
  return operation_open(tx->impl->coordinator, tx, kind, deadline, out, error);
}
int lc_xa_transaction_enroll_start(lc_xa_transaction *tx, const char *id,
                                   int64_t deadline,
                                   lc_xa_coordinator_operation **out,
                                   lc_error *error) {
  resource_entry *resource;
  branch_entry *entry;
  int rc = transaction_operation(tx, ENROLL, deadline, out, error);
  if (rc != LC_OK)
    return rc;
  resource = find_resource(tx->impl->coordinator, id);
  for (entry = tx->impl->branches; entry != NULL; entry = entry->next)
    if (entry->resource == resource)
      break;
  if (tx->impl->sealed || tx->impl->terminal || resource == NULL ||
      entry != NULL)
    rc = fail(error, LC_ERR_INVALID,
              "XA enrollment requires an open transaction and new registered "
              "resource");
  else {
    (*out)->impl->entry =
        (branch_entry *)lc_calloc_with_allocator(NULL, 1U, sizeof(*entry));
    if ((*out)->impl->entry == NULL)
      rc = fail(error, LC_ERR_NOMEM, "cannot allocate XA branch entry");
    else {
      (*out)->impl->entry->resource = resource;
      strcpy((*out)->impl->result.resource_id, id);
    }
  }
  if (rc != LC_OK) {
    (void)lc_xa_coordinator_operation_close_blocking(*out, NULL);
    *out = NULL;
    return rc;
  }
  journal(*out, J_RENEW, ENROLL_READY);
  return LC_OK;
}
int lc_xa_transaction_acquire_start(lc_xa_transaction *tx,
                                    const lc_acquire_req *request,
                                    int64_t deadline,
                                    lc_xa_coordinator_operation **out,
                                    lc_error *error) {
  lc_xa_coordinator_operation *op;
  int rc;
  if (out != NULL)
    *out = NULL;
  if (request == NULL || request->block_seconds != 0L ||
      request->txn_id != NULL)
    return fail(
        error, LC_ERR_INVALID,
        "managed Pouch acquire binds its ID and accepts no blocking wait");
  rc = transaction_operation(tx, ACQUIRE, deadline, out, error);
  if (rc != LC_OK)
    return rc;
  op = *out;
  if (tx->impl->sealed || tx->impl->terminal)
    rc = fail(error, LC_ERR_INVALID, "XA enrollment is sealed");
  else {
    op->impl->acquire = *request;
    op->impl->acquire_ns = request->ns != NULL
                               ? lc_strdup_with_allocator(NULL, request->ns)
                               : NULL;
    op->impl->acquire_key = request->key != NULL
                                ? lc_strdup_with_allocator(NULL, request->key)
                                : NULL;
    op->impl->acquire_owner =
        request->owner != NULL ? lc_strdup_with_allocator(NULL, request->owner)
                               : NULL;
    if ((request->ns != NULL && op->impl->acquire_ns == NULL) ||
        (request->key != NULL && op->impl->acquire_key == NULL) ||
        (request->owner != NULL && op->impl->acquire_owner == NULL))
      rc = fail(error, LC_ERR_NOMEM,
                "cannot copy managed Pouch acquire configuration");
    op->impl->acquire.ns = op->impl->acquire_ns;
    op->impl->acquire.key = op->impl->acquire_key;
    op->impl->acquire.owner = op->impl->acquire_owner;
    op->impl->acquire.txn_id = tx->impl->id;
  }
  if (rc != LC_OK) {
    (void)lc_xa_coordinator_operation_close_blocking(op, NULL);
    *out = NULL;
    return rc;
  }
  journal(op, J_RENEW, ACQUIRE_READY);
  return LC_OK;
}
int lc_xa_transaction_borrow(lc_xa_transaction *tx, const char *id,
                             lc_xa_borrow **out, lc_error *error) {
  branch_entry *entry;
  if (out != NULL)
    *out = NULL;
  if (tx == NULL || owner(tx->impl->coordinator, error) != LC_OK)
    return fail(error, LC_ERR_INVALID,
                "XA borrow requires its owning transaction");
  if (tx->impl->sealed || tx->impl->terminal ||
      tx->impl->coordinator->impl->active != NULL)
    return fail(error, LC_ERR_INVALID,
                "XA application access is sealed or an operation is active");
  for (entry = tx->impl->branches; entry != NULL; entry = entry->next)
    if (strcmp(entry->resource->id, id != NULL ? id : "") == 0)
      return lc_xa_branch_borrow(entry->branch, out, error);
  return fail(error, LC_ERR_INVALID, "XA resource has no enrolled branch");
}
int lc_xa_transaction_renew_start(lc_xa_transaction *tx, int64_t deadline,
                                  lc_xa_coordinator_operation **out,
                                  lc_error *error) {
  int rc = transaction_operation(tx, RENEW, deadline, out, error);
  if (rc == LC_OK)
    journal(*out, J_RENEW, RENEW_DONE);
  return rc;
}
static int terminal_start(lc_xa_transaction *tx, int kind, int64_t deadline,
                          lc_xa_coordinator_operation **out, lc_error *error) {
  int rc = transaction_operation(tx, kind, deadline, out, error);
  if (rc == LC_OK) {
    outbox_entry *entry;
    for (entry = tx->impl->outboxes; rc == LC_OK && entry != NULL;
         entry = entry->next)
      rc = lc_outbox_xa_prepare(entry->transaction, kind == COMMIT, error);
    if (rc != LC_OK) {
      for (entry = tx->impl->outboxes; entry != NULL; entry = entry->next)
        lc_outbox_xa_unprepare(entry->transaction);
      (void)lc_xa_coordinator_operation_close_blocking(*out, NULL);
      *out = NULL;
      return rc;
    }
    for (entry = tx->impl->outboxes; entry != NULL; entry = entry->next)
      lc_outbox_xa_seal(entry->transaction);
    tx->impl->sealed = 1;
    journal(*out, J_RENEW, COMMIT_READY);
  }
  return rc;
}
int lc_xa_transaction_commit_start(lc_xa_transaction *tx, int64_t deadline,
                                   lc_xa_coordinator_operation **out,
                                   lc_error *error) {
  return terminal_start(tx, COMMIT, deadline, out, error);
}
int lc_xa_transaction_rollback_start(lc_xa_transaction *tx, int64_t deadline,
                                     lc_xa_coordinator_operation **out,
                                     lc_error *error) {
  return terminal_start(tx, ABORT, deadline, out, error);
}

static int take_native(lc_xa_coordinator_operation *op, lc_error *error) {
  const lc_xa_result *result = lc_xa_operation_result(op->impl->native);
  int rc;
  if (result != NULL)
    memcpy(op->impl->result.sqlstate, result->sqlstate,
           sizeof(op->impl->result.sqlstate));
  rc = lc_xa_operation_take_branch(op->impl->native, &op->impl->entry->branch,
                                   error);
  if (rc == LC_OK)
    op->impl->entry->record = *lc_xa_branch_record_get(op->impl->entry->branch);
  return rc;
}
static void native_close(lc_xa_coordinator_operation *op) {
  (void)lc_xa_operation_close_blocking(op->impl->native, NULL);
  op->impl->native = NULL;
}
static void remember_failure(lc_xa_coordinator_operation *op, int rc,
                             lc_error *error) {
  if (op->impl->primary_rc == LC_OK) {
    op->impl->primary_rc = rc;
    if (error != NULL && error->code != LC_OK)
      (void)copy_error(&op->impl->failure, error, rc);
  }
}
static int recovered_entries(lc_xa_coordinator_operation *op, lc_error *error) {
  size_t i;
  branch_entry **tail = &op->impl->transaction->impl->branches;
  for (i = 0U; i < op->impl->snapshot.branch_count; ++i) {
    branch_entry *entry =
        (branch_entry *)lc_calloc_with_allocator(NULL, 1U, sizeof(*entry));
    if (entry == NULL)
      return fail(error, LC_ERR_NOMEM, "cannot allocate XA recovery branch");
    entry->record = op->impl->snapshot.branches[i];
    entry->resource =
        find_resource(op->impl->coordinator, entry->record.resource_id);
    *tail = entry;
    tail = &entry->next;
    if (entry->resource == NULL)
      return fail(error, LC_ERR_PENDING,
                  "XA recovery resource is not registered; publication remains "
                  "blocked");
  }
  return LC_OK;
}
int lc_xa_coordinator_operation_advance(lc_xa_coordinator_operation *op,
                                        lc_error *error) {
  lc_xa_coordinator *c;
  lc_xa_transaction *tx;
  int steps, rc, state;
  int64_t now;
  if (op == NULL || owner(op->impl->coordinator, error) != LC_OK)
    return fail(error, LC_ERR_INVALID,
                "XA operation requires its owning process/thread");
  if (op->impl->state == DONE)
    return finish(op, op->impl->terminal_rc, error);
  c = op->impl->coordinator;
  tx = op->impl->transaction;
  for (steps = 0; steps < 8; ++steps) {
    if (op->impl->state == JOURNAL) {
      pthread_mutex_lock(&c->impl->mutex);
      if (!c->impl->job_done) {
        pthread_mutex_unlock(&c->impl->mutex);
        return LC_ERR_PENDING;
      }
      rc = c->impl->job_rc;
      if (op->impl->journal_kind == J_BEGIN ||
          op->impl->journal_kind == J_ADOPT ||
          op->impl->journal_kind == J_RECOVER)
        tx->impl->claimed = c->impl->job_snapshot.claim_acquired;
      if (op->impl->journal_kind == J_RETIRE)
        op->impl->result.retired_count = c->impl->job_retired;
      if (c->impl->job_applied) {
        op->impl->result.applied = 1;
        op->impl->result.decision = c->impl->job_decision;
        tx->impl->terminal = 1;
        tx->impl->applied_decision = c->impl->job_decision;
      }
      if (c->impl->job_snapshot.txn_id[0] != '\0') {
        lc_xa_snapshot_cleanup(&op->impl->snapshot);
        op->impl->snapshot = c->impl->job_snapshot;
        memset(&c->impl->job_snapshot, 0, sizeof(c->impl->job_snapshot));
        op->impl->result.decision = op->impl->snapshot.decision;
      }
      if (c->impl->job_lease != NULL) {
        op->impl->lease = c->impl->job_lease;
        c->impl->job_lease = NULL;
      }
      state = op->impl->after_journal;
      if (rc != LC_OK && rc != LC_ERR_PENDING)
        remember_failure(op, rc, &c->impl->job_error);
      pthread_mutex_unlock(&c->impl->mutex);
      drain(c);
      if (rc == LC_OK && (op->impl->journal_kind == J_BEGIN ||
                          op->impl->journal_kind == J_ADOPT ||
                          op->impl->journal_kind == J_RECOVER ||
                          op->impl->journal_kind == J_RENEW))
        tx->impl->renew_at = now_ms() + (int64_t)c->impl->ttl * 500;
      if (op->impl->cancelled)
        return finish(op, LC_ERR_TRANSPORT, error);
      if (state == DECISION_DONE) {
        journal(op, J_SNAPSHOT, RESOLUTION_READY);
        continue;
      }
      if (rc != LC_OK) {
        if (state == POUCH_DONE && op->impl->kind == COMMIT) {
          remember_failure(op, rc, &c->impl->job_error);
          journal(op, J_ABORT, DECISION_DONE);
          continue;
        }
        return finish(op, rc, error);
      }
      op->impl->state = state;
    }
    now = now_ms();
    if (op->impl->deadline != -1 && now >= op->impl->deadline)
      return finish(op, LC_ERR_TIMEOUT, error);
    if (op->impl->cancelled)
      return finish(op, LC_ERR_TRANSPORT, error);
    if (op->impl->native != NULL && tx != NULL && now >= tx->impl->renew_at) {
      journal(op, J_RENEW, op->impl->state);
      continue;
    }
    switch (op->impl->state) {
    case REGISTER_NATIVE:
      rc = lc_xa_operation_advance(op->impl->native, error);
      if (rc == LC_ERR_PENDING &&
          lc_xa_operation_result(op->impl->native) == NULL)
        return rc;
      native_close(op);
      if (rc != LC_OK)
        return finish(op, rc, error);
      op->impl->registration->next = c->impl->resources;
      c->impl->resources = op->impl->registration;
      op->impl->registration = NULL;
      return finish(op, LC_OK, error);
    case BEGIN_DONE:
    case RENEW_DONE:
    case RETIRED:
      return finish(op, LC_OK, error);
    case ENROLL_READY:
      if (op->impl->snapshot.sealed)
        return finish(op, LC_ERR_INVALID, error);
      rc = lc_xa_resource_branch_start(op->impl->entry->resource->resource,
                                       tx->impl->id, op->impl->deadline,
                                       &op->impl->native, error);
      if (rc != LC_OK)
        return finish(op, rc, error);
      op->impl->state = ENROLL_NATIVE;
      break;
    case ENROLL_NATIVE:
      rc = lc_xa_operation_advance(op->impl->native, error);
      if (rc == LC_ERR_PENDING &&
          lc_xa_operation_result(op->impl->native) == NULL)
        return rc;
      if (rc == LC_OK)
        rc = take_native(op, error);
      native_close(op);
      if (rc != LC_OK)
        return finish(op, rc, error);
      {
        branch_entry **tail = &tx->impl->branches;
        while (*tail != NULL)
          tail = &(*tail)->next;
        *tail = op->impl->entry;
        op->impl->entry = NULL;
      }
      return finish(op, LC_OK, error);
    case ACQUIRE_READY:
      if (op->impl->snapshot.sealed)
        return finish(op, LC_ERR_INVALID, error);
      journal(op, J_ACQUIRE, ACQUIRE_DONE);
      break;
    case ACQUIRE_DONE:
      return finish(op, LC_OK, error);
    case COMMIT_READY:
      if (op->impl->result.decision != LC_XA_DECISION_UNDECIDED) {
        if ((op->impl->kind == COMMIT) !=
            (op->impl->result.decision == LC_XA_DECISION_COMMIT))
          remember_failure(op, LC_ERR_INVALID, NULL);
        op->impl->cursor = tx->impl->branches;
        op->impl->state = RESOLVE_NATIVE;
      } else if (op->impl->kind == ABORT)
        journal(op, J_ABORT, DECISION_DONE);
      else
        journal(op, J_SEAL, SEALED);
      break;
    case SEALED:
      op->impl->cursor = tx->impl->branches;
      op->impl->state = PREPARE_NATIVE;
      break;
    case PREPARE_NATIVE:
      if (op->impl->cursor == NULL) {
        journal(op, J_POUCH, POUCH_DONE);
        break;
      }
      if (op->impl->native == NULL) {
        rc = lc_xa_branch_prepare_start(op->impl->cursor->branch,
                                        op->impl->deadline, &op->impl->native,
                                        error);
        if (rc != LC_OK) {
          remember_failure(op, rc, error);
          journal(op, J_ABORT, DECISION_DONE);
          break;
        }
      }
      rc = lc_xa_operation_advance(op->impl->native, error);
      if (rc == LC_ERR_PENDING &&
          lc_xa_operation_result(op->impl->native) == NULL)
        return rc;
      if (lc_xa_operation_result(op->impl->native) != NULL)
        memcpy(op->impl->result.sqlstate,
               lc_xa_operation_result(op->impl->native)->sqlstate,
               sizeof(op->impl->result.sqlstate));
      if (rc != LC_OK)
        remember_failure(op, rc, error);
      native_close(op);
      if (rc != LC_OK)
        journal(op, J_ABORT, DECISION_DONE);
      else
        op->impl->cursor = op->impl->cursor->next;
      break;
    case POUCH_DONE:
      journal(op, J_COMMIT, DECISION_DONE);
      break;
    case RESOLUTION_READY:
      if (op->impl->result.decision == LC_XA_DECISION_UNDECIDED)
        return finish(op,
                      op->impl->primary_rc != LC_OK ? op->impl->primary_rc
                                                    : LC_ERR_PENDING,
                      error);
      op->impl->cursor = tx->impl->branches;
      op->impl->state = RESOLVE_NATIVE;
      break;
    case RECOVERY_READY:
      tx->impl->sealed = 1;
      if (op->impl->snapshot.completed_at_unix != 0) {
        op->impl->result.applied = 1;
        return finish(op, LC_OK, error);
      }
      rc = recovered_entries(op, error);
      if (rc != LC_OK)
        return finish(op, rc, error);
      op->impl->cursor = tx->impl->branches;
      op->impl->state = RESOLVE_NATIVE;
      break;
    case RESOLVE_NATIVE:
      if (op->impl->cursor == NULL) {
        journal(op,
                op->impl->result.decision == LC_XA_DECISION_COMMIT ? J_COMMIT
                                                                   : J_ABORT,
                APPLIED);
        break;
      }
      if (op->impl->native == NULL) {
        branch_entry *entry = op->impl->cursor;
        int commit = op->impl->result.decision == LC_XA_DECISION_COMMIT;
        if (entry->branch != NULL)
          rc = lc_xa_branch_resolve_start(entry->branch, commit,
                                          op->impl->deadline, &op->impl->native,
                                          error);
        else
          rc = lc_xa_resource_recover_start(
              entry->resource->resource, tx->impl->id, entry->record.branch_id,
              commit, op->impl->deadline, &op->impl->native, error);
        if (rc != LC_OK)
          return finish(op, rc, error);
      }
      rc = lc_xa_operation_advance(op->impl->native, error);
      if (rc == LC_ERR_PENDING &&
          lc_xa_operation_result(op->impl->native) == NULL)
        return rc;
      if (rc == LC_OK && op->impl->cursor->branch == NULL) {
        op->impl->entry = op->impl->cursor;
        rc = take_native(op, error);
        op->impl->entry = NULL;
      }
      native_close(op);
      if (rc != LC_OK)
        return finish(op, rc, error);
      op->impl->cursor = op->impl->cursor->next;
      break;
    case APPLIED:
      op->impl->result.applied = 1;
      tx->impl->terminal = 1;
      return finish(op, op->impl->primary_rc, error);
    default:
      return finish(op, LC_ERR_PROTOCOL, error);
    }
  }
  return LC_ERR_PENDING;
}
int lc_xa_coordinator_operation_wait(lc_xa_coordinator_operation *op,
                                     lc_xa_wait *out, lc_error *error) {
  int rc;
  if (op == NULL || out == NULL || owner(op->impl->coordinator, error) != LC_OK)
    return fail(error, LC_ERR_INVALID, "XA wait requires its owner and output");
  out->fd = -1;
  out->events = 0U;
  out->deadline_ms = op->impl->deadline;
  if (op->impl->state == DONE)
    return LC_OK;
  if (op->impl->state == JOURNAL) {
    out->fd = op->impl->coordinator->impl->wake[0];
    out->events = 1U;
  } else if (op->impl->native != NULL) {
    rc = lc_xa_operation_wait(op->impl->native, out, error);
    if (rc != LC_OK)
      return rc;
    if (op->impl->transaction != NULL &&
        (out->deadline_ms == -1 ||
         op->impl->transaction->impl->renew_at < out->deadline_ms))
      out->deadline_ms = op->impl->transaction->impl->renew_at;
    if (out->fd < 0)
      out->deadline_ms = now_ms();
  } else
    out->deadline_ms =
        now_ms(); /* Immediate bounded advancement, no I/O wait. */
  return LC_OK;
}
const lc_xa_coordinator_result *
lc_xa_coordinator_operation_result(lc_xa_coordinator_operation *op) {
  return op != NULL && owner(op->impl->coordinator, NULL) == LC_OK
             ? &op->impl->result
             : NULL;
}
int lc_xa_coordinator_operation_take_transaction(
    lc_xa_coordinator_operation *op, lc_xa_transaction **out, lc_error *error) {
  if (out != NULL)
    *out = NULL;
  if (op == NULL || out == NULL ||
      owner(op->impl->coordinator, error) != LC_OK || op->impl->state != DONE ||
      op->impl->terminal_rc != LC_OK || !op->impl->creates_transaction ||
      op->impl->transaction == NULL)
    return fail(error, LC_ERR_INVALID,
                "XA operation has no successful unclaimed transaction");
  *out = op->impl->transaction;
  op->impl->transaction = NULL;
  return LC_OK;
}
int lc_xa_coordinator_operation_take_lease(lc_xa_coordinator_operation *op,
                                           lc_lease **out, lc_error *error) {
  if (out != NULL)
    *out = NULL;
  if (op == NULL || out == NULL ||
      owner(op->impl->coordinator, error) != LC_OK || op->impl->state != DONE ||
      op->impl->terminal_rc != LC_OK || op->impl->lease == NULL)
    return fail(error, LC_ERR_INVALID,
                "XA operation has no successful unclaimed Pouch lease");
  *out = op->impl->lease;
  op->impl->lease = NULL;
  return LC_OK;
}
int lc_xa_coordinator_operation_cancel(lc_xa_coordinator_operation *op,
                                       lc_error *error) {
  if (op == NULL || owner(op->impl->coordinator, error) != LC_OK)
    return fail(error, LC_ERR_INVALID, "XA cancellation requires its owner");
  if (op->impl->state == DONE)
    return LC_OK;
  op->impl->cancelled = 1;
  if (op->impl->native != NULL)
    (void)lc_xa_operation_cancel(op->impl->native, NULL);
  if (op->impl->state == JOURNAL)
    return LC_ERR_PENDING;
  return finish(op, LC_ERR_TRANSPORT, error);
}
int lc_xa_coordinator_operation_close_blocking(lc_xa_coordinator_operation *op,
                                               lc_error *error) {
  lc_xa_coordinator *c;
  if (op == NULL)
    return LC_OK;
  if (owner(op->impl->coordinator, error) != LC_OK)
    return LC_ERR_INVALID;
  c = op->impl->coordinator;
  if (op->impl->state != DONE)
    (void)lc_xa_coordinator_operation_cancel(op, NULL);
  native_close(op);
  pthread_mutex_lock(&c->impl->mutex);
  while (c->impl->job != 0)
    pthread_cond_wait(&c->impl->condition, &c->impl->mutex);
  if (op->impl->state == JOURNAL && op->impl->transaction != NULL &&
      (op->impl->journal_kind == J_BEGIN || op->impl->journal_kind == J_ADOPT ||
       op->impl->journal_kind == J_RECOVER))
    op->impl->transaction->impl->claimed = c->impl->job_snapshot.claim_acquired;
  if (c->impl->job_lease != NULL) {
    lc_lease_close(c->impl->job_lease);
    c->impl->job_lease = NULL;
  }
  pthread_mutex_unlock(&c->impl->mutex);
  c->impl->active = NULL;
  if (op->impl->registration != NULL) {
    (void)lc_xa_resource_close_blocking(op->impl->registration->resource, NULL);
    lc_free_with_allocator(NULL, op->impl->registration);
  }
  if (op->impl->entry != NULL) {
    (void)lc_xa_branch_close(op->impl->entry->branch, NULL);
    lc_free_with_allocator(NULL, op->impl->entry);
  }
  if (op->impl->lease != NULL)
    lc_lease_close(op->impl->lease);
  if (op->impl->transaction != NULL)
    transaction_release(op->impl->transaction);
  while (c->impl->closing_transactions != NULL) {
    lc_xa_transaction *closing = c->impl->closing_transactions;
    c->impl->closing_transactions = closing->impl->closing_next;
    transaction_destroy(closing);
  }
  lc_xa_snapshot_cleanup(&op->impl->snapshot);
  lc_error_cleanup(&op->impl->failure);
  lc_free_with_allocator(NULL, op->impl->acquire_ns);
  lc_free_with_allocator(NULL, op->impl->acquire_key);
  lc_free_with_allocator(NULL, op->impl->acquire_owner);
  lc_free_with_allocator(NULL, op);
  (void)lc_xa_coordinator_close_blocking(c, NULL);
  return LC_OK;
}
