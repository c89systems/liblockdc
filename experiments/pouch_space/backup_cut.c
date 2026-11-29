#include "backup_cut.h"
#include "lc_api_internal.h"
#include "space_internal.h"
#include <string.h>

static int failure(lc_error *e, int code, const char *server_code,
                   const char *message) {
  return lc_error_set(e, code, 0, message, NULL, server_code, "pouch");
}

static void selected(ps_space *s, ps_backup_cut *cut) {
  memcpy(cut->identity, s->identity, sizeof(cut->identity));
  cut->generation = s->generation;
  cut->journal = s->sequence;
  cut->durable = ps_coordination_shared(s->coordination)
                     ? s->peer_durable
                     : __atomic_load_n(&s->durable_sequence, __ATOMIC_ACQUIRE);
  /* Shared cuts use canonical coordinates only. Each participant maintains
   * its own pending counter while sharing one journal and root selector. */
  cut->local = ps_coordination_shared(s->coordination)
                   ? 0
                   : __atomic_load_n(&s->pending_sequence, __ATOMIC_ACQUIRE);
}

int ps_backup_cut_equal(const ps_backup_cut *a, const ps_backup_cut *b) {
  return !memcmp(a->identity, b->identity, sizeof(a->identity)) &&
         a->generation == b->generation && a->journal == b->journal &&
         a->durable == b->durable && a->local == b->local;
}

int ps_backup_cut_capture(ps_space *s, ps_backup_cut *cut, lc_error *e) {
  ps_coordination_guard *guard;
  int rc;
  if (!s || !cut)
    return failure(e, LC_ERR_INVALID, NULL, "invalid Pouch backup cut");
  pthread_mutex_lock(&s->mutex);
  rc = ps_internal_capture_begin(s, &guard, e);
  if (rc == LC_OK)
    selected(s, cut);
  rc = ps_internal_capture_end(s, guard, rc, e);
  pthread_mutex_unlock(&s->mutex);
  return rc;
}

int ps_backup_cut_apply(ps_space *s, const ps_backup_cut *expected,
                        ps_backup_cut_fn install, void *arg, lc_error *e) {
  ps_coordination_guard *guard;
  ps_backup_cut cut;
  int rc;
  if (!s || !s->managed_root || !expected || !install)
    return failure(e, LC_ERR_INVALID, NULL, "invalid Pouch restore cut");
  pthread_mutex_lock(&s->mutex);
  rc = ps_internal_capture_begin(s, &guard, e);
  if (rc == LC_OK) {
    selected(s, &cut);
    if (!ps_backup_cut_equal(&cut, expected))
      rc = failure(e, LC_ERR_PENDING, "pouch_restore_target_changed",
                   "Pouch restore target changed during preparation");
  }
  if (rc == LC_OK)
    rc = install(s->fd, arg, e);
  rc = ps_internal_capture_end(s, guard, rc, e);
  pthread_mutex_unlock(&s->mutex);
  return rc;
}
