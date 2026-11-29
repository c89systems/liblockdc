#include "lc_api_internal.h"
#include "lc_pouch_internal.h"
#include <string.h>

#ifdef LOCKDC_POUCH_CONTAINER
#include "pouch_internal.h"

struct lc_pouch_follow {
  lc_client_handle *current;
  lc_pouch_settings settings;
  pthread_cond_t changed;
  pthread_t opener;
  int opening;
};

/* Synchronizes weak links from concrete generations to their public client
 * without imposing a lock order on the two client lifecycle mutexes. */
static pthread_mutex_t parent_mutex = PTHREAD_MUTEX_INITIALIZER;

static void set_parent(lc_client_handle *generation, lc_client_handle *parent) {
  pthread_mutex_lock(&parent_mutex);
  generation->pouch_parent = parent;
  pthread_mutex_unlock(&parent_mutex);
}

lc_client_handle *lc_client_pouch_parent(lc_client_handle *generation) {
  lc_client_handle *parent;
  lc_client_handle *retained = NULL;
  pthread_mutex_lock(&parent_mutex);
  parent = generation->pouch_parent;
  if (parent) {
    pthread_mutex_lock(&parent->lifecycle_mutex);
    if (parent->refcount != 0 && !parent->close_requested) {
      ++parent->refcount;
      retained = parent;
    }
    pthread_mutex_unlock(&parent->lifecycle_mutex);
  }
  pthread_mutex_unlock(&parent_mutex);
  return retained;
}

static int failure(lc_error *e, int code, const char *message,
                   const char *reason) {
  return lc_error_set(e, code, 0, message, NULL, reason, "pouch");
}

static int replaced(lc_pouch *pouch) {
  lc_error e = {0};
  int changed =
      pouch->storage.ops->check(pouch->storage.context, &e) != LC_OK &&
      e.server_code && !strcmp(e.server_code, "pouch_root_replaced");
  lc_error_cleanup(&e);
  return changed;
}

static int reopen_runtime(void *arg, const char *path, const lc_allocator *a,
                          const lc_pouch_open_options *logical, lc_pouch **out,
                          lc_error *e) {
  lc_pouch *previous = arg;
  ps_pouch_state_options options = {0};
  (void)path;
  options.logical = *logical;
  options.logical.compression = NULL;
  options.logical.crypto_generate_key_file = 0;
  options.crypto_source = previous->crypto;
  options.grow_on_write = 1;
  return ps_pouch_state_open(previous->root_path, 0, a, &options, out, e);
}

static int reopen(lc_client_handle *client, lc_client_handle *previous,
                  lc_client **next, lc_error *e) {
  lc_client_config config;
  lc_client_config_init(&config);
  config.endpoints = (const char *const *)client->endpoints;
  config.endpoint_count = client->endpoint_count;
  config.default_namespace = client->default_namespace;
  config.logger = client->base_logger;
  config.disable_logger_sys_field = client->disable_logger_sys_field;
  config.allocator = client->allocator;
  config.timeout_ms = client->timeout_ms;
  config.http_json_response_limit_bytes =
      client->http_json_response_limit_bytes;
  config.pouch_settings = &client->pouch_follow->settings;
  return lc_client_open_with_pouch_factory(&config, reopen_runtime,
                                           previous->pouch, next, e);
}

static void stop_generation(lc_client_handle *generation) {
  pthread_mutex_lock(&generation->lifecycle_mutex);
  generation->close_requested = 1;
  pthread_mutex_unlock(&generation->lifecycle_mutex);
}

static void release_generation(lc_client_handle *generation) {
  if (!generation)
    return;
  set_parent(generation, NULL);
  lc_client_handle_release(generation);
}

static int pin_generation(lc_client_handle *client, int require_open,
                          lc_client_handle **out, lc_error *e) {
  struct lc_pouch_follow *f;
  lc_client_handle *previous = NULL;
  lc_client *next = NULL;
  int rc = LC_OK;
  *out = NULL;
  if (!client)
    return failure(e, LC_ERR_INVALID, "Pouch operation requires a client",
                   NULL);
  f = client->pouch_follow;
  if (!f) {
    lc_client_handle_retain(client);
    *out = client;
    return LC_OK;
  }

  pthread_mutex_lock(&client->lifecycle_mutex);
  while (f->opening && (!require_open || !client->close_requested)) {
    if (pthread_equal(f->opener, pthread_self())) {
      pthread_mutex_unlock(&client->lifecycle_mutex);
      return failure(e, LC_ERR_PENDING, "Pouch client is reopening its root",
                     "pouch_root_reopening");
    }
    pthread_cond_wait(&f->changed, &client->lifecycle_mutex);
  }
  if (require_open && client->close_requested) {
    pthread_mutex_unlock(&client->lifecycle_mutex);
    return failure(e, LC_ERR_INVALID, "Pouch client is closed", NULL);
  }
  if (!replaced(f->current->pouch)) {
    *out = f->current;
    lc_client_handle_retain(*out);
    pthread_mutex_unlock(&client->lifecycle_mutex);
    return LC_OK;
  }
  f->opening = 1;
  f->opener = pthread_self();
  previous = f->current;
  pthread_mutex_unlock(&client->lifecycle_mutex);

  rc = reopen(client, previous, &next, e);
  if (rc == LC_OK)
    set_parent((lc_client_handle *)next, client);

  pthread_mutex_lock(&client->lifecycle_mutex);
  if (rc == LC_OK && (!require_open || !client->close_requested)) {
    f->current = (lc_client_handle *)next;
    f->current->pouch_generation = previous->pouch_generation + 1;
    *out = f->current;
    lc_client_handle_retain(*out);
  }
  f->opening = 0;
  pthread_cond_broadcast(&f->changed);
  pthread_mutex_unlock(&client->lifecycle_mutex);
  if (*out)
    release_generation(previous);
  else if (next) {
    release_generation((lc_client_handle *)next);
    rc = failure(e, LC_ERR_INVALID, "Pouch client is closed", NULL);
  }
  return rc;
}

int lc_client_pin_current(lc_client_handle *client, lc_client_handle **out,
                          lc_error *e) {
  return pin_generation(client, 0, out, e);
}

int lc_client_pin_open(lc_client_handle *client, lc_client_handle **out,
                       lc_error *e) {
  return pin_generation(client, 1, out, e);
}

#include "lc_pouch_follow_methods.inc"

static int copy_settings(lc_client_handle *client,
                         const lc_pouch_settings *source, lc_error *e) {
  lc_pouch_settings *settings = &client->pouch_follow->settings;
  if (!source)
    return LC_OK;
  *settings = *source;
  /* The open generation retains the resolved key and compression policy. */
  settings->set_mask &= ~(
      LC_POUCH_SETTING_CRYPTO_KEY | LC_POUCH_SETTING_CRYPTO_KEY_FILE |
      LC_POUCH_SETTING_CRYPTO_GENERATE_KEY_FILE | LC_POUCH_SETTING_COMPRESSION);
  settings->crypto_key = settings->crypto_key_file = settings->compression =
      NULL;
  settings->query_engine = settings->query_fallback_engine = NULL;
  if (settings->set_mask & LC_POUCH_SETTING_QUERY_ENGINE)
    settings->query_engine =
        lc_strdup_with_allocator(&client->allocator, source->query_engine);
  if (settings->set_mask & LC_POUCH_SETTING_QUERY_FALLBACK_ENGINE)
    settings->query_fallback_engine = lc_strdup_with_allocator(
        &client->allocator, source->query_fallback_engine);
  if (((settings->set_mask & LC_POUCH_SETTING_QUERY_ENGINE) &&
       !settings->query_engine) ||
      ((settings->set_mask & LC_POUCH_SETTING_QUERY_FALLBACK_ENGINE) &&
       !settings->query_fallback_engine))
    return failure(e, LC_ERR_NOMEM, "cannot retain Pouch reopen policy", NULL);
  return LC_OK;
}

void lc_client_follow_release(lc_client_handle *client) {
  struct lc_pouch_follow *f = client->pouch_follow;
  if (!f)
    return;
  release_generation(f->current);
  pthread_cond_destroy(&f->changed);
  lc_free_with_allocator(&client->allocator, (void *)f->settings.query_engine);
  lc_free_with_allocator(&client->allocator,
                         (void *)f->settings.query_fallback_engine);
  lc_free_with_allocator(&client->allocator, f);
}

void lc_client_follow_stop_streams(lc_client_handle *client) {
  if (!client->pouch_follow)
    return;
  pthread_mutex_lock(&client->lifecycle_mutex);
  stop_generation(client->pouch_follow->current);
  pthread_cond_broadcast(&client->pouch_follow->changed);
  pthread_mutex_unlock(&client->lifecycle_mutex);
}

int lc_client_follow_pouch(const lc_client_config *config, lc_client **out,
                           lc_error *e) {
  lc_client_handle *initial = (lc_client_handle *)*out;
  lc_client_handle *client;
  struct lc_pouch_follow *f;
  const lc_allocator *a = &initial->allocator;
  int rc;
  if (!initial->is_pouch || !ps_pouch_state_root(initial->pouch))
    return LC_OK;
  *out = NULL;
  client = lc_calloc_with_allocator(a, 1, sizeof(*client));
  f = lc_calloc_with_allocator(a, 1, sizeof(*f));
  if (!client || !f) {
    rc = failure(e, LC_ERR_NOMEM, "cannot allocate Pouch root session", NULL);
    goto fail;
  }
  if (pthread_mutex_init(&client->lifecycle_mutex, NULL) != 0) {
    rc = failure(e, LC_ERR_TRANSPORT, "cannot initialize Pouch root session",
                 NULL);
    goto fail;
  }
  if (pthread_cond_init(&f->changed, NULL) != 0) {
    pthread_mutex_destroy(&client->lifecycle_mutex);
    rc = failure(e, LC_ERR_TRANSPORT, "cannot initialize Pouch reopen wait",
                 NULL);
    goto fail;
  }
  client->allocator = *a;
  client->lifecycle_mutex_initialized = 1;
  client->refcount = 1;
  client->is_pouch = 1;
  client->pouch_follow = f;
  f->current = initial;
  initial->pouch_generation = 1;
  client->base_logger = initial->base_logger;
  client->logger = initial->base_logger;
  client->disable_logger_sys_field = initial->disable_logger_sys_field;
  client->timeout_ms = initial->timeout_ms;
  client->http_json_response_limit_bytes =
      initial->http_json_response_limit_bytes;
  client->endpoint_count = 1;
  client->endpoints =
      lc_calloc_with_allocator(a, 1, sizeof(*client->endpoints));
  if (client->endpoints)
    client->endpoints[0] = lc_strdup_with_allocator(a, initial->endpoints[0]);
  client->default_namespace =
      lc_strdup_with_allocator(a, initial->default_namespace);
  if (!client->endpoints || !client->endpoints[0] ||
      (initial->default_namespace && !client->default_namespace))
    rc = failure(e, LC_ERR_NOMEM, "cannot retain Pouch client endpoint", NULL);
  else
    rc = copy_settings(client, config->pouch_settings, e);
  if (rc != LC_OK) {
    lc_client_handle_release(client);
    return rc;
  }
  client->pub = initial->pub;
  client->pub.default_namespace = client->default_namespace;
  client->pub.impl = client;
  bind_follow_methods(&client->pub);
  *out = &client->pub;
  set_parent(initial, client);
  return LC_OK;

fail:
  lc_free_with_allocator(a, f);
  lc_free_with_allocator(a, client);
  lc_client_close(&initial->pub);
  return rc;
}
#else
int lc_client_follow_pouch(const lc_client_config *config, lc_client **out,
                           lc_error *e) {
  (void)config;
  (void)out;
  (void)e;
  return LC_OK;
}

int lc_client_pin_current(lc_client_handle *client, lc_client_handle **out,
                          lc_error *e) {
  (void)e;
  lc_client_handle_retain(client);
  *out = client;
  return LC_OK;
}

int lc_client_pin_open(lc_client_handle *client, lc_client_handle **out,
                       lc_error *e) {
  return lc_client_pin_current(client, out, e);
}

void lc_client_follow_release(lc_client_handle *client) { (void)client; }
void lc_client_follow_stop_streams(lc_client_handle *client) { (void)client; }
lc_client_handle *lc_client_pouch_parent(lc_client_handle *generation) {
  (void)generation;
  return NULL;
}
#endif
