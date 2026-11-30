#include "lc_api_internal.h"
#include "lc_pouch_internal.h"

#ifdef LOCKDC_POUCH_CONTAINER
#include "application_guard.h"
#include "pouch_internal.h"
#include "root.h"
#endif

int lc_client_pouch_guard_open(lc_client *self,
                               const lc_pouch_guard_options *options,
                               lc_pouch_guard **out, lc_error *error) {
  if (out)
    *out = NULL;
  if (!self || !out || !options || !options->key || !options->key[0] ||
      (options->ns && !options->ns[0]) || options->kind < LC_POUCH_GUARD_USE ||
      options->kind > LC_POUCH_GUARD_METADATA ||
      (options->exclusive != 0 && options->exclusive != 1))
    return lc_error_set(error, LC_ERR_INVALID, 0L,
                        "invalid Pouch application guard request", NULL, NULL,
                        "pouch");
#ifdef LOCKDC_POUCH_CONTAINER
  {
    lc_client_handle *client = (lc_client_handle *)self, *generation = NULL;
    const char *ns;
    ps_root *root;
    int rc;
    lc_client_handle_retain(client);
    rc = lc_client_pin_open(client, &generation, error);
    if (rc == LC_OK) {
      root = generation->pouch ? ps_pouch_state_root(generation->pouch) : NULL;
      if (root) {
        rc = lc_pouch_client_public_namespace(generation, options->ns, &ns,
                                              error);
        if (rc == LC_OK)
          rc = ps_application_guard_open(ps_root_space(root),
                                         generation->pouch->root_path, ns,
                                         options, out, error);
      } else
        rc = lc_error_set(error, LC_ERR_UNSUPPORTED, 0L,
                          "application guards require single-file Pouch", NULL,
                          NULL, "pouch");
    }
    lc_client_handle_release(generation);
    lc_client_handle_release(client);
    return rc;
  }
#else
  return lc_error_set(error, LC_ERR_UNSUPPORTED, 0L,
                      "application guards require single-file Pouch", NULL,
                      NULL, "pouch");
#endif
}

#ifndef LOCKDC_POUCH_CONTAINER
int lc_pouch_guard_check(lc_pouch_guard *self, lc_error *error) {
  (void)self;
  return lc_error_set(error, LC_ERR_UNSUPPORTED, 0L,
                      "application guards require single-file Pouch", NULL,
                      NULL, "pouch");
}

void lc_pouch_guard_close(lc_pouch_guard *self) { (void)self; }
#endif
