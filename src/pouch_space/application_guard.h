#ifndef POUCH_SPACE_APPLICATION_GUARD_H
#define POUCH_SPACE_APPLICATION_GUARD_H
#include "space.h"

int ps_application_guard_open(ps_space *, const char *path, const char *ns,
                              const lc_pouch_guard_options *, lc_pouch_guard **,
                              lc_error *);
int ps_application_guard_replace(int original, const char *candidate,
                                 const char *path, int force, lc_error *);

#endif
