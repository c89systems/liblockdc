#ifndef POUCH_SPACE_WORKSPACE_IO_H
#define POUCH_SPACE_WORKSPACE_IO_H

#include "space.h"

/* Private, exclusive scratch storage. The caller keeps this I/O alive until
 * the workspace closes. Its key scope exists only in memory. */
int ps_workspace_io_open(const struct lc_pouch_crypto *, ps_io *, lc_error *);
void ps_workspace_io_close(ps_io *);

#endif
