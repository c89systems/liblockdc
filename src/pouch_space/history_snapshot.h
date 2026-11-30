#ifndef POUCH_SPACE_HISTORY_SNAPSHOT_H
#define POUCH_SPACE_HISTORY_SNAPSHOT_H

#include "lc_pouch.h"

int ps_history_snapshot_open(lc_pouch *, const char *, lc_history_snapshot **,
                             lc_index_seq *, lc_error *);
void ps_history_snapshot_close(lc_history_snapshot *);

#endif
