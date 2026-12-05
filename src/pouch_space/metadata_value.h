#ifndef POUCH_SPACE_METADATA_VALUE_H
#define POUCH_SPACE_METADATA_VALUE_H

#include "budget.h"
#include "lc_pouch_record_io.h"
#include "metadata_codec.h"

/* Immutable metadata values use one independent authenticated frame per
 * ordinary physical extent. Legacy layouts retain their existing geometry. */
int ps_metadata_value_plan(ps_space *, ps_budget_plan *, uint64_t bound,
                           lc_error *);
int ps_metadata_value_bound(ps_space *, uint64_t, uint64_t *, lc_error *);
int ps_metadata_value_size(ps_space *, uint64_t stored, uint64_t *plain,
                           lc_error *);
int ps_metadata_value_produce(ps_space *, ps_key, ps_writer *, uint64_t bound,
                              lc_pouch_crypto_producer_fn, void *, lc_error *);
int ps_metadata_value_write(ps_space *, ps_key, ps_writer *,
                            const struct iovec *, size_t, lc_error *);

/* The reader owns at most one decoded extent and borrows its pinned physical
 * reader. Finish using it before closing that physical reader. */
typedef struct ps_metadata_value_reader {
  ps_space *sealed_space;
  ps_reader *reader;
  ps_metadata_codec *codec;
  unsigned char *frame;
  unsigned char binding[44];
  uint64_t bytes, cached;
} ps_metadata_value_reader;

int ps_metadata_value_reader_init(ps_metadata_value_reader *, ps_space *,
                                  ps_key, ps_reader *, lc_error *);
int ps_metadata_value_read_at(ps_metadata_value_reader *, uint64_t, void *,
                              size_t, lc_error *);
void ps_metadata_value_reader_cleanup(ps_metadata_value_reader *);
lc_pouch_record_io ps_metadata_value_input(ps_metadata_value_reader *);

#endif
