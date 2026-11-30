#include <setjmp.h>
#include <stdarg.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <unistd.h>

#include <cmocka.h>

#include "../support/lc_test_tmp.h"
#include "lc/lc.h"
#include "lc_api_internal.h"

#define STREAMS_TMP_PREFIX "/tmp/liblockdc-streams-"

typedef struct fake_source {
  lc_source pub;
  size_t read_count;
  size_t reset_count;
  size_t close_count;
  int error_code;
} fake_source;

typedef struct fake_sink {
  lc_sink pub;
  size_t write_count;
  size_t close_count;
  int write_result;
  int error_code;
} fake_sink;

static size_t fake_source_read(lc_source *self, void *buffer, size_t capacity,
                               lc_error *error) {
  fake_source *source;

  (void)buffer;
  (void)capacity;
  source = (fake_source *)self;
  source->read_count += 1U;
  if (source->error_code != LC_OK && error != NULL) {
    lc_error_cleanup(error);
    error->code = source->error_code;
    error->message = strdup("fake source read failed");
  }
  return 0U;
}

static int fake_source_reset(lc_source *self, lc_error *error) {
  fake_source *source;

  source = (fake_source *)self;
  source->reset_count += 1U;
  if (source->error_code != LC_OK) {
    if (error != NULL) {
      lc_error_cleanup(error);
      error->code = source->error_code;
      error->message = strdup("fake source reset failed");
    }
    return source->error_code;
  }
  return LC_OK;
}

static void fake_source_close(lc_source *self) {
  fake_source *source;

  source = (fake_source *)self;
  source->close_count += 1U;
}

static int fake_sink_write(lc_sink *self, const void *bytes, size_t count,
                           lc_error *error) {
  fake_sink *sink;

  (void)bytes;
  (void)count;
  sink = (fake_sink *)self;
  sink->write_count += 1U;
  if (!sink->write_result && sink->error_code != LC_OK && error != NULL) {
    lc_error_cleanup(error);
    error->code = sink->error_code;
    error->message = strdup("fake sink write failed");
  }
  return sink->write_result;
}

static void fake_sink_close(lc_sink *self) {
  fake_sink *sink;

  sink = (fake_sink *)self;
  sink->close_count += 1U;
}

static void test_copy_memory_source_to_memory_sink(void **state) {
  static const char payload[] = "hello stream";
  lc_source *source;
  lc_sink *sink;
  lc_error error;
  const void *bytes;
  size_t length;
  size_t written;
  int rc;

  (void)state;
  source = NULL;
  sink = NULL;
  bytes = NULL;
  length = 0U;
  written = 0U;
  lc_error_init(&error);

  rc = lc_source_from_memory(payload, sizeof(payload) - 1U, &source, &error);
  assert_int_equal(rc, LC_OK);
  rc = lc_sink_to_memory(&sink, &error);
  assert_int_equal(rc, LC_OK);
  assert_false(sink->is_discard(sink));

  rc = lc_copy(source, sink, &written, &error);
  assert_int_equal(rc, LC_OK);
  assert_int_equal(written, sizeof(payload) - 1U);

  rc = sink->memory_bytes(sink, &bytes, &length, &error);
  assert_int_equal(rc, LC_OK);
  assert_int_equal(length, sizeof(payload) - 1U);
  assert_memory_equal(bytes, payload, sizeof(payload) - 1U);

  lc_source_close(source);
  lc_sink_close(sink);
  lc_error_cleanup(&error);
}

static void test_copy_memory_source_to_discard_sink(void **state) {
  static const char payload[] = "discarded stream payload";
  lc_source *source;
  lc_sink *sink;
  lc_error error;
  size_t written;
  int rc;

  (void)state;
  source = NULL;
  sink = NULL;
  written = 0U;
  lc_error_init(&error);

  rc = lc_source_from_memory(payload, sizeof(payload) - 1U, &source, &error);
  assert_int_equal(rc, LC_OK);
  rc = lc_sink_to_discard(&sink, &error);
  assert_int_equal(rc, LC_OK);
  assert_true(lc_sink_is_discard(sink));
  assert_true(sink->is_discard(sink));

  rc = lc_copy(source, sink, &written, &error);
  assert_int_equal(rc, LC_OK);
  assert_int_equal(written, sizeof(payload) - 1U);

  {
    const void *bytes = NULL;
    size_t length = 0U;

    assert_int_equal(sink->memory_bytes(sink, &bytes, &length, &error),
                     LC_ERR_INVALID);
  }

  lc_source_close(source);
  lc_sink_close(sink);
  lc_error_cleanup(&error);
}

static void test_copy_clears_a_prior_error_on_clean_eof(void **state) {
  static const char payload[] = "clean stream";
  lc_source *source;
  lc_sink *sink;
  lc_error error;
  size_t written;
  int rc;

  (void)state;
  source = NULL;
  sink = NULL;
  written = 0U;
  lc_error_init(&error);
  rc = lc_source_from_memory(payload, sizeof(payload) - 1U, &source, &error);
  assert_int_equal(rc, LC_OK);
  rc = lc_sink_to_discard(&sink, &error);
  assert_int_equal(rc, LC_OK);
  rc = lc_error_set(&error, LC_ERR_INVALID, 0L, "previous failure", NULL, NULL,
                    NULL);
  assert_int_equal(rc, LC_ERR_INVALID);

  rc = lc_copy(source, sink, &written, &error);
  assert_int_equal(rc, LC_OK);
  assert_int_equal(written, sizeof(payload) - 1U);
  assert_int_equal(error.code, LC_OK);

  lc_source_close(source);
  lc_sink_close(sink);
  lc_error_cleanup(&error);
}

static void test_copy_propagates_source_error_code(void **state) {
  fake_source source;
  fake_sink sink;
  lc_error error;
  int rc;

  (void)state;
  memset(&source, 0, sizeof(source));
  memset(&sink, 0, sizeof(sink));
  lc_error_init(&error);
  source.pub.read = fake_source_read;
  source.pub.reset = fake_source_reset;
  source.pub.close = fake_source_close;
  source.error_code = LC_ERR_PROTOCOL;
  sink.pub.write = fake_sink_write;
  sink.pub.close = fake_sink_close;
  sink.write_result = 1;

  rc = lc_copy(&source.pub, &sink.pub, NULL, &error);
  assert_int_equal(rc, LC_ERR_PROTOCOL);
  assert_int_equal(error.code, LC_ERR_PROTOCOL);
  assert_int_equal(source.read_count, 1U);
  assert_int_equal(sink.write_count, 0U);

  lc_error_cleanup(&error);
}

static void
test_copy_returns_transport_when_sink_write_fails_without_error(void **state) {
  static const char payload[] = "hello";
  lc_source *source;
  fake_sink sink;
  lc_error error;
  int rc;

  (void)state;
  source = NULL;
  memset(&sink, 0, sizeof(sink));
  lc_error_init(&error);
  rc = lc_source_from_memory(payload, sizeof(payload) - 1U, &source, &error);
  assert_int_equal(rc, LC_OK);
  sink.pub.write = fake_sink_write;
  sink.pub.close = fake_sink_close;
  sink.write_result = 0;

  rc = lc_copy(source, &sink.pub, NULL, &error);
  assert_int_equal(rc, LC_ERR_TRANSPORT);
  assert_int_equal(sink.write_count, 1U);

  lc_source_close(source);
  lc_error_cleanup(&error);
}

static void test_source_from_memory_can_reset_and_reread(void **state) {
  static const char json_text[] = "{\"kind\":\"example\",\"n\":42}";
  lc_source *source;
  lc_error error;
  char first[64];
  char second[64];
  size_t first_n;
  size_t second_n;
  size_t chunk;
  int rc;

  (void)state;
  source = NULL;
  first_n = 0U;
  second_n = 0U;
  lc_error_init(&error);

  rc =
      lc_source_from_memory(json_text, sizeof(json_text) - 1U, &source, &error);
  assert_int_equal(rc, LC_OK);

  do {
    chunk =
        source->read(source, first + first_n, sizeof(first) - first_n, &error);
    first_n += chunk;
  } while (chunk > 0U);
  assert_int_equal(error.code, LC_OK);
  assert_int_equal(first_n, sizeof(json_text) - 1U);
  assert_memory_equal(first, json_text, sizeof(json_text) - 1U);

  rc = source->reset(source, &error);
  assert_int_equal(rc, LC_OK);

  do {
    chunk = source->read(source, second + second_n, sizeof(second) - second_n,
                         &error);
    second_n += chunk;
  } while (chunk > 0U);
  assert_int_equal(error.code, LC_OK);
  assert_int_equal(second_n, sizeof(json_text) - 1U);
  assert_memory_equal(second, json_text, sizeof(json_text) - 1U);

  lc_source_close(source);
  lc_error_cleanup(&error);
}

static void test_source_constructors_reject_invalid_arguments(void **state) {
  lc_error error;
  lc_source *source;
  int rc;

  (void)state;
  source = NULL;
  lc_error_init(&error);

  rc = lc_source_from_memory("{}", 2U, NULL, &error);
  assert_int_equal(rc, LC_ERR_INVALID);
  assert_int_equal(error.code, LC_ERR_INVALID);

  lc_error_cleanup(&error);
  lc_error_init(&error);
  rc = lc_source_from_file(NULL, &source, &error);
  assert_int_equal(rc, LC_ERR_INVALID);
  assert_int_equal(error.code, LC_ERR_INVALID);

  lc_error_cleanup(&error);
  lc_error_init(&error);
}

static void test_file_constructors_report_transport_failures(void **state) {
  lc_source *source;
  lc_sink *sink;
  lc_error error;
  char template_dir[] = "/tmp/liblockdc-streams-XXXXXX";
  char temp_dir[sizeof(template_dir)];
  int rc;

  (void)state;
  source = NULL;
  sink = NULL;
  lc_error_init(&error);

  rc = lc_source_from_file("/definitely/missing/liblockdc.json", &source,
                           &error);
  assert_int_equal(rc, LC_ERR_TRANSPORT);
  assert_int_equal(error.code, LC_ERR_TRANSPORT);
  assert_null(source);

  assert_true(lc_test_tmp_mkdtemp(template_dir, temp_dir, sizeof(temp_dir),
                                  STREAMS_TMP_PREFIX));
  lc_error_cleanup(&error);
  lc_error_init(&error);
  rc = lc_sink_to_file(temp_dir, &sink, &error);
  assert_int_equal(rc, LC_ERR_TRANSPORT);
  assert_int_equal(error.code, LC_ERR_TRANSPORT);
  assert_null(sink);
  lc_test_tmp_cleanup_path(temp_dir, STREAMS_TMP_PREFIX);

  lc_error_cleanup(&error);
}

static void test_close_helpers_accept_null(void **state) {
  (void)state;
  lc_client_close(NULL);
  lc_lease_close(NULL);
  lc_message_close(NULL);
  lc_source_close(NULL);
  lc_sink_close(NULL);
}

static void test_file_source_opens_sparse_file_above_two_gib(void **state) {
  char path[] = STREAMS_TMP_PREFIX "large-XXXXXX";
  char bytes[4];
  lc_source *source = NULL;
  lc_error error;
  int fd;

  (void)state;
  lc_error_init(&error);
  fd = lc_test_tmp_mkstemp(path, STREAMS_TMP_PREFIX);
  assert_true(fd >= 0);
  assert_int_equal(write(fd, "wide", sizeof(bytes)), sizeof(bytes));
  /* A sparse extent exercises large-file open without writing or reading
   * gigabytes. The public source must still consume only the requested chunk.
   */
  assert_int_equal(ftruncate(fd, (off_t)(((uint64_t)1U << 31) + 4U)), 0);
  assert_int_equal(close(fd), 0);
  assert_int_equal(lc_source_from_file(path, &source, &error), LC_OK);
  assert_int_equal(source->read(source, bytes, sizeof(bytes), &error),
                   sizeof(bytes));
  assert_memory_equal(bytes, "wide", sizeof(bytes));
  assert_int_equal(source->reset(source, &error), LC_OK);
  assert_int_equal(source->read(source, bytes, sizeof(bytes), &error),
                   sizeof(bytes));
  assert_memory_equal(bytes, "wide", sizeof(bytes));
  lc_source_close(source);
  lc_test_tmp_cleanup_path(path, STREAMS_TMP_PREFIX);
  lc_error_cleanup(&error);
}

static void test_stream_free_functions_share_receiver_state(void **state) {
  lc_source *source = NULL;
  lc_sink *sink = NULL;
  lc_error error;
  const void *bytes;
  size_t length;
  char buffer[3];

  (void)state;
  lc_error_init(&error);
  assert_int_equal(lc_source_from_memory("abc", 3U, &source, &error), LC_OK);
  assert_int_equal(lc_sink_to_memory(&sink, &error), LC_OK);

  assert_int_equal(lc_source_read(source, buffer, 1U, &error), 1U);
  assert_true(sink->write(sink, buffer, 1U, &error));
  assert_int_equal(source->read(source, buffer, 2U, &error), 2U);
  assert_true(lc_sink_write(sink, buffer, 2U, &error));
  assert_int_equal(lc_source_read(source, buffer, sizeof(buffer), &error), 0U);
  assert_int_equal(error.code, LC_OK);

  assert_int_equal(lc_source_reset(source, &error), LC_OK);
  assert_int_equal(source->read(source, buffer, sizeof(buffer), &error), 3U);
  assert_memory_equal(buffer, "abc", sizeof(buffer));
  assert_int_equal(source->reset(source, &error), LC_OK);
  assert_int_equal(lc_source_read(source, buffer, sizeof(buffer), &error), 3U);
  assert_memory_equal(buffer, "abc", sizeof(buffer));

  assert_int_equal(lc_sink_memory_bytes(sink, &bytes, &length, &error), LC_OK);
  assert_int_equal(length, 3U);
  assert_memory_equal(bytes, "abc", length);
  source->close(source);
  lc_sink_close(sink);
  lc_error_cleanup(&error);
}

static void test_stream_free_functions_propagate_errors(void **state) {
  fake_source source = {0};
  fake_sink sink = {0};
  lc_error error;
  char byte = 'x';

  (void)state;
  lc_error_init(&error);
  source.pub.read = fake_source_read;
  assert_int_equal(lc_source_read(NULL, &byte, 1U, &error), 0U);
  assert_int_equal(error.code, LC_ERR_INVALID);
  assert_int_equal(lc_source_reset(&source.pub, &error), LC_ERR_INVALID);
  assert_false(lc_sink_write(&sink.pub, &byte, 1U, &error));
  assert_int_equal(error.code, LC_ERR_INVALID);

  source.pub.reset = fake_source_reset;
  source.error_code = LC_ERR_TRANSPORT;
  assert_int_equal(lc_source_read(&source.pub, &byte, 1U, &error), 0U);
  assert_int_equal(error.code, LC_ERR_TRANSPORT);
  assert_int_equal(source.read_count, 1U);
  assert_int_equal(lc_source_reset(&source.pub, &error), LC_ERR_TRANSPORT);
  assert_int_equal(error.code, LC_ERR_TRANSPORT);
  assert_int_equal(source.reset_count, 1U);

  sink.pub.write = fake_sink_write;
  sink.error_code = LC_ERR_TRANSPORT;
  assert_false(lc_sink_write(&sink.pub, &byte, 1U, &error));
  assert_int_equal(error.code, LC_ERR_TRANSPORT);
  assert_int_equal(sink.write_count, 1U);
  lc_error_cleanup(&error);
}

static void test_copy_rejects_null_endpoints(void **state) {
  lc_error error;
  int rc;

  (void)state;
  lc_error_init(&error);

  rc = lc_copy(NULL, NULL, NULL, &error);
  assert_int_equal(rc, LC_ERR_INVALID);
  assert_int_equal(error.code, LC_ERR_INVALID);

  lc_error_cleanup(&error);
}

static void test_sink_memory_bytes_rejects_invalid_arguments(void **state) {
  fake_sink public_sink;
  lc_sink *sink;
  lc_error error;
  const void *bytes;
  size_t length;
  int rc;

  (void)state;
  sink = NULL;
  bytes = NULL;
  length = 0U;
  lc_error_init(&error);
  memset(&public_sink, 0, sizeof(public_sink));
  public_sink.pub.write = fake_sink_write;
  public_sink.pub.close = fake_sink_close;

  rc = lc_sink_to_memory(&sink, &error);
  assert_int_equal(rc, LC_OK);
  assert_false(lc_sink_is_discard(sink));
  assert_false(lc_sink_is_discard(&public_sink.pub));
  assert_false(lc_sink_is_discard(NULL));

  rc = lc_sink_memory_bytes(NULL, &bytes, &length, &error);
  assert_int_equal(rc, LC_ERR_INVALID);
  rc = lc_sink_memory_bytes(sink, NULL, &length, &error);
  assert_int_equal(rc, LC_ERR_INVALID);
  rc = lc_sink_memory_bytes(sink, &bytes, NULL, &error);
  assert_int_equal(rc, LC_ERR_INVALID);
  rc = lc_sink_memory_bytes(&public_sink.pub, &bytes, &length, &error);
  assert_int_equal(rc, LC_ERR_INVALID);

  lc_sink_close(sink);
  assert_int_equal(lc_sink_to_fd(STDOUT_FILENO, &sink, &error), LC_OK);
  assert_false(sink->is_discard(sink));
  assert_int_equal(sink->memory_bytes(sink, &bytes, &length, &error),
                   LC_ERR_INVALID);

  lc_sink_close(sink);
  lc_error_cleanup(&error);
}

static void test_message_writes_single_pass_stream_payload(void **state) {
  static const char payload[] = "stream payload";
  lc_engine_dequeue_response delivery;
  lc_stream_pipe *pipe;
  lc_source *source;
  lc_message *message;
  lc_sink *sink;
  lc_error error;
  const void *bytes;
  size_t length;
  int rc;

  (void)state;
  pipe = NULL;
  source = NULL;
  message = NULL;
  sink = NULL;
  bytes = NULL;
  length = 0U;
  memset(&delivery, 0, sizeof(delivery));
  lc_error_init(&error);

  rc = lc_stream_pipe_open(64U, NULL, &source, &pipe, &error);
  assert_int_equal(rc, LC_OK);
  rc = lc_stream_pipe_write(pipe, payload, sizeof(payload) - 1U, &error);
  assert_int_equal(rc, LC_OK);
  lc_stream_pipe_finish(pipe);
  pipe = NULL;

  message = lc_message_new(NULL, &delivery, source, NULL);
  assert_non_null(message);
  source = NULL;
  rc = lc_sink_to_memory(&sink, &error);
  assert_int_equal(rc, LC_OK);
  rc = lc_message_write_payload(message, sink, NULL, &error);
  assert_int_equal(rc, LC_OK);
  rc = lc_sink_memory_bytes(sink, &bytes, &length, &error);
  assert_int_equal(rc, LC_OK);
  assert_int_equal(length, sizeof(payload) - 1U);
  assert_memory_equal(bytes, payload, sizeof(payload) - 1U);

  rc = lc_message_rewind_payload(message, &error);
  assert_int_equal(rc, LC_ERR_INVALID);

  lc_sink_close(sink);
  lc_message_close(message);
  lc_error_cleanup(&error);
}

int main(void) {
  const struct CMUnitTest tests[] = {
      cmocka_unit_test(test_copy_memory_source_to_memory_sink),
      cmocka_unit_test(test_copy_memory_source_to_discard_sink),
      cmocka_unit_test(test_copy_clears_a_prior_error_on_clean_eof),
      cmocka_unit_test(test_copy_propagates_source_error_code),
      cmocka_unit_test(
          test_copy_returns_transport_when_sink_write_fails_without_error),
      cmocka_unit_test(test_source_from_memory_can_reset_and_reread),
      cmocka_unit_test(test_source_constructors_reject_invalid_arguments),
      cmocka_unit_test(test_file_constructors_report_transport_failures),
      cmocka_unit_test(test_file_source_opens_sparse_file_above_two_gib),
      cmocka_unit_test(test_close_helpers_accept_null),
      cmocka_unit_test(test_stream_free_functions_share_receiver_state),
      cmocka_unit_test(test_stream_free_functions_propagate_errors),
      cmocka_unit_test(test_copy_rejects_null_endpoints),
      cmocka_unit_test(test_sink_memory_bytes_rejects_invalid_arguments),
      cmocka_unit_test(test_message_writes_single_pass_stream_payload),
  };

  return cmocka_run_group_tests(tests, NULL, NULL);
}
