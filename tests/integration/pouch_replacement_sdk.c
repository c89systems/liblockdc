#define _POSIX_C_SOURCE 200809L
#include <lc/lc.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static const char ns[] = "sdk.documents";
static const char document[] = "document";
static const char canceled_upload[] = "canceled-upload";

static void require(int condition, const char *message) {
  if (!condition) {
    fprintf(stderr, "%s\n", message);
    exit(EXIT_FAILURE);
  }
}

static void check(int rc, const char *action, const lc_error *error) {
  if (rc != LC_OK) {
    fprintf(stderr, "%s failed (%d): %s\n", action, rc,
            error->message ? error->message : "no detail");
    exit(EXIT_FAILURE);
  }
}

typedef struct upload {
  const char *text;
  size_t offset;
  int interrupted;
} upload;

enum upload_outcome { COMMIT, INTERRUPT, RETRY_AND_ROLLBACK };

static size_t read_chunk(void *context, void *bytes, size_t count,
                         lc_error *error) {
  upload *input = context;
  size_t remaining = strlen(input->text) - input->offset;
  if (input->interrupted && input->offset) {
    lc_error_set(error, LC_ERR_TRANSPORT, 0, "upload interrupted", NULL, NULL,
                 "test");
    return 0;
  }
  if (count > remaining)
    count = remaining;
  if (count > 5)
    count = 5;
  memcpy(bytes, input->text + input->offset, count);
  input->offset += count;
  return count;
}

static void write_document(lc_client *client, const char *key, const char *text,
                           enum upload_outcome outcome, lc_error *error) {
  lc_acquire_req request;
  lc_release_req release;
  lc_lease *lease = NULL;
  lc_source *source = NULL;
  upload input = {0};
  int rc;
  input.text = text;
  input.interrupted = outcome != COMMIT;
  lc_acquire_req_init(&request);
  request.ns = ns;
  request.key = key;
  request.owner = "sdk-consumer";
  request.ttl_seconds = 60;
  check(lc_acquire(client, &request, &lease, error), "acquire document", error);
  check(
      lc_source_from_callbacks(read_chunk, NULL, NULL, &input, &source, error),
      "open upload source", error);
  rc = lc_lease_update(lease, source, NULL, error);
  lc_source_close(source);
  if (input.interrupted) {
    require(rc == LC_ERR_TRANSPORT && input.offset == 5 && error->message &&
                strcmp(error->message, "upload interrupted") == 0,
            "expected the source to fail after its first chunk");
    lc_error_cleanup(error);
  } else {
    check(rc, "update document", error);
    require(input.offset == strlen(text), "source did not finish streaming");
  }
  if (outcome == RETRY_AND_ROLLBACK) {
    input.offset = 0;
    input.interrupted = 0;
    check(lc_source_from_callbacks(read_chunk, NULL, NULL, &input, &source,
                                   error),
          "open retry source", error);
    check(lc_lease_update(lease, source, NULL, error), "retry update", error);
    require(input.offset == strlen(text), "retry did not finish streaming");
    lc_source_close(source);
  }
  lc_release_req_init(&release);
  release.rollback = outcome != COMMIT;
  check(lc_lease_release(lease, &release, error), "release document", error);
}

static lc_version read_document(lc_client *client, const char *key,
                                const char *expected, lc_error *error) {
  lc_get_res fetched = {0};
  lc_get_opts options;
  lc_sink *sink = NULL;
  const void *bytes;
  size_t size;
  lc_version version;
  lc_get_opts_init(&options);
  options.public_read = 1;
  check(lc_sink_to_memory(&sink, error), "open download sink", error);
  check(lc_get_in_namespace(client, ns, key, &options, sink, &fetched, error),
        "read committed document", error);
  check(lc_sink_memory_bytes(sink, &bytes, &size, error),
        "get downloaded bytes", error);
  if (expected)
    require(!fetched.no_content && size == strlen(expected) &&
                memcmp(bytes, expected, size) == 0,
            "committed document body differs");
  else
    require(fetched.no_content && size == 0,
            "canceled upload published a body");
  version = fetched.version;
  lc_get_res_cleanup(&fetched);
  lc_sink_close(sink);
  return version;
}

int main(int argc, char **argv) {
  static const char original[] = "{\"text\":\"original\"}";
  static const char replacement[] = "{\"text\":\"replacement\"}";
  static const char final[] = "{\"text\":\"final\"}";
  lc_client_config config;
  lc_pouch_settings settings;
  lc_client *writer = NULL, *peer = NULL;
  lc_error error;
  lc_version version, replaced;
  char endpoint[1100], *key = NULL;
  const char *url = endpoint;
  int length;
  require(argc == 3 &&
              (!strcmp(argv[2], "durable") || !strcmp(argv[2], "nosync")),
          "pass a test directory and durable or nosync");
  length = snprintf(endpoint, sizeof(endpoint), "pouch://%s/store", argv[1]);
  require(length > 0 && (size_t)length < sizeof(endpoint), "endpoint too long");

  lc_error_init(&error);
  check(lc_pouch_crypto_generate_key_string(&key, &error), "generate store key",
        &error);
  lc_pouch_settings_init(&settings);
  settings.set_mask = LC_POUCH_SETTING_SINGLE_WRITER |
                      LC_POUCH_SETTING_DURABLE_SYNC |
                      LC_POUCH_SETTING_COMPRESSION;
  settings.single_writer = 0;
  settings.durable_sync = strcmp(argv[2], "durable") == 0;
  settings.compression = "zlib";
  lc_client_config_init(&config);
  config.pouch_settings = &settings;
  config.endpoints = &url;
  config.endpoint_count = 1;
  config.pouch_crypto_key = key;
  check(lc_client_open(&config, &writer, &error), "open writer", &error);
  check(lc_client_open(&config, &peer, &error), "open independent client",
        &error);

  write_document(writer, document, original, COMMIT, &error);
  version = read_document(peer, document, original, &error);
  write_document(peer, document, replacement, RETRY_AND_ROLLBACK, &error);
  require(read_document(writer, document, original, &error) == version,
          "interrupted replacement changed the committed version");
  write_document(writer, canceled_upload, replacement, INTERRUPT, &error);
  read_document(peer, canceled_upload, NULL, &error);
  require(read_document(writer, document, original, &error) == version,
          "interrupted upload changed another document");
  write_document(writer, document, replacement, COMMIT, &error);
  replaced = read_document(peer, document, replacement, &error);
  require(replaced > version, "successful replacement did not advance version");
  write_document(peer, document, final, COMMIT, &error);
  version = read_document(writer, document, final, &error);
  require(version > replaced, "peer replacement did not advance version");

  lc_client_close(peer);
  lc_client_close(writer);
  check(lc_client_open(&config, &peer, &error), "reopen store", &error);
  require(read_document(peer, document, final, &error) == version,
          "reopen changed the committed version");
  read_document(peer, canceled_upload, NULL, &error);
  lc_client_close(peer);
  lc_pouch_crypto_key_string_free(key);
  lc_error_cleanup(&error);
  return EXIT_SUCCESS;
}
