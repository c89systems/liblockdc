#define _POSIX_C_SOURCE 200809L
#include "lc_api_internal.h"
#include "namespace.h"
#include "pouch_internal.h"
#include "root.h"
#include <errno.h>
#include <lc/lc.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static lc_error error;

static size_t dimension(const char *value) {
  char *end = NULL;
  unsigned long parsed;
  errno = 0;
  parsed = strtoul(value, &end, 10);
  if (errno != 0 || end == value || *end != '\0' || *value == '-' ||
      parsed == 0 || parsed > 1000000UL) {
    fprintf(stderr, "Fixture dimensions must be integers in [1, 1000000]\n");
    exit(2);
  }
  return (size_t)parsed;
}

static void check(int rc) {
  if (rc != LC_OK) {
    fprintf(stderr, "Pouch operation failed (%d): %s\n", rc,
            error.message != NULL ? error.message : "no detail");
    exit(1);
  }
}

static double sample(const char *phase) {
  struct timespec wall;
  struct timespec cpu;
  double bytes = 0, calls = 0, resident_kib = 0, peak_resident_kib = 0;
  char line[128];
  FILE *fp = fopen("/proc/self/io", "r");
  if (fp == NULL) {
    perror("/proc/self/io");
    exit(1);
  }
  while (fgets(line, sizeof(line), fp) != NULL) {
    if (sscanf(line, "rchar: %lf", &bytes) == 1) {
      continue;
    }
    (void)sscanf(line, "syscr: %lf", &calls);
  }
  fclose(fp);
  fp = fopen("/proc/self/status", "r");
  if (fp == NULL) {
    perror("/proc/self/status");
    exit(1);
  }
  while (fgets(line, sizeof(line), fp) != NULL) {
    if (sscanf(line, "VmRSS: %lf kB", &resident_kib) == 1) {
      continue;
    }
    (void)sscanf(line, "VmHWM: %lf kB", &peak_resident_kib);
  }
  fclose(fp);
  if (clock_gettime(CLOCK_MONOTONIC, &wall) != 0 ||
      clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &cpu) != 0) {
    perror("clock_gettime");
    exit(1);
  }
  printf("%s %.9f %.9f %.0f %.0f %.0f %.0f\n", phase,
         (double)wall.tv_sec + (double)wall.tv_nsec / 1e9,
         (double)cpu.tv_sec + (double)cpu.tv_nsec / 1e9, bytes, calls,
         resident_kib * 1024.0, peak_resident_kib * 1024.0);
  fflush(stdout);
  return bytes;
}

static void check_segments(lc_client *client, size_t namespaces,
                           size_t expected) {
  lc_client_handle *runtime = NULL;
  size_t i;
  check(lc_client_pin_current((lc_client_handle *)client, &runtime, &error));
  for (i = 0; i < namespaces; ++i) {
    char name[64];
    ps_namespace *bound = NULL;
    ps_namespace_status status;
    snprintf(name, sizeof(name), "namespace-%lu", (unsigned long)i);
    check(ps_root_namespace_acquire(ps_pouch_state_root(runtime->pouch), name,
                                    0, &bound, &error));
    check(ps_namespace_status_get(bound, &status, &error));
    ps_namespace_release(bound);
    if (status.bound_segments != expected) {
      fprintf(stderr, "%s has %lu bound segments; expected %lu\n", name,
              (unsigned long)status.bound_segments, (unsigned long)expected);
      exit(1);
    }
  }
  lc_client_handle_release(runtime);
}

static int within_read_limit(const char *phase, double bytes, double limit) {
  if (bytes <= limit)
    return 1;
  fprintf(stderr, "%s read %.0f bytes; limit %.0f\n", phase, bytes, limit);
  return 0;
}

int main(int argc, char **argv) {
  lc_client_config config;
  lc_client *client = NULL;
  const char *endpoint;
  size_t keys, updates, namespaces, i, total;
  double before, first = 0, after, startup_limit = 0, total_limit = 0;
  int seed;
  int open_only;
  open_only = argc == 4 && strcmp(argv[1], "open") == 0;
  if (open_only) {
    const char *key;
    lc_error_init(&error);
    lc_client_config_init(&config);
    endpoint = argv[2];
    config.endpoints = &endpoint;
    config.endpoint_count = 1;
    if (strcmp(argv[3], "-") != 0) {
      key = getenv(argv[3]);
      if (key == NULL || *key == '\0') {
        fprintf(stderr, "Pouch key environment variable is not set: %s\n",
                argv[3]);
        return 2;
      }
      config.pouch_crypto_key = key;
    }
    sample("before");
    check(lc_client_open(&config, &client, &error));
    sample("open");
    client->close(client);
    sample("close");
    lc_error_cleanup(&error);
    return 0;
  }
  if (argc != 8 && argc != 9 && argc != 11) {
    fprintf(stderr,
            "usage: %s open ENDPOINT KEY_ENV|-\n"
            "       %s seed|probe ENDPOINT KEYS UPDATES NAMESPACES "
            "KEYFILE clean|unclean|staged\n"
            "       seed also accepts EXPECTED_SEGMENTS per namespace\n"
            "       probe also accepts STORE STARTUP_FACTOR TOTAL_FACTOR "
            "(zero disables the respective amplification allowance)\n",
            argv[0], argv[0]);
    return 2;
  }
  seed = strcmp(argv[1], "seed") == 0;
  keys = dimension(argv[3]);
  updates = dimension(argv[4]);
  namespaces = dimension(argv[5]);
  if ((!seed && strcmp(argv[1], "probe") != 0) || (seed && argc == 11) ||
      (!seed && argc == 9) ||
      (strcmp(argv[7], "clean") != 0 && strcmp(argv[7], "unclean") != 0 &&
       strcmp(argv[7], "staged") != 0) ||
      keys > (size_t)LONG_MAX / namespaces ||
      keys * namespaces > (size_t)LONG_MAX / updates) {
    return 2;
  }
  if (argc == 11) {
    struct stat status;
    double bytes, overhead = 1048576.0;
    if (stat(argv[8], &status) != 0) {
      perror(argv[8]);
      return 1;
    }
    if (!S_ISREG(status.st_mode) || status.st_blocks <= 0) {
      fprintf(stderr, "Expected an allocated single-file Pouch store\n");
      return 1;
    }
    /* A sparse container's logical size includes unallocated space. */
    bytes = (double)status.st_blocks * 512.0;
    startup_limit = overhead;
    if (strcmp(argv[9], "0") != 0)
      startup_limit += bytes * dimension(argv[9]);
    if (strcmp(argv[10], "0") != 0)
      total_limit = overhead + bytes * dimension(argv[10]);
    printf("allocated store bytes: %.0f\n", bytes);
  }
  lc_error_init(&error);
  lc_client_config_init(&config);
  endpoint = argv[2];
  config.endpoints = &endpoint;
  config.endpoint_count = 1;
  if (strcmp(argv[6], "-") != 0) {
    config.pouch_crypto_key_file = argv[6];
    config.pouch_crypto_generate_key_file = seed;
  }
  before = sample("before");
  check(lc_client_open(&config, &client, &error));
  sample("open");
  total = keys * namespaces * (seed ? updates : 1);
  for (i = 0; i < total; ++i) {
    char key[64], ns[64], body[128];
    lc_acquire_req acquire;
    lc_release_req release;
    lc_lease *lease = NULL;
    size_t generation = seed ? i / (keys * namespaces) : updates - 1;
    snprintf(key, sizeof(key), "key-%lu", (unsigned long)(i % keys));
    snprintf(ns, sizeof(ns), "namespace-%lu",
             (unsigned long)((i / keys) % namespaces));
    snprintf(body, sizeof(body), "{\"key\":%lu,\"generation\":%lu}",
             (unsigned long)(i % keys), (unsigned long)generation);
    lc_acquire_req_init(&acquire);
    acquire.key = key;
    acquire.ns = ns;
    acquire.owner = "replay-probe";
    acquire.ttl_seconds = 60;
    check(client->acquire(client, &acquire, &lease, &error));
    if (seed) {
      lc_source *source = NULL;
      check(lc_source_from_memory(body, strlen(body), &source, &error));
      check(lease->update(lease, source, NULL, &error));
      lc_source_close(source);
    } else {
      lc_sink *sink = NULL;
      lc_get_res result;
      const void *bytes = NULL;
      size_t length = 0;
      memset(&result, 0, sizeof(result));
      check(lc_sink_to_memory(&sink, &error));
      check(lease->get(lease, sink, NULL, &result, &error));
      check(lc_sink_memory_bytes(sink, &bytes, &length, &error));
      if (length != strlen(body) || memcmp(bytes, body, length) != 0 ||
          lease->version != (lc_version)updates) {
        fprintf(stderr, "Restored state/version mismatch: %s/%s\n", ns, key);
        return 1;
      }
      lc_get_res_cleanup(&result);
      lc_sink_close(sink);
    }
    lc_release_req_init(&release);
    check(lease->release(lease, &release, &error));
    if (i == 0) {
      first = sample("first");
    }
  }
  sample("operations");
  if (seed && strcmp(argv[7], "staged") == 0) {
    lc_acquire_req acquire;
    lc_lease *lease = NULL;
    lc_source *source = NULL;
    lc_acquire_req_init(&acquire);
    acquire.key = "pending";
    acquire.ns = "namespace-0";
    acquire.owner = "interrupted-writer";
    acquire.ttl_seconds = 86400;
    check(client->acquire(client, &acquire, &lease, &error));
    check(lc_source_from_memory("{}", 2, &source, &error));
    check(lease->update(lease, source, NULL, &error));
    lc_source_close(source);
    /* Leave a live staged key: unlike completed-only interrupted writers,
     * this requires the conservative transaction recovery path. */
  }
  if (seed) {
    if (argc == 9)
      check_segments(client, namespaces, dimension(argv[8]));
    /* Exit without selecting a clean projection for either interrupted
     * seed mode, while the measured fixture still has its original layout. */
    if (strcmp(argv[7], "clean") != 0)
      _exit(0);
  }
  client->close(client);
  after = sample("close");
  lc_error_cleanup(&error);
  if (argc == 11 &&
      (!within_read_limit("open and first access", first - before,
                          startup_limit) ||
       (total_limit &&
        !within_read_limit("complete replay", after - before, total_limit))))
    return 1;
  return 0;
}
