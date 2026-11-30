#include <lc/lc.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int main(int argc, char **argv) {
  lc_client_config config;
  lc_pouch_settings settings;
  lc_pouch_backup_options backup = {0};
  lc_pouch_restore_options restore = {0};
  lc_collection_capabilities capabilities;
  lc_string_list affected = {0};
  lc_client *client = NULL;
  lc_error error;
  const char *endpoints[1];
  int i, rc, restoring;
  size_t id;

  if (argc < 4 || (strcmp(argv[1], "backup") && strcmp(argv[1], "restore"))) {
    fprintf(stderr,
            "usage: %s backup ENDPOINT ARCHIVE\n"
            "       %s restore ENDPOINT ARCHIVE "
            "[--replace-existing] [--force] [--plaintext-archive]\n",
            argv[0], argv[0]);
    return EXIT_FAILURE;
  }
  restoring = !strcmp(argv[1], "restore");
  for (i = 4; i < argc; ++i) {
    if (restoring && !strcmp(argv[i], "--replace-existing"))
      restore.replace_existing = 1;
    else if (restoring && !strcmp(argv[i], "--force"))
      restore.force = 1;
    else if (restoring && !strcmp(argv[i], "--plaintext-archive"))
      restore.plaintext_archive = 1;
    else {
      fprintf(stderr, "unexpected option %s\n", argv[i]);
      return EXIT_FAILURE;
    }
  }

  lc_error_init(&error);
  lc_client_config_init(&config);
  lc_pouch_settings_init(&settings);
  settings.set_mask = LC_POUCH_SETTING_DISABLE_MIGRATION;
  settings.disable_migration = 1;
  config.pouch_settings = &settings;
  endpoints[0] = argv[2];
  config.endpoints = endpoints;
  config.endpoint_count = 1;
  config.pouch_crypto_key_file = getenv("POUCH_ROOT_KEY_FILE");
  backup.archive_key_file = getenv("POUCH_ARCHIVE_KEY_FILE");
  restore.archive_key_file = backup.archive_key_file;
  rc = lc_client_open(&config, &client, &error);
  if (rc == LC_OK) {
    if (restoring)
      rc = client->pouch_restore(client, argv[3], &restore, &affected, &error);
    else
      rc = client->pouch_backup(client, argv[3], &backup, &error);
  }
  for (id = 0; id < affected.count; ++id)
    fprintf(stderr, "affected XA transaction %s\n", affected.items[id]);
  lc_string_list_cleanup(&affected);
  if (rc == LC_OK && restoring)
    rc = client->collection_capabilities(client, &capabilities, &error);
  lc_client_close(client);
  if (rc != LC_OK)
    fprintf(stderr, "%s\n", error.message ? error.message : "archive failed");
  lc_error_cleanup(&error);
  return rc == LC_OK ? EXIT_SUCCESS : EXIT_FAILURE;
}
