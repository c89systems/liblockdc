#include <lc/postgres.h>
int main(void) {
  lc_xa_connection_view view;
  lc_postgres *resource = (lc_postgres *)1;
  lc_postgres_config config;
  lc_xa_coordinator *coordinator = (lc_xa_coordinator *)1;
  const lc_xa_driver *driver = lc_postgres_driver();
  config.resource_id = "invalid";
  config.connection_info = "host=/invalid";
  lc_xa_connection_view_init(&view);
  return driver->size != sizeof(*driver) ||
         driver->abi_version != LC_XA_DRIVER_ABI || view.size != sizeof(view) ||
         view.abi_version != LC_XA_CONNECTION_VIEW_ABI ||
         lc_postgres_open(0, &config, &resource, 0) != LC_ERR_INVALID ||
         resource != 0 ||
         lc_xa_coordinator_open(0, 0, &coordinator, 0) != LC_ERR_INVALID ||
         coordinator != 0 || cpkt_postgres_library_version() < 180000;
}
