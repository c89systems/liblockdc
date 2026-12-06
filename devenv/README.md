# liblockdc local services

The local E2E stack uses rootless Podman with `podman kube play`, CMake, curl,
`flock` (util-linux), and Python 3.9 or later. The
[service manifest](../devenv.yaml.in) pins the fixture images.

Run `make test-e2e` for the full local-service suite or
`make example-smoke-local` for the examples. Both start or reuse the stack and
tear it down on exit, including services previously started by `make dev-up`.
Use `LOCKDC_E2E_KEEP_DEVSERVICES=1` to keep the stack for debugging.

## Manual use

Start the stack and load the endpoint and credential exports before running a
client or invoking CTest directly.

```sh
make dev-up
source build/devenv/env.sh
make dev-ps
make dev-logs
```

The stack exposes a shared-disk lockd pair, an S3-backed lockd and MinIO,
and a memory-backed lockd on a Unix socket. `make dev-up` prints the effective
loopback endpoints and bundle paths. MinIO's local development credentials are
`lockddev` and `lockddevpass`. Its bucket is `lockd-client-s3`.

Host ports are derived from the checkout. To resolve a collision, choose
overrides before starting.

```sh
LOCKDC_DISK_A_PORT=20441 LOCKDC_DISK_B_PORT=20442 LOCKDC_S3_PORT=20443 \
LOCKDC_MINIO_API_PORT=20000 LOCKDC_MINIO_CONSOLE_PORT=20001 make dev-up
```

`make dev-down` stops the pod and retains data and credentials in
`build/devenv/`. `make dev-reset` stops the pod and deletes that state. Reset
the environment before changing the saved port assignments.

## Direct E2E execution

For manual CTest runs, use the exports from the running stack.

```sh
make build-e2e
ctest --preset e2e
```

PostgreSQL XA tests start their own two-server Podman stack. After building
with PostgreSQL enabled, run
`ctest --preset debug -L postgres -j1 --output-on-failure` for the PostgreSQL
14–18 cases. See the [PostgreSQL guide](../docs/postgres.md).

See [development](../docs/development.md) for the native build and
[releases](../docs/releases.md) for packaging.
