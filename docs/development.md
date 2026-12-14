# Development and verification

Run `make help` from the checkout root for the command index. The default
development target is x86_64 Linux.

## Build and test

Install Bash 4.4 or later, GNU Make, Ninja, Git, curl and CMake 3.25 or later for
the presets.
The normal Make targets prepare the pinned Bootlin toolchain and SDKs.

```sh
make build
make test
```

`make build` and `make test` use the Debug preset with ASan and UBSan.
After a build, list or run a focused selection directly with CTest.

```sh
ctest --preset debug -N
ctest --preset debug --output-on-failure --no-tests=error -R '^pouch_space_backup_'
```

Use `make test-all` for Debug and E2E with native lockd and MinIO fixtures.
That path also requires Go and curl. Use `make test-e2e` to exercise the
[rootless Podman environment](https://github.com/c89systems/liblockdc/blob/trunk/devenv/README.md). See the
[NFSv4 mount guide](pouch-storage.md#local-nfsv4-test-mounts) for shared-storage
integration tests and the [benchmark guide](../benchmark/README.md) for
performance checks. Release checks are listed in the [release guide](releases.md).

Linux glibc Debug CTest uses 128 KiB default worker stacks to match musl.
Run the stack checks with `ctest --preset debug --output-on-failure -L stack`.

Run `make clean` before rebuilding the fuzz preset after an AFL++ compiler
revision change. This lets CMake apply the preset to the new compiler.

The manual GitHub workflows provide
[native correctness](https://github.com/c89systems/liblockdc/blob/trunk/.github/workflows/native-correctness.yml) and
[macOS diagnostics](https://github.com/c89systems/liblockdc/blob/trunk/.github/workflows/pouch-space-macos.yml) on published refs.

## clangd and public headers

Start with `make build`. It prepares the SDK and generated headers and writes
the compilation database to `build/debug/compile_commands.json` for `.clangd`.
Public declarations use ordinary C block comments for hover and completion.

```sh
ctest --preset debug --output-on-failure --no-tests=error -R '^clangd_public_api_test$'
```

When changing the public receiver methods in `include/lc/lc.h`, update their
comments and regenerate the checked-in Pouch forwarding include.

```sh
cmake --build --preset debug --target regenerate-pouch-follow
```

## Dependencies

[Build pins and checksums](https://github.com/c89systems/liblockdc/blob/trunk/cmake/LcDependencyPins.cmake) and
[consumer version floors](https://github.com/c89systems/liblockdc/blob/trunk/CMakeLists.txt) are maintained in CMake. cpkt
supplies system libraries, the Lua runtime, and test-only cmocka. libpslog,
lonejson, and liblql are separate SDKs.

`CPKT_TOOLCHAIN_CACHE` and `CPKT_DEPENDENCY_CACHE` override the shared
`~/.cache/cpkt/toolchains` and `~/.cache/cpkt/deps` defaults. With
`XDG_CACHE_HOME` set, the defaults are under that directory. For an existing
build, `--for-build` uses the `CPKT_DEPENDENCY_CACHE` value saved by CMake
before consulting the environment. Use an absolute
`CPKT_DEPENDENCY_CACHE` override for LuaRocks validation.

If an extracted SDK under `.cache/deps/<target>/<component>/` is incomplete,
remove that component's `archive.sha256` and rerun `scripts/deps.sh deps-<target>`.
Add `--with-postgres` for a PostgreSQL build. This restores the extraction from
the verified archive cache. `make clean` removes local build, dependency, and
distribution outputs.

## Optional builds

PostgreSQL is off by default. For a fresh Debug configuration, use
`LOCKDC_BUILD_POSTGRES=ON make build`. To enable it in an existing Debug build,
run `LOCKDC_BUILD_POSTGRES=ON make deps-debug`, then
`cmake --preset debug -DLOCKDC_BUILD_POSTGRES=ON` before rebuilding. Existing
builds use the cached selection for configuration and dependency preparation.
See the [PostgreSQL guide](postgres.md#build-link-and-install) for SDK linkage.

To build the writable legacy `pouch+multifile://` receiver, prepare the Debug
dependencies and use a separate build directory.

```sh
make deps-debug
cmake --preset debug -B build/pouch-multifile \
  -DLOCKDC_ENABLE_POUCH_MULTIFILE=ON \
  -DLOCKDC_DIST_DIR="$PWD/build/pouch-multifile/dist"
cmake --build build/pouch-multifile
```

See [Pouch settings and migration](pouch-open-settings-api.md) for opening and
migrating stores.
