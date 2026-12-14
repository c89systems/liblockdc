# Releases and SDK archives

See [supported targets](../README.md#supported-targets) for the release matrix and
[development](development.md) for the native build prerequisites.

## Release prerequisites

Packaging uses GNU tar, gzip and Info-ZIP `zip`. The full release also uses
clang-format, Valgrind, Go and curl for native E2E fixtures, and
`qemu-aarch64` and `qemu-arm` for Linux cross-runtime tests.
The Darwin SDK is built locally with osxcross.

Set `OSXCROSS_ROOT` to a complete installation. Use `CPKT_OSXCROSS_HOST` to
choose an installed prefix and `OSXCROSS_SDKROOT` to choose an absolute,
versioned macOS SDK path. The release matrix checks the selected SDK by
compiling and linking an arm64 executable. Prepare osxcross and its Linux host
MIG helper before running the matrix or release gate.

```sh
scripts/cpkt-toolchains.sh ensure arm64-apple-darwin
```

## Release process

Use the relevant preparation command for the candidate.

| Command | Scope |
| --- | --- |
| `make prerelease` | Formatting, native Debug and E2E, Valgrind, and full fuzzing |
| `make release-matrix` | Build and test the supported targets, and verify SDK, source, and Lua packages in `build/package-matrix/` |
| `make package-verify` | Check the existing rehearsal archives and their consumers |
| `make prerelease-hardening` | Prerelease plus benchmarks, churn soaks, and outbox stress |

Use `LOCKDC_VERSION_OVERRIDE` for an untagged rehearsal of a specific version.
Set `LOCKDC_BUILD_POSTGRES=ON` when shipping the optional provider. The matrix
applies these settings to reused build directories as well.
For a standalone `make package` rehearsal with a reused build directory,
set the override explicitly with
`cmake --preset x86_64-linux-gnu-release -DLOCKDC_VERSION_OVERRIDE=<version>`.

After verification, squash the verified tree onto local `trunk` for the
engineer to amend and sign. Verify the signed commit has the rehearsed tree,
then point an exact local lightweight `v<version>` tag at it with tag signing
disabled. Confirm the tag name is available locally and on the publication
remote before tagging.

Run `make release` from the clean signed and tagged `trunk` checkout with
version overrides unset and the same PostgreSQL selection used in preparation.
It checks the release identity and osxcross, cleans generated state, and runs
prerelease and the release matrix. The verified release set is written to
`dist/`.

Keep remote release refs unchanged until the clean gate passes. On authorized
publication, push the verified commit and its tag and upload the files listed
in the checksum manifest plus the manifest itself. Verify the published assets
against that manifest.

## SDK archives

`make package` stages the x86_64 GNU SDK, source and Lua packages, and checksums
under `build/package-native/`.

| File | Contents |
| --- | --- |
| `liblockdc-<version>-<target>.tar.gz` | Core SDK |
| `liblockdc-postgres-<version>-<target>.tar.gz` | Optional native PostgreSQL provider SDK |
| `liblockdc-<version>.tar.gz` | C source |
| `liblockdc-lua-<version>.tar.gz` | Lua facade source |
| `lockdc-<version>-1.rockspec` and `lockdc-<version>-1.src.rock` | Lua release artifacts |
| `lockdc-postgres-<version>-1.rockspec` and `lockdc-postgres-<version>-1.src.rock` | Optional Lua PostgreSQL registration |
| `liblockdc-<version>-CHECKSUMS` | SHA-256 manifest |

### Release archive contents

The core SDK contains public headers, static and versioned shared libraries,
CMake and pkg-config files, documentation, and licenses. Provenance lives in
`share/lockdc/package-metadata.cmake` and `share/lockdc/dependencies.json`.

Install the dependency SDKs separately and use the minimum versions declared in
the installed package metadata. See the [C SDK quickstart](../README.md#install-and-link-the-c-sdk),
[PostgreSQL installation](postgres.md#build-link-and-install), and
[Lua distribution](lua.md#distribution-model) for the relevant consumers.
