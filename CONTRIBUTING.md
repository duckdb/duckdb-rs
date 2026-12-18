# Contributing

Thank you for your interest in contributing to duckdb-rs. This guide describes how to set up and develop the project.

## Background

This workspace has four crates:

- `libduckdb-sys` provides native bindings for the [DuckDB C API](https://duckdb.org/docs/current/clients/c/api) under `libduckdb_sys::v1` (default `capi-v1` feature, re-exported at the crate root). With the `capi-v2` feature it also exposes bindings for the v2 C API (`duckdb_v2.h`) under `libduckdb_sys::v2`.
- `duckdb` provides an ergonomic wrapper around the v1 C API.
- `duckdb-neo` provides an ergonomic wrapper around the v2 C API.
- `duckdb-loadable-macros` provides procedural macros for loadable DuckDB extensions.

Use `duckdb` for stable v1 API usage, or for projects that require compatibility with 1.5. Use `duckdb-neo` for modern projects, where you might need more surface, or forward-looking support.

## Prerequisites

### Required for `buildtime_bindgen` feature

When using the `buildtime_bindgen` feature, you need to have `libclang` installed on your system, as it's required by the `bindgen` crate to generate Rust bindings from C headers.

**Linux (Debian/Ubuntu):**
```shell
sudo apt-get update
sudo apt-get install -y libclang-dev
```

**macOS:**
```shell
brew install llvm
```

**Windows:**
Install LLVM from [llvm.org](https://releases.llvm.org/) or use the installer, and ensure the binaries are in your PATH.

### DuckDB Library and Header Setup

When using `DUCKDB_LIB_DIR` and `DUCKDB_INCLUDE_DIR`, put the header and the library files for your platform directly in those directories. For example:

```
~/duckdb-lib/
├── duckdb.h           # All platforms
├── duckdb_v2.h        # Only with `capi-v2` + `buildtime_bindgen` (duckdb-neo)
├── libduckdb.so       # Linux
├── libduckdb.dylib    # macOS
├── duckdb.dll         # Windows runtime library
└── duckdb.lib         # Windows MSVC import library
```

Only the files for your platform are required. The header file `duckdb.h` must be directly in `DUCKDB_INCLUDE_DIR`, not in a `duckdb/` subdirectory. Windows MSVC builds require both `duckdb.dll` and its `duckdb.lib` import library.

## Development

### duckdb-c-api
Some features are still not implemented in the c api, so we may need pull request in the [duckdb repo](https://github.com/duckdb/duckdb).

```shell
# build duckdb
cd ~/github/
git clone git@github.com:duckdb/duckdb.git
cd duckdb
GEN=ninja make debug
```

Related logics:
* header file: https://github.com/duckdb/duckdb/blob/main/src/include/duckdb.h
* impl file: https://github.com/duckdb/duckdb/blob/main/src/main/capi/duckdb-c.cpp
* test file: https://github.com/duckdb/duckdb/blob/main/test/api/capi/test_capi.cpp
* You can refer to one of my previous PR: https://github.com/duckdb/duckdb/pull/1923

After make the change, we can build the repo and use it in `duckdb-rs` by:
```shell
# export library and header file
cd ~/github/duckdb
mkdir ~/duckdb-lib

# Copy header and library to the same directory
# Note: duckdb.h must be directly in ~/duckdb-lib/, not in a subdirectory

# macOS:
cp src/include/duckdb.h build/debug/src/libduckdb.dylib ~/duckdb-lib/

# Linux:
cp src/include/duckdb.h build/debug/src/libduckdb.so ~/duckdb-lib/

# Windows:
cp src/include/duckdb.h build/debug/src/duckdb.dll build/debug/src/duckdb.lib ~/duckdb-lib/

# set lib dir
export DUCKDB_LIB_DIR=~/duckdb-lib

# set header dir (can be the same as LIB_DIR)
export DUCKDB_INCLUDE_DIR=~/duckdb-lib

# Make the dynamic library available when tests run. Use the command for your platform.

# Linux:
export LD_LIBRARY_PATH="$DUCKDB_LIB_DIR${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"

# macOS:
export DYLD_FALLBACK_LIBRARY_PATH="$DUCKDB_LIB_DIR${DYLD_FALLBACK_LIBRARY_PATH:+:$DYLD_FALLBACK_LIBRARY_PATH}"

# Windows (Git Bash):
export PATH="$DUCKDB_LIB_DIR:$PATH"
```

### libduckdb-sys

Use the exported library and header:

```shell
# Ensure environment variables are set
export DUCKDB_LIB_DIR=~/duckdb-lib
export DUCKDB_INCLUDE_DIR=~/duckdb-lib

cd ~/github/duckdb-rs/crates/libduckdb-sys
cargo test --features buildtime_bindgen
```

**Note:** Make sure `libclang` is installed (see Prerequisites section above) when using the `buildtime_bindgen` feature.

Use the bundled DuckDB source and pregenerated bindings:
```shell
cd ~/github/duckdb-rs/crates/libduckdb-sys
cargo test --features bundled
```

CI exercises the pinned DuckDB download (linked mode) on Linux, macOS, and Windows, the `bundled` backend through the Linux feature checks and the sanitizer job on `main`, and the `bundled-cmake` backend in its dedicated job.

To test an upstream DuckDB C API change before it is tagged, supply its full commit SHA, the URL of its prebuilt libraries, and its build version:

```shell
cd ~/github/duckdb-rs
./scripts/upgrade.py \
  --core-commit <COMMIT_SHA> --core-url <RELEASE_URL> --core-version <CORE_VERSION>
```

This checks out that commit in the `duckdb-sources` submodule, regenerates `duckdb.tar.zst`, and regenerates all four pregenerated bindings files (`bindgen_bundled_version.rs`, `bindgen_bundled_version_loadable.rs`, `bindgen_bundled_version_v2.rs`, `bindgen_bundled_version_loadable_v2.rs`). It does not run tests; validate the `bundled` and `bundled-cmake` backends afterward.

### duckdb-rs

Use the exported library and header:

```shell
# Ensure environment variables are set
export DUCKDB_LIB_DIR=~/duckdb-lib
export DUCKDB_INCLUDE_DIR=~/duckdb-lib

cd ~/github/duckdb-rs/
cargo test --features buildtime_bindgen -- --nocapture
```

**Note:** Make sure `libclang` is installed (see Prerequisites section above) when using the `buildtime_bindgen` feature.

Use the bundled DuckDB source and pregenerated bindings:

```shell
cd ~/github/duckdb-rs
cargo test --features bundled -- --nocapture
```

Run the v2 C API wrapper's tests the same way:

```shell
cargo test -p duckdb-neo --features bundled -- --nocapture
```

Run AddressSanitizer for Rust code on x86-64 Linux:
```shell
cd ~/github/duckdb-rs
RUSTFLAGS="-Zsanitizer=address -C debuginfo=0" \
RUSTDOCFLAGS="-Zsanitizer=address" \
ASAN_OPTIONS="detect_stack_use_after_return=1:detect_leaks=1:symbolize=1" \
cargo +nightly test --lib --tests --features bundled \
  --target x86_64-unknown-linux-gnu --package duckdb --package duckdb-neo
```

Install a nightly Rust toolchain first if necessary. `RUSTFLAGS` does not instrument the bundled C++ sources compiled by the `cc` crate, so this command covers the Rust side of the integration.

### Update to a new version

Which DuckDB the crates target is pinned in
`crates/libduckdb-sys/.duckdb-release` (`DUCKDB_RELEASE_COMMIT`,
`DUCKDB_RELEASE_URL` and `DUCKDB_RELEASE_VERSION`). Linked-mode builds download
the prebuilt libraries from that URL. `scripts/upgrade.py` updates the pin and vendors
the same commit into the bundled sources when given core options.

Normally the pin moves on its own: DuckDB's release dispatcher
(`duckdb/duckdb-workflow-trigger`, `core_ready` hook) invokes the
`Create Release Version PR` workflow with the commit and version of each new
build. The workflow calls `scripts/upgrade.py` and opens a PR. The `Nightly` workflow
is dispatched the same way and tests bundled and downloaded backends against
that build.

The upgrade script requires Python 3.14 or newer, built with `compression.zstd`.
Supply the duckdb-rs and duckdb-neo versions as optional positional arguments;
omitted versions keep their current manifest values. To change DuckDB core,
supply the named core options; omitted ones keep their values from
`.duckdb-release`:

```shell
./scripts/upgrade.py 1.20001.1 0.20001.0 \
  --core-commit <COMMIT_SHA> \
  --core-url https://install.duckdb.org/v2.0.1 \
  --core-version v2.0.1
```

- Crate versions must be `MAJOR.MINOR.PATCH`, optionally with a prerelease
  suffix such as `-beta.0`, and are used as supplied.
  For example, `1.20001.1` targets DuckDB `2.0.1`; the final `.1` is the Rust
  crate patch version, not the DuckDB core patch version.
- `--core-commit` must be a full 40-character hexadecimal commit.
- `--core-url` must be an HTTP(S) directory URL containing the per-platform
  `duckdb-shared-libs-<platform>.tar.gz` archives, without credentials, query,
  or fragment.
- `--core-version` accepts a leading `v` and prerelease/build suffixes, such
  as `v2.0.1-alpha39998`.

The script updates crate versions, exact workspace dependency pins, README
`Cargo.toml` examples (for stable versions only), and `Cargo.lock`. With core options, it also updates
`.duckdb-release` and workflow DuckDB version references, then checks out the
pinned commit and regenerates sources and all four binding variants.
Supply libraries built from that same commit, and keep the
encoded DuckDB version in each crate version consistent with the core version.
Omit both crate versions to change only the core build:

```shell
./scripts/upgrade.py \
  --core-commit <COMMIT_SHA> \
  --core-url <RELEASE_URL> \
  --core-version <CORE_VERSION>
```

Use `-b`/`--bundle` to regenerate sources and bindings from the current pin
without changing it, e.g. after changing the packaging:

```shell
./scripts/upgrade.py -b
```

Omit `-b` and the core options for a crate-only release. This leaves the core
pin, workflow version references, sources, and bindings unchanged. Omit the
second positional argument to keep the current duckdb-neo version:

```shell
./scripts/upgrade.py 1.20001.1
```

The script does not run tests; validate the `bundled`, `bundled-cmake`, and linked
backends afterwards. DuckDB's C API may occasionally have breaking changes, so
version updates may also require code fixes.

### Releases

Pushing a tag `v<version>` publishes the crates that are not on crates.io yet.
The tag must match the workspace version.

- Stable releases (`1.20001.1`) come from the release branch of their DuckDB
  version, such as `v2.0-cyanoptera`; for LTS releases on DuckDB 1.4 Andium, use
  the `v1.4-andium` branch.
- Beta releases of the next DuckDB version (`1.20100.0-beta.N` for `duckdb`,
  `libduckdb-sys` and `duckdb-loadable-macros`, `0.20100.0-beta.N` for
  `duckdb-neo`) come from `main`. Bump all crates together, e.g.
  `./scripts/upgrade.py 1.20100.0-beta.1 0.20100.0-beta.1`, and mark the GitHub
  release as a pre-release.

The release workflow rejects prerelease tags that are not on `main`, and stable
tags that are.

Note for `cargo package` / `cargo publish --dry-run`: cargo caches the extracted
workspace crates by name and version under `~/.cargo/registry/src`, so re-running
verification at the same unpublished version can build against stale sources.
Delete the `*-<version>` directories there if verification fails on code you have
since changed.
