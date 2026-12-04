# Build and install KyteStore

For an Ubuntu 24.04 x86-64 installation from a release source archive or Git checkout, follow the production build and single-node deployment in the README. CI uses the same install mode. It builds all three servers, the C and C++ SDKs and the operator tools. The installed binaries can resolve shared libraries at their dependency build paths. Keep those directories available on the host. [Build from source](../../README.md#build-from-source) · [Deploy a single-node cluster](../../README.md#deploy-a-single-node-cluster)

The project builds with CMake 3.20 or newer and a C++20 compiler. Applications using the installed C++ SDK need C++17. A Linux build with `KYTE_ENABLE_PHOTON=ON` produces the TCP Client. The standalone ChunkServer also requires `KYTE_ENABLE_SPDK=ON`. [CMake targets](../../CMakeLists.txt)

Fresh standalone builds default to Clang and libc++. The native toolchain selects `clang++-16` when available, otherwise `clang++`, and uses the matching C driver. Install the Clang, libc++ and libc++abi development packages. CMake honors an explicitly selected toolchain or compiler and keeps the toolchain of an existing build directory. Use a new directory for each compiler selection.

```sh
cmake -S . -B build-clang
CC=gcc CXX=g++ cmake -S . -B build-gcc
CC=clang-16 CXX=clang++-16 CXXFLAGS=-stdlib=libstdc++ cmake -S . -B build-clang-gnu
```

Build Photon, protobuf and Snappy with the server's C++ standard library. Applications can select their own standard library through the installed Client's C ABI. GCC 12 with libstdc++, Clang 16 with libstdc++, and Clang 16 with libc++ passed the 50-case SPDK suite. The libc++ fault-injection build passed 53 cases. [Build and ABI verification](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/toolchains.json)

## Prepare a Linux build

Run the following commands from the repository root on Ubuntu 24.04 x86-64. Install the host packages and build the pinned dependencies once. The dependency builder expects an empty destination.

```sh
sudo bash scripts/ci/install-ubuntu-deps.sh
deps="$HOME/.local/kytestore-deps"
CMAKE_BUILD_PARALLEL_LEVEL=8 bash scripts/ci/build-ut-deps.sh "$deps"
```

Set the paths in the shell where you run `build.sh`. The private prefix supplies the matching protobuf, Snappy and liburing builds. SPDK's DPDK modules are discovered through pkg-config. The release packager uses the upstream notices collected by the dependency builder.

```sh
export PHOTON_ROOT="$deps/photon" SPDK_ROOT="$deps/spdk"
export LIBAIO_LIBRARY="/usr/lib/$(gcc -print-multiarch)/libaio.so"
export PKG_CONFIG_PATH="$SPDK_ROOT/dpdk/build/lib/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
export KYTE_LICENSE_DIR="$deps/licenses"
export KYTE_BUILD_DIR="$PWD/build-release"
cmake -S . -B "$KYTE_BUILD_DIR" -G Ninja -DBUILD_TESTING=OFF \
  -DCMAKE_PREFIX_PATH="$deps/prefix" -DKYTE_URING_LIBRARY="$deps/prefix/lib/liburing.so"
```

The last command prepares the CMake cache used by both `./build.sh` and `./build.sh --install-only`. Keep the dependency paths available when running a host-linked installation. Use a separate build directory for a different compiler or standard library. [Build and install](../../README.md#build-from-source)

## Prerequisites

- Set `PHOTON_ROOT` to the Photon build directory containing `include/` and `output/libphoton.a`. Set `LIBAIO_LIBRARY` to the full path of the Linux libaio library. The pinned dependency revisions are recorded in the [third-party inventory](../../THIRD_PARTY.md).
- Install development files for OpenSSL, zlib, protobuf (including `protoc`), Snappy and libcurl 7.85 or newer. Executables use jemalloc by default. Set `-DKYTE_PROCESS_ALLOCATOR=system` to select the system allocator.

The SDK uses Intel ISA-L for EC encoding when its headers and library are available. The standard Linux build uses
the ISA-L archive built with SPDK. An SDK-only build can use a system ISA-L development package. CMake prints the
selected backend at configure time. Set `-DKYTE_ENABLE_ISAL=OFF` to build the portable scalar encoder. Both encoders
produce the same data, parity and UAW redo bytes. [Stripe encoder](../../src/sdk/stripe_encoder.cc)

On x86 with SSE4.2, builds with the ISA-L CRC header and library also use its runtime-dispatched CRC32C for buffers of 256 bytes or more. Small headers use the processor's CRC instruction. Builds without ISA-L use the existing SSE4.2 or portable CRC32C implementation. All paths produce the same on-disk and wire checksums. [Checksum implementation](../../src/common/crc32c.cc)

## RootServer

Install `libpq-dev` for RS and MS. Direct CMake builds, `build.sh` and CI enable PostgreSQL. The test dependency installer also provides the PostgreSQL server and client programs for disposable integration tests. An optional MySQL connector build requires `-DKYTE_ENABLE_MYSQL=ON` and its development libraries. [RootServer deployment](rootserver.md) · [Test guide](../../tests/README.md)

## Relocatable Linux bundle

To deploy the same build to several compatible hosts, create a relocatable bundle locally from a Git checkout. With the pinned dependencies from the README, run `bash scripts/ci/build-linux.sh bundle "$deps" "$PWD/build-release" "$PWD/output"`. For custom dependency prefixes, run the root build script as shown below. It uses a separate Release build directory, Clang/libc++ by default, the SPDK AIO backend and the production targets. Packaging requires Python 3.9+, Git, patchelf, GNU binutils, flock, ldd and sha256sum. The build host provides the development headers and static archives.

```sh
./build.sh
./build.sh --output "$ARTIFACTS" --jobs 8 -- -DCMAKE_PREFIX_PATH="$DEPS_PREFIX"
```

The default output is an unpacked directory and a matching tar.gz in `output/`. The directory name includes the Git revision and a digest of the contents. A dirty build records its working-tree fingerprint. Deploy the entire directory. `bin/` contains RootServer, MetaServer, ChunkServer, the operator toolkit, a graceful shutdown script and two Chunk examples. `lib/` contains the SDK, Client, CMake package and runtime libraries. `include/` contains the SDK headers. Documentation, component licenses, `manifest.json` and `SHA256SUMS` travel with the bundle.

The manifest records the architecture and minimum glibc symbol version. Use a compatible Linux host with the required CPU instructions, a filesystem supporting direct IO and host CA certificates when using HTTPS metrics. The shutdown script requires Python 3. Bundling follows the ELF dependency closure and checks resolution after installing relative library search paths. Install the distribution's copyright files on Debian-based builders. For privately built runtime libraries, supply their notices under `KYTE_LICENSE_DIR/<SONAME>/`. Static component notices can be supplied under the corresponding component name. Use `sha256sum -c SHA256SUMS` from the unpacked directory. [Operator commands](chunk-tools.md)

SPDK loads the deployment's OpenSSL configuration during startup. A minimal container using the built-in default provider can select the bundled configuration with `export OPENSSL_CONF="$PWD/share/kytestore/openssl.cnf"` from the release directory. Sites using a custom provider supply its policy and provider module.

## Clang with libc++ on Linux

To build dependencies in their own fresh build directories, select the matching compiler and standard library in their build shell. The top-level KyteStore default already supplies these settings when configured in a clean shell.

```sh
export CC=clang-16 CXX=clang++-16 CXXFLAGS=-stdlib=libc++
```

On Debian the LLVM 16 headers and linker files come from `libc++-16-dev` and `libc++abi-16-dev`. For a private LLVM installation, add `-isystem $LLVM_ROOT/include/c++/v1` to `CXXFLAGS` and `-L$LLVM_ROOT/lib -Wl,-rpath,$LLVM_ROOT/lib` to `LDFLAGS` for fresh configurations. The default server links to libc++ directly. The Debian jemalloc shared library also loads libstdc++ as a runtime dependency.

For the pinned Photon revision, apply the optional file-cache patch once in a private Photon checkout. KyteStore uses Photon's socket, threading and AIO modules. The separate Photon filesystem cache passes a C++ string through varargs and fails to compile with Clang. The patch adds a switch for this module. GNU `ar` flattens the nested archives used by this Photon release.

```sh
patch -d "$PHOTON_SRC" -p1 < cmake/photon-optional-file-cache.patch
cmake -S "$PHOTON_SRC" -B "$PHOTON_ROOT" -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_AR="$(command -v ar)" -DPHOTON_ENABLE_FILE_CACHE=OFF \
  -DPHOTON_ENABLE_LIBCURL=OFF -DPHOTON_ENABLE_BLK=OFF -DPHOTON_ENABLE_URING=OFF \
  -DPHOTON_BUILD_TESTING=OFF
cmake --build "$PHOTON_ROOT" -j4
```

If your prebuilt Photon archive enables io_uring, pass `-DKYTE_URING_LIBRARY=/path/to/liburing.so` when building KyteStore, including the production SPDK AIO bundle.

The verification build used protobuf 3.21.12 and Snappy 1.1.9 built with those same compiler settings. For static dependencies set `CMAKE_POSITION_INDEPENDENT_CODE=ON`. Use a matching `protoc` executable from either toolchain. With the ABI-matched libraries installed under `$DEPS`, append the following arguments to the KyteStore configuration command below. Adjust `lib` to the install prefix's library directory.

```sh
-DProtobuf_INCLUDE_DIR="$DEPS/include" -DProtobuf_LIBRARY="$DEPS/lib/libprotobuf.a" \
-DProtobuf_LITE_LIBRARY="$DEPS/lib/libprotobuf-lite.a" -DProtobuf_PROTOC_EXECUTABLE="$PROTOC" \
-DSNAPPY_INCLUDE_DIR="$DEPS/include" -DSNAPPY_LIBRARY="$DEPS/lib/libsnappy.a"
```

For libaio installed outside system paths, pass its prefix to Photon's `CMAKE_PREFIX_PATH` and its header directory to KyteStore's `LIBAIO_INCLUDE_DIR`. SPDK, DPDK and libaio expose C interfaces.

## Standalone Client and SDK package

Run these commands from the KyteStore repository root with `PHOTON_ROOT` and `LIBAIO_LIBRARY` set.

```sh
cmake -S . -B build-client -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON \
  -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=OFF \
  -DPHOTON_ROOT="$PHOTON_ROOT" -DLIBAIO_LIBRARY="$LIBAIO_LIBRARY"
cmake --build build-client -j4
ctest --test-dir build-client --output-on-failure
cmake --install build-client --prefix "$PWD/sdk-install"
```

The `KyteStoreClient` CMake package follows the product release version and exports `KyteStore::sdk` for C and C++ Blob applications. The earlier target name `KyteStore::sdk_cpp` resolves to the same `libkytestore_sdk.so.14`. A build without Photon supports Blob catalog operations. For remote data I/O, deploy the Photon-enabled package with its companion `libkytestore_client.so.7`. Photon is linked statically into that companion library. Tools that talk to one wire v19 ChunkServer can link the internal `KyteStore::client` target and use its separate include directory. Set `CMAKE_PREFIX_PATH` to the install prefix. [Blob SDK](sdk.md#blob-interface) · [Single-node integration example](sdk.md#build-a-single-node-chunk-sdk-example)

## Build the ChunkServer

Set `SPDK_ROOT` to the built SPDK checkout and use a separate build directory.

```sh
cmake -S . -B build-spdk -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON \
  -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=ON -DSPDK_ROOT="$SPDK_ROOT" \
  -DPHOTON_ROOT="$PHOTON_ROOT" -DLIBAIO_LIBRARY="$LIBAIO_LIBRARY"
cmake --build build-spdk -j4
```

## ChunkServer storage target

The standalone server uses SPDK AIO over one preprovisioned image per process. Supply the service port and two static directory options. The same paths can be set through `KYTE_DISK_DATA_DIR` and `KYTE_DISK_META_DIR`. Command-line values take precedence. Raw NVMe targets are currently disabled.

| Option | Scope | Contents |
|---|---|---|
| `--disk-data-dir` | One disk | An existing directory containing `device.img`. Supply a writable regular file, at least 16 MiB, large enough for the configured Chunk and aligned to 4 KiB. The image size sets the device capacity. |
| `--disk-meta-dir` | One disk | The matching `disk.conf`, chunk operation journal and chunk meta checkpoints. First initialization can create this directory. Keep it paired with its image across restarts. |
| `--node-config-dir` | One node | The shared `chunkserver.conf` for all disk processes on the node. Defaults to `/var/lib/kytestore`. |

Use distinct directories on persistent filesystems that support direct I/O. Data and metadata can share a filesystem. If they do, reserve free filesystem space outside the image for metadata growth. The server checks the on-image identity against the disk metadata at startup. [Metadata capacity](chunk-layout.md#disk-metadata-capacity) · [Startup validation](../../src/service/process_resources.cc)

```sh
# Set TMPDIR to a filesystem that supports direct I/O.
disk_dir=$(mktemp -d "${TMPDIR:-/tmp}/kyte-aio.XXXXXX")
mkdir "$disk_dir/data"
fallocate -l 256M "$disk_dir/data/device.img"
export KYTE_DISK_DATA_DIR="$disk_dir/data" KYTE_DISK_META_DIR="$disk_dir/meta"
export KYTE_NODE_CONFIG_DIR="$disk_dir/node"
./build-spdk/kytestore_chunkserver 19000 --check-config
# Initialize the new image on the first start.
./build-spdk/kytestore_chunkserver 19000 --format-spdk
# Reopen the same disk after stopping the server.
./build-spdk/kytestore_chunkserver 19000
```

The disk owner polls outstanding SPDK operations by default. Once idle, it sleeps for up to `idle-poll-us` (50 µs by default), and a new submission wakes it immediately. On Linux SPDK AIO, the startup option `--spdk-aio-interrupts` selects completion events to reduce CPU consumption. With that option and a positive idle interval, the owner waits on SPDK's completion descriptor instead of repeatedly checking a pending IO. Setting `idle-poll-us=0` requests continuous polling. Both paths submit and complete on the same owner. [Disk owner implementation](../../src/chunkserver/spdk_chunk.cc) · [Measured latency and CPU](https://github.com/royguo/kytestore2.0/blob/v2.0.2/docs/benchmarks/chunkserver-io.md#foreground-io)

## Experimental storage engines

Configure Photon with `PHOTON_ENABLE_URING=ON` and install the liburing headers and library. Enable `KYTE_ENABLE_IO_ENGINE_EXPERIMENTS=ON` in a separate SPDK-enabled KyteStore build. If liburing is installed in a private prefix, set `KYTE_URING_INCLUDE` and `KYTE_URING_LIBRARY`. The storage engine is selected once at startup. The SDK and its wire protocol are shared by all engines.

| Startup option | Storage target | Data path |
|---|---|---|
| `--io-engine=auto` (default) | `device.img` in the data directory | spdk blob over Linux AIO |
| `--io-engine=spdk-aio` | `device.img` in the data directory | spdk blob over Linux AIO |
| `--io-engine=spdk-uring` | `device.img` in the data directory | Same spdk blob format over the experimental SPDK io_uring bdev |
| `--io-engine=photon-uring` | Directory on a filesystem that supports direct IO | One direct-IO file per Chunk, submitted through Photon's io_uring event engine |

For the experimental Photon file engine, supply an empty data directory on first format. It stores a disk identity and a `chunks/` subdirectory there. The journal and checkpoint use the configured disk metadata directory. Reopen both directories together. The two SPDK image drivers can reopen the same image and metadata without formatting. The Photon file engine uses individual Chunk files.

The SDK benchmark runs an independent ChunkServer for each engine, compares payloads and reopens each store. Use `--owner-cpu`, `--helper-cpus` and `--sdk-cpus` to match the CPU placement of the test machine. [Measurement and reproduction](https://github.com/royguo/kytestore2.0/blob/v2.0.2/docs/benchmarks/storage-engines.md#chunk-io-engines)

The release also installs `blob_tool`, `admin_tool`, and, on Linux, the matching `fio_tool` runner and Blob SDK engine. Use `-DKYTE_FIO_SOURCE_DIR` for an offline fio build or `-DKYTE_BUILD_FIO_TOOL=OFF` for an installation without fio. [Operator tool guide](../../tools/README.md)
