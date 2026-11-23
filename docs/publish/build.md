# Build and install the Client and ChunkServer

The project builds with CMake 3.20 or newer and a C++20 compiler. Applications using the installed C++ SDK need C++17. A Linux build with `KYTE_ENABLE_PHOTON=ON` produces the TCP Client. The standalone ChunkServer also requires `KYTE_ENABLE_SPDK=ON`. [CMake targets](../../CMakeLists.txt)

Fresh standalone builds default to Clang and libc++. The native toolchain selects `clang++-16` when available, otherwise `clang++`, and uses the matching C driver. Install the Clang, libc++ and libc++abi development packages. CMake honors an explicitly selected toolchain or compiler and keeps the toolchain of an existing build directory. Use a new directory for each compiler selection.

```sh
cmake -S . -B build-clang
CC=gcc CXX=g++ cmake -S . -B build-gcc
CC=clang-16 CXX=clang++-16 CXXFLAGS=-stdlib=libstdc++ cmake -S . -B build-clang-gnu
```

Build Photon, protobuf and Snappy with the server's C++ standard library. Applications can select their own standard library through the installed Client's C ABI. GCC 12 with libstdc++, Clang 16 with libstdc++, and Clang 16 with libc++ passed the 50-case SPDK suite. The libc++ fault-injection build passed 53 cases. [Build and ABI verification](../../tests/benchmarks/results/2026-11-22-append-latency/toolchains.json)

## Prerequisites

- Set `PHOTON_ROOT` to the Photon build directory containing `include/` and `output/libphoton.a`. Set `LIBAIO_LIBRARY` to the full path of the Linux libaio library. The pinned dependency revisions are recorded in the [third-party inventory](../../THIRD_PARTY.md).
- Install development files for OpenSSL, zlib, protobuf (including `protoc`), Snappy and libcurl 7.85 or newer. Executables use jemalloc by default. Set `-DKYTE_PROCESS_ALLOCATOR=system` to select the system allocator.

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

The install prefix contains the public headers, `libkytestore_client.so.7` with its linker symlink, and the version 7 `KyteStoreClient` CMake package. Use a matching wire v15 ChunkServer. Consumers set `CMAKE_PREFIX_PATH` to this prefix and link `KyteStore::sdk_cpp` for C++ or `KyteStore::client` for C. The SPDK-enabled build below produces the server executable. [SDK quick start with a local server](sdk.md#build-a-single-node-chunk-sdk-example)

## Build the ChunkServer

Set `SPDK_ROOT` to the built SPDK checkout and use a separate build directory.

```sh
cmake -S . -B build-spdk -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON \
  -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=ON -DSPDK_ROOT="$SPDK_ROOT" \
  -DPHOTON_ROOT="$PHOTON_ROOT" -DLIBAIO_LIBRARY="$LIBAIO_LIBRARY"
cmake --build build-spdk -j4
```

## ChunkServer storage target

The default build selects a block device at startup from the first positional argument. Each Chunk occupies a spdk blob. The SDK uses the same TCP endpoint and protocol for both targets.

| Target | Prerequisites | Disk metadata |
|---|---|---|
| `/data00/kyte/disk.img` | An existing, writable regular file on a direct-I/O filesystem, at least 16 MiB and large enough for the configured Chunk, with a size divisible by 4 KiB. Linux native AIO submits the requests. | Defaults to `/data00/kyte/disk.img.meta`, overridable with `--meta-dir`. |
| `nvme://0000:81:00.0/2` | A PCIe NVMe controller bound to a supported userspace driver such as `vfio-pci`, with hugepages available to SPDK. Use its full PCI address and decimal namespace ID. Omitting `/2` selects namespace 1. One ChunkServer owns the controller. | Set `--meta-dir` to a persistent directory dedicated to the target namespace. |

Use the same node configuration directory across disks on a node. Keep each namespace or image paired with its own metadata directory. The server validates the identity stored there against the identity on the device. Selecting a different target mounts that target's store. A data migration requires a separate copy or replica repair.

```sh
# Set TMPDIR to a filesystem that supports direct I/O.
disk_dir=$(mktemp -d "${TMPDIR:-/tmp}/kyte-aio.XXXXXX")
truncate -s 256M "$disk_dir/device.img"
./build-spdk/kytestore_chunkserver "$disk_dir/device.img" 19000 --node-config-dir="$disk_dir/node" --format-spdk
# After stopping the server, reopen the same store.
./build-spdk/kytestore_chunkserver "$disk_dir/device.img" 19000 --node-config-dir="$disk_dir/node"

# Validate the configuration for a provisioned PCI controller, without opening or modifying it.
./build-spdk/kytestore_chunkserver nvme://0000:81:00.0/2 19000 --meta-dir=/var/lib/kyte/disk2 --check-config
```

For an existing NVMe store, start with the same command and omit `--check-config`. Initializing a fresh namespace also requires `--format-spdk`. Formatting checks for fresh metadata and a zero device header, then clears the blobstore data region. Use it only on a namespace or image dedicated to the new store. Loading a store that fails validation reports an error. The node configuration directory defaults to `/var/lib/kytestore`. [Startup validation](../../src/service/process_resources.cc) · [Disk initialization](../../src/chunkserver/spdk_chunk.cc)

The disk owner polls outstanding SPDK operations by default. Once idle, it sleeps for up to `idle-poll-us` (50 µs by default), and a new submission wakes it immediately. On Linux SPDK AIO, the startup option `--spdk-aio-interrupts` selects completion events to reduce CPU consumption. With that option and a positive idle interval, the owner waits on SPDK's completion descriptor instead of repeatedly checking a pending IO. Setting `idle-poll-us=0` requests continuous polling. Both paths submit and complete on the same owner. [Disk owner implementation](../../src/chunkserver/spdk_chunk.cc) · [Measured latency and CPU](../benchmarks/2026-11-22/foreground-io.md)

## Experimental storage engines

Configure Photon with `PHOTON_ENABLE_URING=ON` and install the liburing headers and library. Enable `KYTE_ENABLE_IO_ENGINE_EXPERIMENTS=ON` in a separate SPDK-enabled KyteStore build. If liburing is installed in a private prefix, set `KYTE_URING_INCLUDE` and `KYTE_URING_LIBRARY`. The storage engine is selected once at startup. The SDK and its wire protocol are shared by all engines.

| Startup option | Storage target | Data path |
|---|---|---|
| `--io-engine=auto` (default) | Image file or `nvme://BDF[/NSID]` | SPDK AIO for an image, SPDK's PCIe driver for NVMe |
| `--io-engine=spdk-aio` | Image file | spdk blob over Linux AIO |
| `--io-engine=spdk-uring` | Image file | Same spdk blob format over the experimental SPDK io_uring bdev |
| `--io-engine=photon-uring` | Directory on a filesystem that supports direct IO | One direct-IO file per Chunk, submitted through Photon's io_uring event engine |

For a new experimental file store, supply an empty directory and `--format-spdk` on its first start. The directory then holds its disk identity, journal, checkpoint and a `chunks/` subdirectory. Put `--node-config-dir` outside this directory. Restart with the same directory and omit the format flag. Switching between the two SPDK image drivers also uses the same image and metadata directory without formatting. The directory engine stores the shared Chunk page format in individual files and cannot mount a Blobstore image.

The SDK benchmark runs an independent ChunkServer for each engine, compares payloads and reopens each store. Use `--owner-cpu`, `--helper-cpus` and `--sdk-cpus` to match the CPU placement of the test machine. [Measurement and reproduction](../benchmarks/2026-11-22/chunk-io-engines.md)
