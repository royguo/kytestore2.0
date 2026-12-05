# KyteStore

[![Basic and mock unit tests on main](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)
[![Changed-line coverage gate on main](https://github.com/royguo/kytestore2.0/actions/workflows/coverage.yml/badge.svg?branch=main&event=push)](https://github.com/royguo/kytestore2.0/actions/workflows/coverage.yml?query=branch%3Amain+event%3Apush)
[![Measured overall core C/C++ line coverage](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fapi.github.com%2Frepos%2Froyguo%2Fkytestore2.0%2Fcommits%2Fmain%2Fcheck-runs%3Fcheck_name%3DMeasured%2520production%2520line%2520coverage&query=%24.check_runs%5B0%5D.output.title&label=core%20line%20coverage&color=blue)](https://github.com/royguo/kytestore2.0/actions/workflows/coverage.yml?query=branch%3Amain+event%3Apush)

KyteStore is a plugin-first, general-purpose distributed BLOB storage system that can power your database, object store, and more.

**NOTE:**
- KyteStore (2.0) is a rewrite of the existing commercial product KyteStore 1.0 via AI-assisted coding.
- KyteStore is currently under active development, and all contributions are welcome.
- KyteStore is currently **NOT production ready**, please use it with caution.

[Get started](#build-from-source) · [C and C++ SDK guide](docs/design/sdk.md) · [Release notes](releases/README.md)

## Features

- **Plugin First.** Plugins build on the public Blob C API, directly or through its C++ wrapper. This lets adapters expose database or object-storage APIs while sharing the same Blob I/O path. [SDK plugin design](docs/design/sdk.md#sdk-plugins)
- **Append-only Blobs.** Append bytes, read one or more ranges by absolute offset, and publish the latest length with `Sync` or `Close`. The C11, C++17 and Java 17 SDKs support synchronous and asynchronous data I/O.
- **Replication and erasure coding.** Choose the replica count or Reed–Solomon geometry per Blob. `EC_UAW` protects partial stripes with replicated redo and accepts byte-granular appends. `EC_AW` accepts full stripes. [Protection modes](docs/design/sdk.md#redundancy-at-blob-creation)
- **Zero-copy I/O.** ChunkFS shares DMA-backed pages with the RPC path for eligible transfers. CRC32C protects RPC payloads and stored pages. [Chunk layout](docs/design/chunk-layout.md)
- **Run-to-completion with SPDK.** One ChunkServer serves each disk. Photon coroutines submit I/O and handle SPDK completions on the disk's owner thread. The standard Linux configuration uses SPDK blobstore over direct AIO. [Storage configuration](docs/design/build.md#chunkserver-storage-target)

## Architecture

![Applications access the Blob SDK through C11, C++17 or JNI. The SDK plugin extension points are RocksDB, Object and FS. RootServer and MetaServer use PostgreSQL. The SDK sends data directly to one ChunkServer process per disk.](assets/kytestore-architecture.png)

C applications call the public ABI in `libkytestore_sdk`. The C++17 wrapper and Java 17 JNI binding use the same ABI. [SDK interface](docs/design/sdk.md#blob-interface) · [Java SDK guide](docs/guides/java-sdk.md)

RocksDB and Object are reserved SDK extension points for database files and object keys. FS shows where a distributed filesystem adapter would use the same Blob API. [SDK plugins](docs/design/sdk.md#sdk-plugins)

The SDK discovers services through RootServer and caches Chunk Group routes from MetaServer. With a cached route, the SDK sends Append and PRead directly to the ChunkServer process that owns the target disk. Each process runs Photon and ChunkFS and submits I/O through SPDK. [System design and guides](docs/design/README.md)

## Benchmarks

### Single-host NVMe

One `ecs.i4r.4xlarge` (16 vCPUs, 128 GiB, one 894 GiB local NVMe) hosted one SDK, ChunkServer, MetaServer, RootServer and PostgreSQL. With one replica and 16 application lanes, the SDK sustained the following logical throughput over two minutes per operation. [Single-host report](docs/benchmarks/single/2026-12-05-114605-CST.md)

| 512 KiB sequential Append | 4 KiB random PRead | 32 KiB random PRead |
|---:|---:|---:|
| 960.1 MiB/s | 26.5 MiB/s | 178.3 MiB/s |

### EC_UAW mini-cluster

| Role | Alibaba Cloud instances | Deployment |
|---|---|---|
| Storage | 8 × `ecs.i5.2xlarge` (8 vCPU, 64 GiB each) | One ChunkServer per local NVMe SSD, 20 Gbit/s per host |
| Clients | 4 × `ecs.c9ae.24xlarge` (96 vCPU, 192 GiB each) | 4 clients × 4 SDKs, 50 Gbit/s per host |
| Control | 1 × `ecs.g8i.4xlarge` (16 vCPU, 64 GiB) | RootServer, MetaServer and PostgreSQL on tmpfs |

With EC_UAW 4+2 and 512 KiB I/O, the four clients sustained **8.631 GiB/s sequential append** and **15.919 GiB/s random read** over separate five-minute windows. A fresh-SDK read replay reached **15.779 GiB/s**. [Full report (2026-12-05)](docs/benchmarks/mini-cluster/2026-12-05-013753-CST.md) · [Reproduce the benchmark](docs/design/aliyun-lab.md) · [Local workloads](tests/README.md#benchmarks) · [Packaged workload examples](tools/bench_tool/README.md)

## Build from source

From the repository root on Linux, use `build.sh` to create a release package in `output/`. The default toolchain is Clang with libc++. [One-time dependency setup](docs/design/build.md#prepare-a-linux-build)

```sh
./build.sh --jobs 8
```

To include the Java JAR, Maven POM and JNI library in the SDK package, use `./build.sh --bindings=java` with a Linux JDK 17 or newer.

For a local installation, choose a prefix and use it for the single-node quickstart.

```sh
export KYTESTORE_PREFIX="$HOME/.local/kytestore"
./build.sh --install-only --output "$KYTESTORE_PREFIX"
"$KYTESTORE_PREFIX/bin/chunk_tools" --version
```

Daily builds run the full local test suite with PostgreSQL, Photon and SPDK before packaging. GitHub requires basic and mock unit tests to cover at least 90% of added or modified executable core C/C++ lines in `src/` and `include/`. The coverage check also reports the overall percentage for that scope. [Test and coverage guide](tests/README.md#hosted-coverage)

Run `./build.sh --help` for build options. [Packaging guide](docs/design/build.md#relocatable-linux-bundle)

## Deploy a single-node cluster

Use an existing PostgreSQL database and a filesystem that supports direct I/O. The quickstart creates the service schemas, starts all three servers and reads back a single-replica Blob. [Single-node quickstart](docs/design/quickstart.md)

Inspect a running service's queues, settings and logs through its management port. [Open a server dashboard](docs/guides/process-dashboard.md) · [Deploy the cluster console](docs/guides/cluster-admin.md)

For an Alibaba Cloud benchmark, run `python3 deploy/aliyun/lab.py init` once, then `python3 deploy/aliyun/lab.py bench`. Review the mini-cluster price and time limit, and retrieve the Blob I/O results from OSS. [Cloud test lab](docs/design/aliyun-lab.md)

Give the SDK, MS and CS the RootServer seeds for one cluster. The SDK accepts C or C++ options or a YAML file. All three servers accept startup flags and per-role YAML files. RS can optionally register itself with a Consul agent after its metastore is ready. The packages include configuration examples under `share/kytestore/examples/`. [Service discovery and startup configuration](docs/design/service-discovery.md)

```sh
export PATH="$KYTESTORE_PREFIX/bin:$KYTESTORE_PREFIX/tools:$PATH"
```

### Asynchronous random read

This example reads two random bytes from an existing Blob with one `MultiPReadAsync` call. Link `KyteStore::sdk` and pass a RootServer address and Blob name. [Build and run the C and C++ examples](docs/design/sdk-examples.md#build-and-run)

<details>
<summary>Complete C++17 example</summary>

```cpp
#include <kytestore/cpp/sdk.h>

#include <future>
#include <iostream>
#include <random>
#include <utility>

class Completion final : public kytestore::BlobCompletion {
 public:
  std::promise<kytestore::Status> result;
  void Done(kytestore::Status status) noexcept override {
    auto signal = std::move(result);
    signal.set_value(std::move(status));
  }
};

int main(int argc, char** argv) {
  if (argc != 3) return 2;
  kytestore::Sdk sdk;
  kytestore::BlobId id{};
  kytestore::BlobStat stat{};
  kytestore::BlobHandle reader;
  auto s = sdk.Initialize({argv[1]});
  if (s.ok()) s = sdk.LookupBlobId(argv[2], id);
  if (s.ok()) s = sdk.StatBlob(id, stat);
  if (s.ok()) s = sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnly, reader);
  if (!s.ok()) return 1;
  if (stat.first_valid_offset == stat.used_size_bytes) return 0;

  std::random_device rng;
  std::uniform_int_distribution<uint64_t> pick(stat.first_valid_offset, stat.used_size_bytes - 1);
  unsigned char bytes[2]{};
  kytestore::BlobReadRange ranges[] = {{pick(rng), &bytes[0], 1, 0, {}}, {pick(rng), &bytes[1], 1, 0, {}}};
  Completion done;
  auto finished = done.result.get_future();
  s = reader.MultiPReadAsync(ranges, 2, done);
  if (!s.ok()) return 1;  // Only admitted requests deliver a callback.
  if (!finished.get().ok()) return 1;
  for (size_t i = 0; i < 2; ++i) {
    if (ranges[i].bytes_read != 1) return 1;  // The retained range may have changed since StatBlob.
    std::cout << ranges[i].offset << ' ' << static_cast<unsigned>(bytes[i]) << '\n';
  }
}
```

</details>

## Limitations

A Blob has one active writer, a name of 1–1,024 bytes and up to 128 GiB of retained data. An Append or PRead accepts up to 64 MiB. MultiPRead accepts up to 128 ranges totaling 64 MiB. [SDK contracts](docs/design/sdk.md)

## Contributing

We welcome bug reports, reproducible workloads and focused pull requests. [Contribution guide](CONTRIBUTING.md) · [Issues](https://github.com/royguo/kytestore2.0/issues)

KyteStore is licensed under AGPL-3.0-only. [License](LICENSE) · [Third-party notices](THIRD_PARTY.md)
