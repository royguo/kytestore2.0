# KyteStore

[![Full unit tests on main](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)

Kytestore is a general-purpose distributed BLOB storage system that can power your database, object store, and more.

## BLOB API

Applications will address data by Blob ID and byte offset. The planned SDK lets an application choose replication or erasure coding when it creates a Blob, append bytes and read a byte range. An append reports its starting Blob offset and the number of bytes confirmed. KyteStore will manage Chunk placement, replica identities and repair behind this interface.

**The BLOB API is in development.** The C++ header declares `BlobSdk::CreateBlob`, `Blob::Append` and `Blob::Read`. The distributed implementation and SDK factory are pending. [BLOB interface](include/kytestore/blob_sdk.h)

## Development status

The ChunkServer persists Chunks on one disk, recovers them after restart, verifies page checksums and repairs sealed replicas. The single-node Chunk SDK exercises this data path. RootServer instances share a MySQL metastore to register ChunkServers, renew their sessions and resolve live disk endpoints. MetaServer placement and Blob metadata are under development. [Single-node SDK example](docs/publish/sdk.md#build-a-single-node-chunk-sdk-example) · [Replica repair](docs/publish/replica-repair.md) · [RootServer deployment](docs/publish/rootserver.md)

## Build and test

The default native build uses C++20, Clang and libc++. From the repository root, run the following commands for the default modules and their tests. The build guide covers the dependencies and additional options for a standalone SPDK-enabled ChunkServer. [Build instructions](docs/publish/build.md)

```sh
cmake -S . -B build -DBUILD_TESTING=ON
cmake --build build
ctest --test-dir build --output-on-failure
```

Find module contracts and design discussions in the [documentation index](docs/README.md). For test runners, benchmarks and contribution conventions, see the [test guide](tests/README.md) and [contribution guide](CONTRIBUTING.md).

Run `./build.sh` to package the single-node server, Client library and operator tools in `output/`. Use `chunk_tools` for live replica diagnostics, manual repair and offline metadata inspection. [Release bundle](docs/publish/build.md#relocatable-linux-bundle) · [Operator guide](docs/publish/chunk-tools.md)

## License

KyteStore is licensed under the GNU Affero General Public License, version 3 only (`AGPL-3.0-only`). Commercial use and hosting are permitted under its terms. Section 13 explains how a modified network service must offer its corresponding source to users interacting with it remotely. Third-party components retain their upstream licenses. [Project license](LICENSE) · [Third-party notices](THIRD_PARTY.md)
