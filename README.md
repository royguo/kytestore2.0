# KyteStore

[![Full unit tests on main](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)

Kytestore is a general-purpose distributed BLOB storage system that can power your database, object store, and more.

## BLOB API

The C++17 SDK exposes an append-only Blob by name and stable ID. Include `<kytestore/sdk.h>`, link `KyteStore::sdk_cpp`, and initialize the client with `sdk.Initialize({"127.0.0.1:19001"})`. Set the name, capacity and replication policy in `BlobCreateOptions`, then call `sdk.CreateBlob(options, id)`. Other applications can resolve any hard link with `LookupBlobId` and open the same ID.

Use `Append` and `PRead` on the open handle, or their asynchronous counterparts. A successful Append returns the Blob offset and length. `Sync` requests a durable boundary. `TruncateBlob` shortens the tail and `FTruncateBlob` releases whole Chunks from the front while preserving absolute offsets. The SDK implements local calls and validation. Distributed operations currently return `Unsupported` pending the MetaServer data service. [SDK calls and completion semantics](docs/publish/sdk.md#blob-interface)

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
