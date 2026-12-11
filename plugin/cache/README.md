# Cache instance initialization

Build the core SDK first, then run `./build_plugins.sh --plugin cache`. The driver compiles and tests the plugin against the installed SDK and installs the static library, public header, CMake package and this guide in `output/cache/`. When using a host-linked SDK without a package manifest, use the same C++ standard library flags as the application. An ordinary KyteStore build leaves Cache disabled.

An application links `KyteStore::cache` from `find_package(KyteStoreCache CONFIG REQUIRED)`. Supply both the SDK and Cache install prefixes to CMake. Keep the initialized Blob SDK alive through `Cache::Close()`.

```cpp
#include <kytestore/cache/cache.h>

kytestore::Status OpenOrders(const kytestore::Sdk& blobs, kytestore::cache::Cache& cache) {
  kytestore::cache::Options options;
  options.namespace_id = 1;
  options.directory = "orders";
  options.capacity_bytes = 1ull << 30;
  options.shard_count = 2;
  options.bucket_count = 128;
  options.peer.advertise_ipv4 = 0x7f000001;  // Loopback for one host. Set a reachable IPv4 for multiple hosts.
  return cache.Initialize(blobs, options);
}
```

Create the business namespace beforehand. A writable opener can create the instance. Its configuration Blob uses the Blob SDK's default three replicas, so initial creation requires three writable storage placements. Set `options.peer.read_only = 1` to join an existing directory as a reader. Capacity, shard count and bucket count must match exactly on every open. Conflicting configurations return CONFLICT before registration. The caller can inspect the descriptor Blob ID, RS-assigned SDK and shard IDs, and current bucket owners.

Put, Get, Delete, Exist and Touch reserve the public data-plane signatures. An initialized handle returns UNSUPPORTED for them. TTL and per-bucket eviction belong to the next development stage.

[Directory protocol and verification](../../docs/design/plugin-runtime.md)
