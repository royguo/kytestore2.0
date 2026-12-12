# Cache instance initialization

Install the Snappy development package with its CMake config, build the core SDK, then run `./build.sh --plugin cache`. The driver compiles and tests the plugin against the installed SDK and installs the static library, public header and CMake package in `output/cache/`. When using a host-linked SDK without a package manifest, use the same C++ standard library flags as the application. An ordinary KyteStore build leaves Cache disabled.

An application links `KyteStore::cache` from `find_package(KyteStoreCache CONFIG REQUIRED)`. Supply both the SDK and Cache install prefixes to CMake. The application also needs the Snappy development package. Keep the initialized Blob SDK alive through `Cache::Close()`.

```cpp
#include <kytestore/cache/cache.h>

kytestore::Status OpenOrders(const kytestore::Sdk& blobs, kytestore::cache::Cache& cache) {
  kytestore::cache::Options options;
  options.namespace_id = 1;
  options.capacity_bytes = 1ull << 30;
  options.shard_count = 2;
  options.bucket_count = 128;
  options.peer.advertise_ipv4 = 0x7f000001;  // Loopback for one host. Set a reachable IPv4 for multiple hosts.
  return cache.Initialize(blobs, options);
}
```

Create the business namespace beforehand. A writable opener can create the instance. By default, the configuration Blob uses three replicas. A replicated cache can select its own replica count. EC caches keep three copies of the configuration Blob. Set `options.peer.read_only = 1` to join an existing instance as a reader. Capacity, shard count, bucket count and redundancy must match on every open. Capacity limits the live, uncompressed key and value bytes, divided evenly among buckets. Lower bucket IDs receive the remainder bytes. Conflicting configurations return CONFLICT before registration. The caller can inspect the descriptor Blob ID, RS-assigned SDK and shard IDs, and the buckets served locally through `LocalShard`.

Any active writer accepts `Put`, `Get`, `Delete`, `Exist` and `Touch`. It uses the local routing snapshot to forward a nonlocal key directly to the current owner. The owner applies TTL, LRU and capacity checks. `Flush` covers the caller's local buckets only. A standby returns `BUSY` until it takes ownership.

Use the same `peer.max_message_bytes` on all members. The default is 1 MiB and the limit is 16 MiB. Allow 37 bytes plus the binary key and Put value for requests, and the entire value for Get replies. Rebuild all members together for the KCV1 peer format. A handoff can return `BUSY`, `CONFLICT` or `UNAVAILABLE`. A lost write reply returns `OUTCOME_UNKNOWN`. Reconcile that key before issuing a new mutation.

[Shared SDK protocol and verification](../../docs/design/plugin-runtime.md)
