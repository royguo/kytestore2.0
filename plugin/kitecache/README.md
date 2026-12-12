# KiteCache Plugin

KiteCache runs a distributed key-value cache inside application processes. Each namespace has independent members, routes and storage. Read the [user guide](../../docs/guides/plugin-kitecache.md) for deployment, API semantics, recovery and writer tuning.

## Build and link

Install the Snappy development package with its CMake config, build the core SDK, then run `./build.sh --plugin kitecache`. The driver compiles and tests the plugin against the installed SDK and installs the static library, public header and CMake package in `output/kitecache/`. When using a host-linked SDK without a package manifest, use the same C++ standard library flags as the application. An ordinary KyteStore build leaves KiteCache disabled.

An application links `KyteStore::kitecache` from `find_package(KiteCache CONFIG REQUIRED)`. Supply both the SDK and KiteCache install prefixes to CMake. The application also needs the Snappy development package. Keep the initialized Blob SDK alive through `KiteCache::Close()`.

```cpp
#include <kytestore/kitecache/kitecache.h>

kytestore::Status OpenOrders(const kytestore::Sdk& blobs, kytestore::kitecache::KiteCache& cache) {
  kytestore::kitecache::KiteCacheOptions options;
  options.namespace_id = 1;
  options.capacity_bytes = 1ull << 30;
  options.shard_count = 2;
  options.bucket_count = 128;
  options.peer.advertise_ipv4 = 0x7f000001;  // Loopback for one host. Set a reachable IPv4 for multiple hosts.
  return cache.Initialize(blobs, options);
}
```

## Initialize and route requests

Create the business namespace beforehand. A writable opener can create the instance. Only Data SSTs and separated BlobDB values use the selected data layout. They default to one replica. Policy SSTs, bucket directories and the descriptor always use three replicas, including when the user selects EC. Provide at least three writable placements. Set `options.peer.read_only = 1` to join an existing instance as a reader. Capacity, shard count, bucket count and redundancy must match on every open. Capacity limits the live, uncompressed key and value bytes, divided evenly among buckets. Lower bucket IDs receive the remainder bytes. Conflicting configurations return CONFLICT before registration. The caller can inspect the descriptor Blob ID, RS-assigned SDK and shard IDs, and the buckets served locally through `LocalShard`.

Any active writer accepts `Put`, `Get`, `Delete`, `Exist` and `Touch`. It uses the local routing snapshot to forward a nonlocal key directly to the current owner. The owner applies TTL, LRU and capacity checks. `Flush` covers the caller's local buckets only. A standby returns `BUSY` until it takes ownership.

Use the same `peer.max_message_bytes` on all members. The default is 1 MiB and the limit is 16 MiB. Allow 37 bytes plus the binary key and Put value for requests, and the entire value for Get replies. Rebuild all members together for the KCV1 peer format. A handoff can return `BUSY`, `CONFLICT` or `UNAVAILABLE`. A lost write reply returns `OUTCOME_UNKNOWN`. Reconcile that key before issuing a new mutation.

Only use KiteCache for data you can regenerate. A confirmed loss of an immutable input can reset its entire bucket. Unpublished changes can disappear on a crash. Check `EvictionStats::bucket_rebuilds` through `GetEvictionStats` to monitor automatic recovery.

## Background maintenance

Active writers start both maintenance workers automatically. The Eviction Worker removes expired keys and evicts least recently used keys under capacity pressure. RocksDB compacts the resulting versions and deletions. The [House Cleaner](../../docs/guides/plugin-kitecache.md#house-cleaner) runs on the shard controller thread and unlinks obsolete remote files, including abandoned uploads from former writers. Tune it through `KiteCacheOptions::house_cleaner` and monitor it with `GetHouseCleanerStats`.

## Source map

| Directory | Responsibility |
|---|---|
| [Public C++ header](include/kytestore/kitecache/kitecache.h) and [entry point](src/kitecache.cc) | API, lifecycle, validated settings, descriptor and peer initialization |
| [Shard](src/shard/) | Key placement, lease renewal, ownership changes and single-hop forwarding |
| [Bucket](src/bucket/) | Data and Policy column families, capacity, publication and bucket recovery |
| [Blob filesystem](src/bucket/blob_fs/) | Remote readers, streamed writers, per-file layout and lifetime tracking |
| [Eviction](src/eviction/) | Rotating TTL and LRU sweeps and pressure admission. RocksDB selects compactions. |
| [House Cleaner](src/house_cleaner/) | Grant-scoped takeover, event-driven and periodic recovery of unreferenced remote files |
| [Unit tests](tests/ut/) and [Chaos tests](tests/chaos/) | Standalone `kitecache_ut` and `kitecache_chaos_client` binaries |

[Run the example](../../docs/guides/plugin-kitecache.md#run-the-example) · [Run the tests](../../docs/guides/plugin-kitecache.md#verify-a-build) · [Shared SDK protocol](../../docs/design/plugin-runtime.md)
