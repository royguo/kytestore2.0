#pragma once

#include <functional>
#include <memory>

#include "metaserver/store.h"

namespace kytestore::benchmarks::metaserver {
struct BenchStores {
  std::unique_ptr<kyte::meta::MetadataStore> first;   // Catalog connection and process-local state for the first MS.
  std::unique_ptr<kyte::meta::MetadataStore> second;  // Independent MS adapter connected to the same durable catalog.
  std::function<uint64_t()> wal_position;  // Optional server-wide WAL byte position for before/after samples.
  bool fdb_counters = false;               // True when foreground reads and native commit waits are profiled.
};
// Each native provider links this factory with the common MS workload. It owns schema setup and adapter lifetime.
BenchStores OpenBenchStores(unsigned callers, uint64_t cluster_id);
}  // namespace kytestore::benchmarks::metaserver
