#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "metastore/fdb/io_counters.h"

namespace kytestore::benchmarks::metaserver {
using ProfileClock = std::chrono::steady_clock;
enum class Stage { Create, Open, Close, Claim, Report, OpenWrite, Delete, Prepare, Commit, Count };
using kyte::metastore::fdb::current_stage;
using kyte::metastore::fdb::native_transaction_size;
struct StageCost : kyte::metastore::fdb::IoCounters {
  std::vector<uint64_t> latency_us;  // Wall time in microseconds for each attempted service call.
  uint64_t busy = 0;                 // Attempts returning Busy, including serialization conflicts.
  uint64_t empty = 0;                // Successful claims finding no due work.
};
using StageProfile = std::array<StageCost, static_cast<size_t>(Stage::Count)>;
void WriteStageProfile(const char* path, const std::vector<StageProfile>& threads, bool native);
}  // namespace kytestore::benchmarks::metaserver
