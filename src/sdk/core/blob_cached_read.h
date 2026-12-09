#pragma once
#include <algorithm>
#include <array>
#include <span>

#include "blob_deadline.h"
#include "blob_read_planner.h"
#include "client/chunk_cache.h"
#include "common/iovec_range.h"
#include "common/system_util.h"
#include "kytestore/chunk_sdk.h"

namespace kytestore::blob {
// Serve an immutable, already-authorized physical read from local SSD extents and the original CS route.
// Directory lookups, source health and distributed recovery remain with the caller.
class BlobCachedRead {
 public:
  template <class Remote>
  static Status Read(kytestore_chunk_cache& cache, const client::CacheSource& source, uint64_t offset,
                     std::span<const iovec> output, size_t length, const Remote& remote) {
    if (output.size() > BlobReadPlanner::kMaxSegments) return remote(offset, output, length);
    const auto deadline = BlobDeadline::Current();
    const auto local = [&](size_t at, size_t left, uint64_t budget) {
      auto run = kytestore_chunk_cache_probe(&cache, source, offset + at, left);
      if (run.resident)
        run.resident = kytestore_chunk_cache_transfer(&cache, source, offset + at, output, at, run.bytes, false,
                                                      std::min(budget, deadline.Remaining()));
      return run;
    };
    const auto fetch = [&](size_t start, size_t bytes) {
      std::array<iovec, BlobReadPlanner::kMaxSegments> slice;
      auto buffers = output;
      if (bytes != length) {
        size_t count = 0;
        if (!VisitIovecRange(output, start, bytes, [&](iovec part) { slice[count++] = part; }))
          return Status{KYTESTORE_INVALID_ARGUMENT, "incomplete cache read buffers"};
        buffers = std::span(slice).first(count);
      }
      auto status = remote(offset + start, buffers, bytes);
      if (status.ok())
        kytestore_chunk_cache_transfer(&cache, source, offset + start, buffers, 0, bytes, true, deadline.Remaining());
      return status;
    };
    return Gaps(length, std::min(kLocalBudgetUs, deadline.Remaining() / 4), local, fetch, SystemUtil::MonotonicMicros);
  }

  // Verify resident bytes before starting fills that could temporarily pin their cache file for writing.
  // Bound both stack usage and local I/O time. A remote gap consumes only the caller's overall deadline.
  template <class Local, class Remote, class Clock>
  static Status Gaps(size_t length, uint64_t budget, const Local& local, const Remote& fetch, const Clock& now) {
    size_t at = 0;
    while (at < length) {
      std::array<Gap, kGapBatch> gaps;
      size_t count = 0, gap = at;
      while (at < length && budget && count < gaps.size() - 1) {
        const auto start = now();
        const auto run = local(at, length - at, budget);
        budget -= std::min(budget, now() - start);
        if (run.resident) {
          if (gap != at) gaps[count++] = {gap, at - gap};
          gap = at + run.bytes;
        }
        at += run.bytes;
      }
      if (!budget) at = length;
      if (gap != at) gaps[count++] = {gap, at - gap};
      for (const auto& [offset, bytes] : std::span(gaps).first(count)) {
        auto status = fetch(offset, bytes);
        if (!status.ok()) return status;
      }
    }
    return {};
  }

 private:
  static constexpr uint64_t kLocalBudgetUs = 10'000;
  static constexpr size_t kGapBatch = 32;
  struct Gap {
    size_t offset;  // First missing byte relative to the requested range.
    size_t bytes;   // Consecutive bytes to fetch, possibly spanning cache files.
  };
};
}  // namespace kytestore::blob
