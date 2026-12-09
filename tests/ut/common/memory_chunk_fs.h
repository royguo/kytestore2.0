#pragma once

#include <map>

#include "chunkserver/local_chunk.h"

namespace kytestore::tests::storage_fixture {
using namespace kyte::v2::local;

// Pages are isolated by logical ID and physical generation, just as staged replacements are on disk.
class MemoryFS : public ChunkFS {
 public:
  std::map<ChunkObjectKey, std::map<std::uint64_t, Page>> chunks;
  int fail_after_writes = -1;  // Successful pages remaining before EIO. A negative value disables injection.
  bool fail_reads = false;
  bool read_busy = false, write_busy = false;
  uint64_t busy_page = UINT64_MAX;  // Reject writes to this page index in any physical generation.
  size_t BatchPages() const override { return 2; }
  DiskAllocationSpace space;
  std::function<void()> on_create;  // One-shot hook before the object becomes visible.
  Result GetDiskAllocation(DiskAllocationSpace& out) const override {
    out = space;
    return {};
  }
  int read_count = 0;
  Result Create(ChunkObjectKey object, ChunkCreateProfile, uint64_t) override {
    if (auto callback = std::move(on_create)) callback();
    if (!chunks.emplace(object, std::map<std::uint64_t, Page>{}).second) {
      return {Code::kAlreadyExists, "physical file exists"};
    }
    return {};
  }
  Result ReadPage(ChunkObjectKey object, std::uint64_t index, Page& page, IoTrace* = nullptr) override {
    ++read_count;
    if (read_busy) return {Code::kBusy, {}};
    if (fail_reads) return {Code::kIoError, "injected read failure"};
    const auto chunk = chunks.find(object);
    if (chunk == chunks.end()) return {Code::kNotFound, "missing file"};
    const auto entry = chunk->second.find(index);
    if (entry == chunk->second.end()) return {Code::kIoError, "short read"};
    page = entry->second;
    return {};
  }
  Result WritePage(ChunkObjectKey object, std::uint64_t index, const Page& page, IoTrace* = nullptr) override {
    if (write_busy || index == busy_page) return {Code::kBusy, {}};
    if (fail_after_writes == 0) return {Code::kIoError, "injected write failure"};
    if (fail_after_writes > 0) --fail_after_writes;
    const auto chunk = chunks.find(object);
    if (chunk == chunks.end()) return {Code::kNotFound, "missing file"};
    chunk->second[index] = page;
    return {};
  }
};
}  // namespace kytestore::tests::storage_fixture
