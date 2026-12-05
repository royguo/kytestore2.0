// Benchmark-only ChunkServer. The normal RPC, membership and physical Seal paths run against volatile page storage.
#include <algorithm>
#include <array>
#include <map>

#include "service/chunkserver_runner.h"

namespace kyte::benchmarks {
using namespace v2::local;
class RamDisk final : public ChunkFS {
 public:
  Result Create(ChunkObjectKey id, ChunkCreateProfile, uint64_t) override {
    if (!chunks_.try_emplace(id).second) return {Code::kAlreadyExists, "existing RAM Chunk"};
    return {};
  }
  Result Recover(MemoryLocalKV&, RecoveryStats&) override { return {}; }
  Result SyncCreated(ChunkObjectKey) override { return {}; }
  Result SyncData(ChunkObjectKey) override { return {}; }
  Result Seal(ChunkObjectKey, uint64_t, uint64_t, uint64_t) override { return {}; }
  Result Delete(ChunkObjectKey id) override {
    chunks_.erase(id);
    return {};
  }
  Result AuditMappings(MemoryLocalKV&, const std::atomic<bool>&, BlobAuditStats&) override { return {}; }
  size_t BatchPages() const override { return 64; }
  Result WritePages(ChunkObjectKey id, uint64_t first, std::span<const Page> pages, IoTrace*, IoDeadline) override {
    auto& data = chunks_.at(id);
    for (const auto& page : pages) {
      if (first < data.prefix.size()) data.prefix[first] = page;
      data.suffix[first % data.suffix.size()] = page;
      ++first;
    }
    data.end = std::max(data.end, first);
    return {};
  }
  Result WritePage(ChunkObjectKey id, uint64_t i, const Page& page, IoTrace*) override {
    return WritePages(id, i, {&page, 1}, nullptr, {});
  }
  Result ReadPage(ChunkObjectKey id, uint64_t i, Page& page, IoTrace*) override {
    const auto& data = chunks_.at(id);
    if (i >= data.end)
      page = {};
    else if (i < data.prefix.size())
      page = data.prefix[i];
    else if (data.end - i <= data.suffix.size())
      page = data.suffix[i % data.suffix.size()];
    else
      return {Code::kOutOfRange, "benchmark keeps only prefix and suffix witness pages"};
    return {};
  }
  static Result Open(const ChunkServerConfig& cfg, DiskMetadataDirectory&, MetadataBudget&,
                     std::unique_ptr<ChunkFS>& fs) {
    if (!cfg.spdk.format) return {Code::kInvalidArgument, "RAM disks require a fresh benchmark directory"};
    fs = std::make_unique<RamDisk>();
    return {};
  }

 private:
  struct Witness {
    std::array<Page, 2> prefix{};   // Beginning of every physical unit, checked after publication.
    std::array<Page, 64> suffix{};  // Ring of final pages for tail merging and read-back verification.
    uint64_t end = 0;               // Highest written physical page index plus one.
  };
  std::map<ChunkObjectKey, Witness> chunks_;
};
}  // namespace kyte::benchmarks

int main(int argc, char** argv) {
  return kyte::v2::local::ChunkServerHost::Main(argc, argv, kyte::benchmarks::RamDisk::Open);
}
