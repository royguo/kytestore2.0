#include <sys/resource.h>

#include <algorithm>
#include <chrono>
#include <iostream>
#include <map>
#include <stdexcept>
#include <type_traits>

#include "chunkserver/local_chunk.h"
using namespace kyte::v2::local;
namespace kytestore::benchmarks::localkv {
class MapBaseline {
 public:
  Result Get(uint64_t id, ChunkState& state) {
    const auto it = map_.find(id);
    if (it == map_.end()) return {Code::kNotFound, ""};
    state = it->second;
    return {};
  }
  Result Put(uint64_t id, const ChunkState& state) {
    map_.insert_or_assign(id, state);
    return {};
  }

 private:
  std::map<uint64_t, ChunkState> map_;
};
uint64_t Next(uint64_t& value) {
  value ^= value << 13;
  value ^= value >> 7;
  value ^= value << 17;
  return value;
}
template <class KV>
void Run(const char* name, size_t records, size_t operations) {
  MetadataBudget budget({MetadataOptions::kMaxRecords, 256ULL << 20});
  auto kv = [&] {
    if constexpr (std::is_same_v<KV, MemoryLocalKV>)
      return KV(4096, &budget);
    else
      return KV();
  }();
  for (size_t i = 0; i < records; ++i)
    if (!kv.Put(i, ChunkState{static_cast<uint64_t>(i), ChunkStatus::Writable}).ok())
      throw std::runtime_error("populate");
  uint64_t random = 12345, checksum = 0;
  const auto start = std::chrono::steady_clock::now();
  for (size_t i = 0; i < operations; ++i) {
    const auto id = Next(random) % records;
    ChunkState state;
    if (!kv.Get(id, state).ok()) throw std::runtime_error("lookup");
    checksum += state.length;
    if (i % 2 == 0) {
      ++state.length;
      if (!kv.Put(id, state).ok()) throw std::runtime_error("update");
    }
  }
  const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  std::cout << name << ',' << records << ',' << operations << ',' << seconds << ',' << operations / seconds << ','
            << seconds * 1e9 / operations << ',' << checksum << ',' << usage.ru_maxrss << '\n';
}
}  // namespace kytestore::benchmarks::localkv
void RunCrc(size_t bytes, size_t iterations) {
  std::string input(bytes, 'x');
  uint64_t checksum = 0;
  const auto start = std::chrono::steady_clock::now();
  for (size_t i = 0; i < iterations; ++i) {
    input[i % bytes] = static_cast<char>(i);
    checksum += Crc32c(input);
  }
  const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
  std::cout << "implementation,bytes,iterations,seconds,MiB_s,ns_per_crc,checksum\n";
  std::cout << "Crc32c," << bytes << ',' << iterations << ',' << seconds << ','
            << bytes * iterations / seconds / 1048576.0 << ',' << seconds * 1e9 / iterations << ',' << checksum << '\n';
}
int main(int argc, char** argv) {
  using namespace kytestore::benchmarks::localkv;
  if (argc != 4) {
    std::cerr << "usage: localkv_bench map|kv|crc RECORDS_OR_BYTES ITERATIONS\n";
    return 2;
  }
  try {
    const size_t records = std::stoull(argv[2]), operations = std::stoull(argv[3]);
    if (!records || !operations) return 2;
    if (std::string(argv[1]) == "crc") {
      RunCrc(records, operations);
      return 0;
    }
    std::cout << "implementation,records,iterations,seconds,iterations_s,ns_per_iteration,checksum,maxrss_KiB\n";
    if (std::string(argv[1]) == "map")
      Run<MapBaseline>("std_map", records, operations);
    else if (std::string(argv[1]) == "kv")
      Run<MemoryLocalKV>("MemoryLocalKV", records, operations);
    else
      return 2;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
