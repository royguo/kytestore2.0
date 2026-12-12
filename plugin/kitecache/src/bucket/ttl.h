#pragma once

#include <rocksdb/compaction_filter.h>

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace kytestore::kitecache {
namespace engine = ROCKSDB_NAMESPACE;

// Unix milliseconds keep an absolute deadline valid across hosts and restarts.
using BucketClock = uint64_t (*)();
uint64_t BucketNowMs();

// Bytewise order groups all binary keys with the same user prefix. A zero byte escapes as 00 ff, and
// 00 00 terminates a complete key. The final uint32 encodes the TTL flag and original byte count.
class BucketKey {
 public:
  static constexpr uint32_t kWithDeadline = 1u << 31;
  static constexpr size_t kMaxSuffix = 2 + sizeof(uint64_t) + sizeof(uint32_t);
  static std::string Prefix(std::string_view key);
  static std::string SeekKey(std::string_view key);
  static std::string Encode(std::string_view key, uint64_t deadline_ms);
  static bool Parse(std::string_view encoded, uint32_t& length, uint64_t& deadline);
  static bool Decode(std::string_view encoded, std::string& key, uint64_t& deadline);
  static bool Expired(std::string_view encoded, uint64_t now_ms);
};

std::shared_ptr<engine::CompactionFilterFactory> MakeTtlFilterFactory(BucketClock clock);
}  // namespace kytestore::kitecache
