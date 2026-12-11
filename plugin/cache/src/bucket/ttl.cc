#include "bucket/ttl.h"

#include <time.h>

#include <new>

#include "bucket/encoding.h"

namespace kytestore::cache {
uint64_t BucketNowMs() {
  struct timespec ts {};
  clock_gettime(CLOCK_REALTIME, &ts);
  return uint64_t(ts.tv_sec) * 1000 + ts.tv_nsec / 1000000;
}

std::string BucketKey::Prefix(std::string_view key) {
  std::string out;
  out.reserve(key.size() + kMaxSuffix);
  for (auto pos = key.find('\0'); pos != key.npos; pos = key.find('\0')) {
    out.append(key.substr(0, pos + 1));
    out.push_back('\xff');
    key.remove_prefix(pos + 1);
  }
  out.append(key);
  return out;
}

std::string BucketKey::SeekKey(std::string_view key) {
  auto out = Prefix(key);
  out.append("\0\0", 2);
  return out;
}

std::string BucketKey::Encode(std::string_view key, uint64_t deadline_ms) {
  auto out = SeekKey(key);
  if (deadline_ms) encoding::Append(out, deadline_ms, 8);
  encoding::Append(out, key.size() | (deadline_ms ? kWithDeadline : 0), 4);
  return out;
}

bool BucketKey::Parse(std::string_view encoded, uint32_t& length, uint64_t& deadline) {
  if (encoded.size() < 6) return false;
  auto footer = static_cast<uint32_t>(encoding::Read(encoded.substr(encoded.size() - 4)));
  const bool ttl = footer & kWithDeadline;
  const size_t suffix = ttl ? kMaxSuffix : 6;
  length = footer & ~kWithDeadline;
  if (encoded.size() < suffix + length || encoded.size() > suffix + 2ull * length) return false;
  const size_t end = encoded.size() - suffix;
  if (encoded[end] || encoded[end + 1]) return false;
  deadline = ttl ? encoding::Read(encoded.substr(end + 2, 8)) : 0;
  return !ttl || deadline != 0;
}

bool BucketKey::Decode(std::string_view encoded, std::string& key, uint64_t& deadline) {
  uint32_t length = 0;
  if (!Parse(encoded, length, deadline)) return false;
  encoded.remove_suffix(deadline ? kMaxSuffix : 6);
  key.clear();
  key.reserve(length);
  for (size_t i = 0; i < encoded.size(); ++i) {
    key.push_back(encoded[i]);
    if (encoded[i] == '\0' && (++i == encoded.size() || encoded[i] != '\xff')) return false;
  }
  return key.size() == length;
}

bool BucketKey::Expired(std::string_view encoded, uint64_t now_ms) {
  uint32_t length = 0;
  uint64_t deadline = 0;
  return Parse(encoded, length, deadline) && deadline && deadline <= now_ms;
}

class BucketTtlFilter final : public engine::CompactionFilter {
 public:
  explicit BucketTtlFilter(uint64_t cutoff) : cutoff_(cutoff) {}
  const char* Name() const override { return "KyteStoreCacheTtl"; }

  Decision FilterV2(int, const engine::Slice& key, ValueType type, const engine::Slice&, std::string*,
                    std::string*) const override {
    return type == ValueType::kValue ? Decide(key) : Decision::kKeep;
  }

  // For RocksDB's integrated BlobDB, returning a final decision here avoids fetching the separate value.
  Decision FilterBlobByKey(int, const engine::Slice& key, std::string*, std::string*) const override {
    return Decide(key);
  }

 private:
  Decision Decide(const engine::Slice& key) const {
    // An ordinary deletion masks older versions of the same physical key in deeper levels.
    return BucketKey::Expired(key.ToStringView(), cutoff_) ? Decision::kRemove : Decision::kKeep;
  }
  const uint64_t cutoff_;  // Unix milliseconds sampled once at the start of this compaction.
};

class BucketTtlFilterFactory final : public engine::CompactionFilterFactory {
 public:
  explicit BucketTtlFilterFactory(BucketClock clock) : clock_(clock) {}
  const char* Name() const override { return "KyteStoreCacheTtlFactory"; }

  std::unique_ptr<engine::CompactionFilter> CreateCompactionFilter(const engine::CompactionFilter::Context&) override {
    // Reclamation can wait for another pass. Never throw across the RocksDB callback boundary.
    return std::unique_ptr<engine::CompactionFilter>(new (std::nothrow) BucketTtlFilter(clock_()));
  }

 private:
  const BucketClock clock_;  // Thread-safe clock used by the foreground expiry checks too.
};

std::shared_ptr<engine::CompactionFilterFactory> MakeTtlFilterFactory(BucketClock clock) {
  return std::make_shared<BucketTtlFilterFactory>(clock);
}
}  // namespace kytestore::cache
