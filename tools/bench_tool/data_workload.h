#pragma once
#include <cstring>

#include "driver.h"
#include "kytestore/c/io_limits.h"

namespace kytestore::bench {
// Generate reproducible contents per worker and logical block. Checking the full buffer detects
// wrong offsets and corruption even when the transport and the server both return success.
class DataPattern {
 public:
  DataPattern(unsigned w, uint64_t seed, size_t bytes) : payload(bytes, '\0'), destination(bytes, '\0') {
    std::mt19937_64 random(seed + w);
    for (size_t i = 0; i < bytes; i += 8) {
      auto n = random();
      std::memcpy(payload.data() + i, &n, std::min<size_t>(8, bytes - i));
    }
    salt_ = random();
  }
  const std::string& Block(uint64_t index) {
    auto tag = salt_ ^ index;
    std::memcpy(payload.data(), &tag, std::min<size_t>(8, payload.size()));
    return payload;
  }
  std::string payload;      // Expected logical block bytes, private to the lane.
  std::string destination;  // Mutable PRead buffer for that same lane.
  uint64_t count = 0;       // Number of confirmed contiguous blocks.
 private:
  uint64_t salt_;  // Seed for the offset marker at the start of each block.
};

template <class Store>
int DataWorkload(Store& store, std::string_view mode, const Arguments& a, const Load& load) {
  const auto bytes = a.Number("--bytes", 65536U), blocks = a.Number("--working-set", 32U);
  if (!bytes || bytes > KYTESTORE_IO_HARD_LIMIT || !blocks || (mode != "append" && mode != "pread"))
    throw std::invalid_argument("expected append or pread with a positive block and working set");
  const auto verification = a.Get("--verify", "timed");
  if (verification != "timed" && verification != "after") throw std::invalid_argument("expected --verify timed|after");
  const uint64_t capacity = uint64_t(bytes) * (mode == "append" ? load.operations : blocks);
  if (capacity > (UINT64_C(128) << 30)) throw std::invalid_argument("worker extent exceeds 128 GiB");
  std::vector<DataPattern> lanes;
  lanes.reserve(load.workers);
  auto write = [&](unsigned w) {
    auto& l = lanes[w];
    store.Append(w, l.count * bytes, l.Block(l.count));
    ++l.count;
  };
  auto read = [&](unsigned w, uint64_t index, bool verify) {
    auto& l = lanes[w];
    store.Read(w, index * bytes, l.destination);
    if (verify && l.destination != l.Block(index))
      throw std::runtime_error("readback content differs at block " + std::to_string(index));
  };
  try {
    for (unsigned w = 0; w < load.workers; ++w) {
      lanes.emplace_back(w, load.seed, bytes);
      store.Create(w, capacity);
      if (mode == "pread") {
        for (unsigned i = 0; i < blocks; ++i) write(w);
        store.OpenReader(w);
      }
    }
    Measure(load, mode, [&](unsigned w, unsigned i) {
      if (mode == "append")
        write(w);
      else
        read(w, (uint64_t(i) * 2654435761ULL + w + load.seed) % blocks, verification == "timed");
      return bytes;
    });
    // Check every successful Append through a fresh reader before releasing benchmark-owned objects.
    if (mode == "append" || verification == "after")
      for (unsigned w = 0; w < load.workers; ++w) {
        if (mode == "append") store.OpenReader(w);
        for (uint64_t i = 0; i < lanes[w].count; ++i) read(w, i, true);
      }
  } catch (...) {
    store.Cleanup();
    throw;
  }
  return store.Cleanup() ? 0 : 1;
}
}  // namespace kytestore::bench
