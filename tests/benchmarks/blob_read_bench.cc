#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "kytestore/sdk.h"

namespace kytestore::bench {
static void Check(const Status& status) {
  if (status.ok()) return;
  std::fprintf(stderr, "%s (%s): %s\n", kytestore_status_label(status.code), kytestore_status_label(status.cause_code),
               status.message.c_str());
  std::exit(1);
}

static uint64_t DirectExtents(Sdk& sdk) {
  constexpr std::string_view metric = "kytestore_sdk_blob_read_extents_total{route=\"direct\"} ";
  std::string text;
  Check(sdk.GetMetricsText(text));
  const auto pos = text.find(metric);
  uint64_t value;
  if (pos == std::string::npos ||
      std::from_chars(text.data() + pos + metric.size(), text.data() + text.size(), value).ec != std::errc{}) {
    std::fprintf(stderr, "Missing direct read extent counter\n");
    std::exit(1);
  }
  return value;
}

static int Run(std::string_view seeds, std::string_view prefix) {
  constexpr size_t mib = 1U << 20, stripe = mib / 2;
  constexpr std::array names{"replica3", "aw8+3", "uaw8+3"};
  constexpr std::array types{ReplicaType::Replica, ReplicaType::EcAw, ReplicaType::EcUaw};
  std::array<Sdk, names.size()> sdks;
  std::array<BlobHandle, names.size()> readers;
  std::array<BlobId, names.size()> ids{};
  std::string input(4 * mib, 0), output(mib, 0);
  uint32_t state = 0x12345678;
  for (char& c : input) {
    state = state * 1664525 + 1013904223;
    c = static_cast<char>(state >> 24);
  }
  // Give each layout a fresh SDK, write the same bytes, then warm its read handle and connections.
  for (size_t i = 0; i < names.size(); ++i) {
    Check(sdks[i].Initialize({seeds}));
    const auto name = std::string(prefix) + "-" + names[i];
    BlobCreateOptions options{input.size(), types[i], name};
    if (types[i] == ReplicaType::Replica) {
      options.replica_count = 3;
    } else {
      options.ec = {8, 3, stripe};
    }
    Check(sdks[i].CreateBlob(options, ids[i]));
    BlobHandle writer;
    Check(sdks[i].OpenBlob(ids[i], BlobOpenMode::Append, writer));
    BlobAppendResult range{};
    Check(writer.Append(input, range));
    if (range.offset != 0 || range.length != input.size()) return 1;
    Check(writer.Close());
    Check(sdks[i].OpenBlob(ids[i], BlobOpenMode::ReadOnly, readers[i]));
    for (int warm = 0; warm < 6; ++warm) {
      size_t got = 0;
      Check(readers[i].PRead(0, output.data(), mib, got));
      if (got != mib || std::memcmp(input.data(), output.data(), got)) return 1;
    }
  }

  std::puts("round,layout,bytes,operations,direct_extents,p50_us,p95_us,p99_us");
  using Clock = std::chrono::steady_clock;
  for (size_t round = 0; round < 5; ++round) {
    for (size_t layout = 0; layout < names.size(); ++layout) {
      const auto i = (round + layout) % names.size();
      for (const size_t bytes : {size_t{4096}, mib}) {
        const uint64_t before = DirectExtents(sdks[i]);
        std::array<double, 32> samples;
        for (size_t j = 0; j < samples.size(); ++j) {
          const size_t offset = j % 4 * mib;
          size_t got = 0;
          const auto start = Clock::now();
          auto status = readers[i].PRead(offset, output.data(), bytes, got);
          samples[j] = std::chrono::duration<double, std::micro>(Clock::now() - start).count();
          Check(status);
          if (got != bytes || std::memcmp(input.data() + offset, output.data(), bytes)) return 1;
        }
        const auto extents = DirectExtents(sdks[i]) - before;
        std::sort(samples.begin(), samples.end());
        std::printf("%zu,%s,%zu,%zu,%llu,%.3f,%.3f,%.3f\n", round, names[i], bytes, samples.size(),
                    static_cast<unsigned long long>(extents), (samples[15] + samples[16]) / 2, samples[30],
                    samples[31]);
      }
    }
  }
  for (size_t i = 0; i < names.size(); ++i) {
    Check(readers[i].Close());
    Check(sdks[i].DeleteBlob(ids[i]));
  }
  return 0;
}
}  // namespace kytestore::bench

int main(int argc, char** argv) {
  if (argc == 3) return kytestore::bench::Run(argv[1], argv[2]);
  std::fprintf(stderr, "Usage: blob_read_bench RS_HOST:PORT NEW_BLOB_NAME_PREFIX\n");
  return 2;
}
