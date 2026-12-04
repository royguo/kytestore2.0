#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <future>
#include <iostream>
#include <string_view>
#include <thread>
#include <vector>

#include "../chaos/blob_chaos.h"

extern "C" void kyte_trial_discard_receipt(uint64_t) __attribute__((weak));
extern "C" uint64_t kyte_trial_discarded_bytes() __attribute__((weak));

namespace kytestore::experiments {
using chaos::Check;
using chaos::Require;
using Clock = std::chrono::steady_clock;

static size_t Number(std::string_view text) {
  size_t n{};
  auto [last, error] = std::from_chars(text.data(), text.data() + text.size(), n);
  Require(error == std::errc{} && last == text.data() + text.size(), "invalid number");
  return n;
}

static void Barrier() {
  std::cout << "READY" << std::endl;
  std::string line;
  Require(std::getline(std::cin, line) && line == "continue", "lost controller");
}

static void Append(BlobHandle& writer, std::string_view bytes, size_t offset) {
  BlobAppendResult result{};
  Check(writer.Append(bytes, result), "append");
  Require(result.offset == offset && result.length == bytes.size(), "wrong public receipt");
}

static void Verify(BlobHandle& reader, std::string_view source) {
  // Bound verification memory separately from the size of the timed request.
  for (size_t at = 0; at < source.size(); at += 256 << 10)
    chaos::ReadExactly(reader, at, source.substr(at, 256 << 10), false);
}

static void Multi(BlobHandle& reader, std::string_view source, size_t index) {
  constexpr size_t bytes = 4096;
  std::array<std::array<char, bytes>, 4> buffers;
  std::array<BlobReadRange, 4> requests{};
  for (size_t i = 0; i < requests.size(); ++i) {
    const auto offset = (index * 9973 + i * 131071) % (source.size() - bytes);
    requests[i] = {offset, buffers[i].data(), bytes, 0, {}};
  }
  Check(reader.MultiPRead(requests.data(), requests.size()), "MultiPRead");
  for (const auto& r : requests)
    Require(r.status.code == KYTESTORE_OK && r.bytes_read == bytes &&
                !source.compare(r.offset, bytes, static_cast<const char*>(r.buffer), bytes),
            "different MultiPRead bytes");
}

static void Recover(Sdk& sdk, const char* name, std::string_view source, size_t prefix, size_t stripe) {
  BlobId id{};
  Check(sdk.LookupBlobId(name, id), "lookup after ambiguous Append");
  BlobHandle writer;
  auto end = Clock::now() + std::chrono::seconds(40);
  for (;;) {
    auto status = sdk.OpenBlob(id, BlobOpenMode::Append, writer);
    if (status.ok()) break;
    if (Clock::now() >= end) Check(status, "take over writer");
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }
  BlobAppendResult result{};
  const auto marker = chaos::Payload(938524, stripe);
  Check(writer.Append(marker, result), "successor append");
  Require(result.offset >= prefix && result.offset <= source.size() && result.length == stripe, "invalid takeover EOF");
  Check(writer.Close(), "close successor");
  BlobHandle reader;
  Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader), "new reader after takeover");
  Verify(reader, source.substr(0, result.offset));
  chaos::ReadExactly(reader, result.offset, marker, false);
  Check(reader.Close(), "close reader");
  std::cout << "recovered," << result.offset << ',' << stripe << std::endl;
}

static void Mixed(Sdk& sdk, BlobHandle& foreground, const char* name, std::string_view source, size_t prefix,
                  size_t calls, bool read) {
  // Both application threads submit through the same SDK. Offer one 4 MiB Append every 60 ms.
  constexpr size_t block = 4U << 20, requests = 6, small = 4096;
  const auto input = chaos::Payload(14421, block);
  const auto bg_name = std::string(name) + "-background";
  BlobId id{};
  Check(sdk.CreateBlob({32U << 20, ReplicaType::EcUaw, bg_name, {8, 3, 512U << 10}}, id), "create background");
  BlobHandle bg;
  Check(sdk.OpenBlob(id, BlobOpenMode::Append, bg), "open background");
  Append(bg, input.substr(0, 512U << 10), 0);
  Barrier();
  const auto start = Clock::now() + std::chrono::milliseconds(8);
  auto bg_job = std::async(std::launch::async, [&] {
    double total_us = 0;
    for (size_t n = 0; n < requests; ++n) {
      std::this_thread::sleep_until(start + std::chrono::milliseconds(60 * n));
      const auto t = Clock::now();
      Append(bg, input, (512U << 10) + block * n);
      total_us += std::chrono::duration<double, std::micro>(Clock::now() - t).count();
    }
    return total_us;
  });
  const auto cpu_start = std::clock();
  std::vector<double> times(calls);
  for (size_t i = 0; i < calls; ++i) {
    std::this_thread::sleep_until(start + std::chrono::microseconds(1500 * i));
    const auto t = Clock::now();
    if (read) {
      const auto offset = i * 99571 % (prefix - small + 1);
      chaos::ReadExactly(foreground, offset, source.substr(offset, small), false);
    } else {
      const auto offset = prefix + i * small;
      Append(foreground, source.substr(offset, small), offset);
    }
    times[i] = std::chrono::duration<double, std::micro>(Clock::now() - t).count();
  }
  const double background = bg_job.get(), cpu_us = 1e6 * (std::clock() - cpu_start) / CLOCKS_PER_SEC;
  Check(bg.Close(), "publish background");
  BlobHandle reader;
  Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader), "open background reader");
  for (size_t i = 0; i < requests; ++i) chaos::ReadExactly(reader, (512U << 10) + i * block, input, false);
  Check(reader.Close(), "close background reader");
  if (!read) Verify(foreground, source);
  Check(foreground.Close(), "close foreground");
  for (auto n : times) std::printf("latency,%.3f\n", n);
  std::printf("background,%.3f\ncpu,%.3f\n", background, cpu_us);
}

static size_t Metric(Sdk& sdk, std::string_view name) {
  std::string metrics;
  Check(sdk.GetMetricsText(metrics), "SDK budget metrics");
  const auto key = "\n" + std::string(name) + " ";
  const auto begin = metrics.find(key);
  Require(begin != metrics.npos, "missing SDK budget metric");
  const auto at = begin + key.size();
  return Number(std::string_view(metrics).substr(at, metrics.find('\n', at) - at));
}

static void Run(int argc, char** v) {
  Require(argc == 13 || argc == 14,
          "expected RS name seed layout D P stripe prefix block calls operation memory-bytes [EC-batch-bytes]");
  const std::string_view layout(v[4]), op(v[11]);
  const size_t stripe = Number(v[7]), prefix = Number(v[8]), block = Number(v[9]), calls = Number(v[10]);
  Require(block && calls && stripe, "empty workload");
  const bool reading = op == "pread" || op == "multi" || op == "decode" || op == "mixed-read" || op == "peer-read";
  const size_t end = reading ? prefix : prefix + block * calls;
  const std::string source = chaos::Payload(Number(v[3]), end);
  SdkOptions options{v[1]};
  if (argc == 14) {
    const auto bytes = Number(v[13]);
    Require(bytes <= UINT32_MAX, "EC batch limit exceeds the SDK option range");
    options.max_ec_append_batch_bytes = static_cast<uint32_t>(bytes);
  }
  if (const auto cap = Number(v[12])) options.max_memory_bytes = cap;
  Sdk sdk;
  Check(sdk.Initialize(options), "initialize");
  BlobId id{};
  if (op == "recover") return Recover(sdk, v[2], source, prefix, stripe);
  if (op == "lookup") {
    Check(sdk.LookupBlobId(v[2], id), "lookup");
    std::string text;
    Check(FormatBlobId(id, text), "format id");
    std::cout << text << std::endl;
    return;
  }
  auto type = layout == "r" ? ReplicaType::Replica : (layout == "aw" ? ReplicaType::EcAw : ReplicaType::EcUaw);
  EcLayout ec{};
  if (type != ReplicaType::Replica)
    ec = {static_cast<uint16_t>(Number(v[5])), static_cast<uint16_t>(Number(v[6])), static_cast<uint32_t>(stripe)};
  Check(sdk.CreateBlob({128U << 20, type, v[2], ec}, id), "create");
  BlobHandle writer, reader;
  Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer), "open writer");
  if (prefix) Append(writer, std::string_view(source).substr(0, prefix), 0);
  if (reading) {
    Check(writer.Close(), "publish read fixture");
    Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader), "open reader");
    if (op != "decode") chaos::ReadExactly(reader, 0, std::string_view(source).substr(0, 4096), false);
  }
  if (op == "peer-read" || op == "peer-write") {
    // Separate SDK runtimes own separate connection pools. Both callers still share the physical CS devices.
    Sdk peer;
    Check(peer.Initialize(options), "initialize background SDK");
    return Mixed(peer, reading ? reader : writer, v[2], source, prefix, calls, reading);
  }
  if (op == "mixed-read" || op == "mixed-write")
    return Mixed(sdk, reading ? reader : writer, v[2], source, prefix, calls, reading);
  std::vector<BlobHandle> pinned;
  if (const char* pressure = std::getenv("KYTE_PACK_TEST_REMAINING_BYTES")) {
    const size_t remaining = Number(pressure);
    // Open the writer normally, then retain genuine read handles to consume its shared runtime budget.
    // This distinguishes an in-flight write decision from admission of a fourteen-disk writer.
    while (options.max_memory_bytes - Metric(sdk, "kytestore_sdk_blob_memory_reserved_bytes") > remaining) {
      Require(pinned.size() < 30000, "reader handles did not consume budget");
      pinned.emplace_back();
      Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, pinned.back()), "reserve shared SDK memory with readers");
    }
  }
  const size_t reserved = Number(v[12]) ? Metric(sdk, "kytestore_sdk_blob_memory_reserved_bytes") : 0;
  Barrier();
  if (op == "fault" || op == "lost") {
    // Sync can rotate the active group on the next Append. Keep the seed on the same group as the fault.
    if (op == "lost") {
      Require(kyte_trial_discard_receipt && kyte_trial_discarded_bytes, "receipt shim missing");
      kyte_trial_discard_receipt((prefix + 4 * stripe) / ec.data_units);
    }
    BlobAppendResult result{};
    const auto actual = writer.Append(std::string_view(source).substr(prefix), result);
    Require(actual.code == KYTESTORE_OUTCOME_UNKNOWN && result.offset == UINT64_MAX && !result.length,
            "partial physical fanout did not yield an unknown outcome");
    const auto second = writer.Append(std::string_view(source).substr(prefix), result);
    uint64_t synced = 0;
    const auto sync = writer.Sync(synced);
    Require(second.code == actual.code && result.offset == UINT64_MAX && !result.length && sync.code == actual.code,
            "ambiguous writer accepted further progress");
    std::cout << "fault," << kytestore_status_label(actual.code) << ',' << kytestore_status_label(actual.cause_code)
              << ',' << result.offset << ',' << result.length;
    if (op == "lost") {
      const auto discarded = kyte_trial_discarded_bytes();
      Require(discarded > 0, "expected physical receipt was not suppressed");
      std::cout << ',' << discarded;
    }
    std::cout << std::endl;
    return;
  }
  std::vector<double> us;
  us.reserve(calls);
  const auto cpu_start = std::clock();
  for (size_t i = 0; i < calls;) {
    const auto start = Clock::now();
    const size_t n = op == "async" ? std::min<size_t>(8, calls - i) : 1;
    const size_t at = prefix + i * block;
    if (op == "async") {
      std::array<chaos::Completion, 8> done;
      std::array<BlobAppendResult, 8> results{};
      for (size_t j = 0; j < n; ++j)
        Check(writer.AppendAsync(std::string_view(source).substr(at + j * block, block), results[j], done[j]),
              "submit");
      for (size_t j = 0; j < n; ++j) {
        Check(done[j].Wait(), "callback");
        Require(results[j].offset == at + j * block && results[j].length == block, "wrong async receipt");
      }
    } else if (op == "multi") {
      Multi(reader, source, i);
    } else if (reading) {
      const size_t offset = op == "decode" ? 0 : (i * 75011) % (prefix - block + 1);
      chaos::ReadExactly(reader, offset, std::string_view(source).substr(offset, block), false);
    } else {
      Require(op == "append", "invalid test operation");
      Append(writer, std::string_view(source).substr(at, block), at);
    }
    us.push_back(std::chrono::duration<double, std::micro>(Clock::now() - start).count());
    i += n;
  }
  const double cpu_us = 1e6 * (std::clock() - cpu_start) / CLOCKS_PER_SEC;
  if (reserved)
    std::cout << "budget," << reserved << ',' << Metric(sdk, "kytestore_sdk_blob_memory_rejections_total") << '\n';
  pinned.clear();
  if (!reading) {
    uint64_t synced{};
    Check(writer.Sync(synced), "sync packed receipts");
    Require(synced == end, "wrong published watermark");
    Check(writer.Close(), "close writer");
    Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader), "reopen for verification");
    Verify(reader, source);
  }
  Check(reader.Close(), "close reader");
  for (const auto value : us) std::printf("latency,%.3f\n", value);
  std::printf("cpu,%.3f\n", cpu_us);
}
}  // namespace kytestore::experiments

int main(int argc, char** argv) {
  try {
    kytestore::experiments::Run(argc, argv);
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
