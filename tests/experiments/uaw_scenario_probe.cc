#include <charconv>
#include <chrono>
#include <cstddef>
#include <iostream>
#include <string>
#include <string_view>
#include <vector>

#include "../chaos/blob_chaos.h"
#include "kyte/protocol/chunk_format.h"

namespace kytestore::experiments {
using chaos::Check;
using chaos::Require;

static unsigned Number(std::string_view text) {
  unsigned value = 0;
  auto [last, error] = std::from_chars(text.data(), text.data() + text.size(), value);
  Require(error == std::errc{} && last == text.data() + text.size(), "invalid unsigned argument");
  return value;
}

static void Barrier() {
  std::cout << "READY" << std::endl;
  std::string command;
  Require(std::getline(std::cin, command) && command == "continue", "controller lost");
}

static void Write(Sdk& sdk, const char* name, unsigned seed, char** args, bool extend) {
  const EcLayout ec{static_cast<uint16_t>(Number(args[0])), static_cast<uint16_t>(Number(args[1])), Number(args[2])};
  const auto start = Number(args[3]), end = Number(args[4]);
  const auto source = chaos::Payload(seed, end);
  std::vector<unsigned> sizes;
  std::string_view pattern(args[5]);
  while (!pattern.empty()) {
    const auto pos = pattern.find(',');
    sizes.push_back(Number(pattern.substr(0, pos)));
    Require(sizes.back() > 0, "empty Append");
    if (pos == pattern.npos) break;
    pattern.remove_prefix(pos + 1);
  }
  Require(!sizes.empty() && start < end, "empty workload");
  BlobId id{};
  if (extend)
    Check(sdk.LookupBlobId(name, id), "lookup writer");
  else
    Check(sdk.CreateBlob({16U << 20, ReplicaType::EcUaw, name, ec}, id), "create");
  BlobHandle writer;
  Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer), "open writer");
  Barrier();
  // Start counters before admission and check the assigned logical range on every public receipt.
  size_t at = start, calls = 0;
  while (at < end) {
    const auto part = std::string_view(source).substr(at, sizes[calls % sizes.size()]);
    BlobAppendResult result{};
    Check(writer.Append(part, result), "append");
    Require(result.offset == at && result.length == part.size(), "incorrect receipt");
    at += part.size();
    ++calls;
  }
  Check(writer.Close(), "publish EOF");
  BlobHandle reader;
  Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader), "reopen");
  chaos::ReadExactly(reader, 0, source, false);
  Check(reader.Close(), "close reader");
  std::string formatted;
  Check(FormatBlobId(id, formatted), "format ID");
  std::cout << formatted << ',' << calls << ',' << end - start << '\n';
}

static void Read(Sdk& sdk, const char* name, unsigned seed, char** args, bool rejoin) {
  const auto offset = Number(args[0]), length = Number(args[1]), count = Number(args[2]);
  const auto expected = chaos::Payload(seed, offset + length);
  BlobId id{};
  Check(sdk.LookupBlobId(name, id), "lookup reader");
  BlobHandle handle;
  Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, handle), "open reader");
  // Pin the pre-fault view. The controller changes only private test disks after this read.
  chaos::ReadExactly(handle, 0, std::string_view(expected).substr(0, 1), false);
  Barrier();
  std::string out(length, 0);
  for (unsigned i = 0; i < count + (rejoin ? count : 0); ++i) {
    if (rejoin && i == count) Barrier();
    size_t got = 0;
    const auto start = std::chrono::steady_clock::now();
    const auto s = handle.PRead(offset, out.data(), out.size(), got);
    const auto us = std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - start).count();
    if (s.ok())
      Require(got == length && std::string_view(out) == std::string_view(expected).substr(offset), "wrong read bytes");
    else
      Require(got == 0, "failed PRead published a partial length");
    std::cout << i << ',' << kytestore_status_label(s.code) << ',' << kytestore_status_label(s.cause_code) << ',' << got
              << ',' << us << '\n';
  }
  std::string metrics;
  Check(sdk.GetMetricsText(metrics), "SDK metrics");
  const auto counter = [&](std::string_view name) {
    const auto at = metrics.find("\n" + std::string(name) + " ");
    Require(at != metrics.npos, "missing SDK counter");
    return std::stoull(metrics.substr(at + name.size() + 2));
  };
  std::cout << "sdk," << counter("kytestore_sdk_blob_uaw_digest_mismatches_total") << '\n';
  Check(handle.Close(), "close reader");
}

static void DamagePage(bool valid_crc, char** args) {
  using namespace kyte::v2::local;
  const auto id = std::stoull(args[0]), uid = std::stoull(args[1]);
  const auto byte = Number(args[2]);
  Page page;
  Require(byte >= kHeaderBytes && byte < page.size() &&
              std::cin.read(reinterpret_cast<char*>(page.data()), page.size()).good(),
          "invalid fixture page");
  Require(ChunkFormat::StoredCrc(page) == ChunkFormat::PageCrc(page, id, uid, 0), "wrong unit or page index");
  page[byte] ^= std::byte{1};
  if (valid_crc) MetadataEncoding::Put(reinterpret_cast<char*>(page.data()), ChunkFormat::PageCrc(page, id, uid, 0), 4);
  std::cout.write(reinterpret_cast<const char*>(page.data()), page.size());
}
}  // namespace kytestore::experiments

int main(int argc, char** argv) {
  using namespace kytestore;
  using namespace kytestore::experiments;
  try {
    if (argc < 5) return 2;
    const std::string_view mode(argv[1]);
    if ((mode == "crc-page" || mode == "stale-page") && argc == 5) {
      DamagePage(mode == "stale-page", argv + 2);
      return 0;
    }
    const unsigned seed = Number(argv[4]);
    if (mode == "marker" && argc == 6) {
      constexpr size_t size = 32;
      const auto offset = Number(argv[5]);
      const auto bytes = chaos::Payload(seed, offset + size);
      std::cout.write(bytes.data() + offset, size);
      return 0;
    }
    SdkOptions options{argv[2]};
    options.write_timeout_ms = 3000;
    if (mode == "write" || mode == "extend") options.read_timeout_ms = 3000;
    Sdk sdk;
    Check(sdk.Initialize(options), "initialize");
    if ((mode == "write" || mode == "extend") && argc == 11)
      Write(sdk, argv[3], seed, argv + 5, mode == "extend");
    else if ((mode == "read" || mode == "rejoin") && argc == 8)
      Read(sdk, argv[3], seed, argv + 5, mode == "rejoin");
    else
      return 2;
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
