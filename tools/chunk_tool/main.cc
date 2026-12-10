#include <arpa/inet.h>

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <set>

#include "../version.h"
#include "common/system_util.h"
#include "spdk/json.h"
#include "tool.h"

namespace kytestore::tools {
static constexpr std::string_view usage = R"(Usage: chunk_tools COMMAND [options] [--json]
  status          --admin HOST:PORT
  disk inventory  --rpc IPV4:PORT [--rdma-port RDMA_PORT] --node-id NODE --disk-id DISK [--limit 1..128]
                  [--incarnation N --position N --ceiling N]
  chunk info      --rpc IPV4:PORT [--rdma-port RDMA_PORT] --chunk ID [--node-id NODE --disk-id DISK]
  chunk verify    --rpc IPV4:PORT --chunk ID [--offset BYTES] [--length BYTES]
  chunk repair    --rpc IPV4:PORT --chunk ID --node-id NODE --disk-id DISK
                  --kind pages|missing-tail|whole|install [--first-page N --page-count N]
  meta check      --disk-data-dir DIR --disk-meta-dir DIR [--metadata-memory-mib N]
  journal inspect --disk-data-dir DIR --disk-meta-dir DIR [--from-sn N] [--limit N]
Chunk commands accept --trace-id ID for RPC correlation.
Offline inspection requires a stopped SPDK AIO disk. Journal SNs are inclusive, starting at 1.
Exit status: 0 success, 1 operation failed, 2 usage, 3 damage, 4 unavailable or inconclusive.
)";

Result ChunkTools::Parse(int argc, char** argv, Options& o) {
  if (argc < 2) return {Code::kInvalidArgument, "missing command"};
  std::string name = argv[1];
  int i = 2;
  if (name != "status" && i < argc) {
    name += ' ';
    name += argv[i++];
  }
  std::set<std::string_view> allowed;
  if (name == "status") {
    o.command = Command::Status;
    allowed = {"--admin"};
  } else if (name == "disk inventory") {
    o.command = Command::Inventory;
    allowed = {"--rpc", "--node-id", "--disk-id", "--limit", "--incarnation", "--position", "--ceiling"};
  } else if (name == "chunk info" || name == "chunk verify" || name == "chunk repair") {
    o.command = name == "chunk info" ? Command::Info : name == "chunk verify" ? Command::Verify : Command::Repair;
    allowed = {"--rpc", "--chunk", "--node-id", "--disk-id", "--trace-id"};
    if (o.command == Command::Verify) allowed.insert({"--offset", "--length"});
    if (o.command == Command::Repair) allowed.insert({"--kind", "--first-page", "--page-count"});
  } else if (name == "meta check" || name == "journal inspect") {
    o.command = name == "meta check" ? Command::MetaCheck : Command::JournalInspect;
    allowed = {"--disk-data-dir", "--disk-meta-dir"};
    if (o.command == Command::JournalInspect)
      allowed.insert({"--from-sn", "--limit"});
    else
      allowed.insert("--metadata-memory-mib");
  } else
    return {Code::kInvalidArgument, "unknown command: " + name};
  if (allowed.contains("--rpc")) allowed.insert("--rdma-port");
  std::map<std::string_view, std::string_view> values;
  for (; i < argc; ++i) {
    std::string_view key = argv[i];
    if (key == "--json" && !o.json) {
      o.json = true;
      continue;
    }
    auto equals = key.find('=');
    auto value = equals == key.npos ? std::string_view{} : key.substr(equals + 1);
    key = key.substr(0, equals);
    if (!allowed.contains(key) || values.contains(key))
      return {Code::kInvalidArgument, "unknown or repeated option: " + std::string(key)};
    if (equals == key.npos && i + 1 < argc) value = argv[++i];
    if (value.empty() || value.starts_with("--"))
      return {Code::kInvalidArgument, "missing value for " + std::string(key)};
    values.emplace(key, value);
  }
  if (o.command == Command::MetaCheck || o.command == Command::JournalInspect) {
    o.data_dir = values["--disk-data-dir"];
    o.meta_dir = values["--disk-meta-dir"];
    if (o.data_dir.empty() || o.meta_dir.empty()) return {Code::kInvalidArgument, "both disk directories are required"};
    if (values.contains("--from-sn")) {
      uint64_t sn;
      if (!SystemUtil::ParseUnsigned(values["--from-sn"], sn) || !sn)
        return {Code::kInvalidArgument, "--from-sn must be positive"};
      o.from_sn = sn;
    }
    if (values.contains("--limit") &&
        (!SystemUtil::ParseUnsigned(values["--limit"], o.limit) || !o.limit || o.limit > 1024))
      return {Code::kInvalidArgument, "--limit must be 1..1024"};
    if (values.contains("--metadata-memory-mib") &&
        (!SystemUtil::ParseUnsigned(values["--metadata-memory-mib"], o.metadata_memory_mib) || !o.metadata_memory_mib ||
         o.metadata_memory_mib > SIZE_MAX / (1ULL << 20)))
      return {Code::kInvalidArgument, "invalid metadata memory budget"};
    return {};
  }
  const auto endpoint = values[o.command == Command::Status ? "--admin" : "--rpc"];
  const auto colon = endpoint.rfind(':');
  uint64_t rdma = 0;
  if (values.contains("--rdma-port") &&
      (!SystemUtil::ParseUnsigned(values["--rdma-port"], rdma) || !rdma || rdma > UINT16_MAX))
    return {Code::kInvalidArgument, "rdma-port must be between 1 and 65535"};
  o.rdma_port = static_cast<uint16_t>(rdma);
  uint64_t port = 0;
  if (!colon || colon == endpoint.npos || endpoint.find_first_of("/@?#\\ \t\r\n") != endpoint.npos ||
      !SystemUtil::ParseUnsigned(endpoint.substr(colon + 1), port) || (!port && !rdma) || port > 65535)
    return {Code::kInvalidArgument, "endpoint must be HOST:PORT"};
  o.host = endpoint.substr(0, colon);
  o.port = static_cast<uint16_t>(port);
  if (o.command == Command::Status) return {};
  in_addr address{};
  if (inet_pton(AF_INET, o.host.c_str(), &address) != 1)
    return {Code::kInvalidArgument, "RPC host must be an IPv4 address"};
  o.expected = {std::string(values["--node-id"]), std::string(values["--disk-id"])};
  if ((o.command == Command::Repair || o.command == Command::Inventory || !o.expected.Empty()) && !o.expected.Valid())
    return {Code::kInvalidArgument, "supply both --node-id and --disk-id"};
  if (o.command == Command::Inventory) {
    if (values.contains("--limit") && (!SystemUtil::ParseUnsigned(values["--limit"], o.limit) || !o.limit ||
                                       o.limit > protocol::ChunkInventoryPage::kMaxSlots))
      return {Code::kInvalidArgument, "inventory limit must be 1..128 slots"};
    if (values.contains("--incarnation") || values.contains("--position") || values.contains("--ceiling")) {
      if (!SystemUtil::ParseUnsigned(values["--incarnation"], o.cursor.incarnation) || !o.cursor.incarnation ||
          !SystemUtil::ParseUnsigned(values["--position"], o.cursor.position) ||
          !SystemUtil::ParseUnsigned(values["--ceiling"], o.cursor.ceiling) || !o.cursor.Valid())
        return {Code::kInvalidArgument, "pass all three words of the returned inventory cursor"};
    }
    return {};
  }
  if (!SystemUtil::ParseUnsigned(values["--chunk"], o.chunk))
    return {Code::kInvalidArgument, "a numeric --chunk is required"};
  if (values.contains("--trace-id") && (!SystemUtil::ParseUnsigned(values["--trace-id"], o.trace_id) || !o.trace_id))
    return {Code::kInvalidArgument, "--trace-id must be positive"};
  for (auto [key, field] : {std::pair{"--offset", &o.offset}, std::pair{"--length", &o.length}}) {
    if (!values.contains(key)) continue;
    uint64_t n;
    if (!SystemUtil::ParseUnsigned(values[key], n)) return {Code::kInvalidArgument, "invalid logical byte range"};
    *field = n;
  }
  if (o.command != Command::Repair) return {};
  const auto kind = values["--kind"];
  if (kind == "pages") {
    if (!SystemUtil::ParseUnsigned(values["--first-page"], o.first_page) ||
        !SystemUtil::ParseUnsigned(values["--page-count"], o.page_count) || !o.page_count ||
        o.page_count > UINT64_MAX - o.first_page)
      return {Code::kInvalidArgument, "invalid repair page range"};
  } else {
    if (values.contains("--first-page") || values.contains("--page-count"))
      return {Code::kInvalidArgument, "only pages repair takes a range"};
    if (kind == "missing-tail")
      o.kind = client::RepairKind::MissingTail;
    else if (kind == "whole")
      o.kind = client::RepairKind::WholeChunk;
    else if (kind == "install")
      o.kind = client::RepairKind::InstallReplica;
    else
      return {Code::kInvalidArgument, "unknown repair kind"};
  }
  return {};
}

static int Output(void*, const void* data, size_t bytes) {
  return std::fwrite(data, 1, bytes, stdout) == bytes ? 0 : -1;
}
static void PrintRow(const Row& row, spdk_json_write_ctx* json) {
  for (const auto& [key, value] : row) {
    if (json)
      spdk_json_write_name(json, key.c_str());
    else
      std::cout << key << '=';
    if (const auto* n = std::get_if<uint64_t>(&value)) {
      if (json)
        spdk_json_write_uint64(json, *n);
      else
        std::cout << *n;
    } else if (const auto* d = std::get_if<double>(&value)) {
      if (json)
        spdk_json_write_double(json, *d);
      else
        std::cout << *d;
    } else if (const auto* s = std::get_if<std::string>(&value)) {
      if (json)
        spdk_json_write_string_raw(json, s->data(), s->size());
      else
        std::cout << *s;
    } else {
      if (json)
        spdk_json_write_null(json);
      else
        std::cout << "unknown";
    }
    if (!json) std::cout << ' ';
  }
  if (!json) std::cout << '\n';
}

int Report::Print(const Result& result, bool json) const {
  auto* writer = json ? spdk_json_write_begin(Output, nullptr, 0) : nullptr;
  if (json && !writer) return 1;
  if (writer) spdk_json_write_object_begin(writer);
  Row status{{"code", client::CodeName(result.code)}};
  if (!result.message.empty()) status.emplace_back("message", result.message);
  if (result.cause != Code::kOk) status.emplace_back("cause", client::CodeName(result.cause));
  PrintRow(status, writer);
  PrintRow(fields, writer);
  for (const auto& [key, rows] : tables) {
    if (writer) spdk_json_write_named_array_begin(writer, key.c_str());
    for (const auto& row : rows) {
      if (writer)
        spdk_json_write_object_begin(writer);
      else
        std::cout << key << ' ';
      PrintRow(row, writer);
      if (writer) spdk_json_write_object_end(writer);
    }
    if (writer) spdk_json_write_array_end(writer);
  }
  if (writer) {
    spdk_json_write_object_end(writer);
    if (spdk_json_write_end(writer) || std::putchar('\n') == EOF || std::fflush(stdout)) return 1;
  }
  switch (result.code) {
    case Code::kOk:
      return 0;
    case Code::kCorruption:
    case Code::kInvalidPage:
    case Code::kCrcFailed:
    case Code::kChunkBroken:
      return 3;
    case Code::kBusy:
    case Code::kUnavailable:
    case Code::kUnsupported:
    case Code::kConflict:
    case Code::kMetadataLimitExceeded:
    case Code::kOutcomeUnknown:
      return 4;
    default:
      return 1;
  }
}
}  // namespace kytestore::tools

int main(int argc, char** argv) try {
  using namespace kytestore::tools;
  if (PrintVersion(argc, argv, "chunk_tools")) return 0;
  if (argc == 2 && std::string_view(argv[1]) == "--help") {
    std::cout << usage;
    return 0;
  }
  Options options;
  auto result = ChunkTools::Parse(argc, argv, options);
  Report report;
  if (!result.ok()) {
    const bool json = std::find_if(argv + 1, argv + argc,
                                   [](const char* a) { return std::string_view(a) == "--json"; }) != argv + argc;
    report.Print(result, json);
    if (!json) std::cerr << usage;
    return 2;
  }
  if (options.command == Command::Status)
    result = ChunkTools::Status(options, report);
  else if (options.command == Command::MetaCheck || options.command == Command::JournalInspect)
    result = ChunkTools::Offline(options, report);
  else
    result = ChunkTools::Online(options, report);
  return report.Print(result, options.json);
} catch (const std::exception& error) {
  std::cerr << "chunk_tools: " << error.what() << '\n';
  return 1;
}
