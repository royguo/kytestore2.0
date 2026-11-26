#pragma once
#include <map>
#include <variant>
#include <vector>

#include "kyte/chunk_result.h"
#include "kyte/chunkserver_options.h"

namespace kytestore::tools {
using kyte::v2::local::Code;
using kyte::v2::local::Result;

enum class Command { Status, Info, Verify, Repair, MetaCheck, JournalInspect };

struct Options {
  Command command{};
  bool json = false;
  std::string host, data_dir, meta_dir;
  uint16_t port = 0;
  ChunkServerTarget expected;
  uint64_t chunk = 0, first_page = 0, page_count = 0;
  client::RepairKind kind = client::RepairKind::Pages;
  std::optional<uint64_t> from_sn, offset, length;
  uint64_t trace_id = 0;
  uint64_t limit = 32, metadata_memory_mib = kyte::v2::local::MetadataOptions{}.max_bytes >> 20;
};

using Value = std::variant<uint64_t, double, std::string, std::nullptr_t>;
using Row = std::vector<std::pair<std::string, Value>>;
struct Report {
  Row fields;
  std::map<std::string, std::vector<Row>> tables;
  int Print(const Result&, bool json) const;
};

class ChunkTools {
 public:
  static Result Parse(int argc, char** argv, Options&);
  static Result Online(const Options&, Report&);
  static Result Offline(const Options&, Report&);
  static Result Status(const Options&, Report&);
};
}  // namespace kytestore::tools
