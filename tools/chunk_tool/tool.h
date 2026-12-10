#pragma once
#include <map>
#include <variant>
#include <vector>

#include "chunkserver/chunk_result.h"
#include "protocol/chunk_inventory.h"
#include "service/chunkserver_options.h"

namespace kytestore::tools {
using kyte::v2::local::Code;
using kyte::v2::local::Result;

enum class Command { Status, Inventory, Info, Verify, Repair, MetaCheck, JournalInspect };

struct Options {
  Command command{};                                    // Requested operator subcommand.
  bool json = false;                                    // Render machine-readable JSON.
  std::string host;                                     // Remote service address.
  std::string data_dir;                                 // Local directory containing the backing image.
  std::string meta_dir;                                 // Local per-disk metadata directory.
  uint16_t port = 0;                                    // Remote service port.
  uint16_t rdma_port = 0;                               // Optional native RDMA port on the same CS host.
  ChunkServerTarget expected;                           // Stable node and disk binding to verify.
  uint64_t chunk = 0;                                   // Logical Chunk ID for inspection or repair.
  uint64_t first_page = 0;                              // First zero-based data-page index.
  uint64_t page_count = 0;                              // Size of the page range.
  client::RepairKind kind = client::RepairKind::Pages;  // Requested repair action.
  std::optional<uint64_t> from_sn;                      // Optional starting journal sequence.
  std::optional<uint64_t> offset;                       // Optional logical byte offset.
  std::optional<uint64_t> length;                       // Optional byte length.
  uint64_t trace_id = 0;                                // Optional request correlation ID.
  protocol::InventoryCursor cursor;  // Directory incarnation and range returned by the previous inventory page.
  uint64_t limit = 32;               // Maximum records to display.
  uint64_t metadata_memory_mib =
      kyte::v2::local::MetadataOptions{}.max_bytes >> 20;  // Budget in MiB for local metadata inspection.
};

using Value = std::variant<uint64_t, double, std::string, std::nullptr_t>;
using Row = std::vector<std::pair<std::string, Value>>;
struct Report {
  Row fields;                                      // Scalar output fields.
  std::map<std::string, std::vector<Row>> tables;  // Named result tables with ordered rows.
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
