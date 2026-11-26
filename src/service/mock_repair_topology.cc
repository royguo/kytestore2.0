#include "mock_repair_topology.h"

#include <arpa/inet.h>

#include <filesystem>
#include <fstream>
#include <sstream>

#include "kyte/meta/blob_validation.h"
#include "kyte/protocol/chunk_format.h"
#include "kytestore/system_util.h"

namespace kyte::v2::local {
bool MockRepairTopologyClient::Add(const Row& f, Entries& entries) {
  auto number = kytestore::SystemUtil::ParseUnsigned;
  auto shard = [&](std::string_view text, uint16_t& index) {
    if (text == "-") {
      index = KYTESTORE_NO_EC_SHARD;
      return true;
    }
    uint64_t n = 0;
    if (!number(text, n) || n >= meta::ReadMapInfo::kMaxSlots) return false;
    index = uint16_t(n);
    return true;
  };
  uint64_t id = 0, port = 0;
  RepairTopology topo;
  ReplicaLocation peer;
  if (!number(f[0], id) || !number(f[1], topo.length) || !number(f[2], topo.options.capacity) ||
      !number(f[4], topo.seal_time) || !shard(f[6], topo.options.ec_shard_index) || !number(f[8], port) || !port ||
      port > 65535 || !number(f[9], peer.chunk_id) || !shard(f[10], peer.shard) ||
      !ChunkFormat::ValidExtent(topo.options.capacity, topo.length))
    return false;
  if (f[3] == "writable" && !topo.seal_time)
    topo.final_state = ChunkStatus::Writable;
  else if (f[3] == "sealed")
    topo.final_state = ChunkStatus::Sealed;
  else
    return false;
  if (f[5] == "replica")
    topo.options.replica_type = kytestore::ReplicaType::Replica;
  else if (std::string_view(f[5]).starts_with("ec_")) {
    auto geometry = std::string_view(f[5]).substr(3);
    const auto split = geometry.find('_');
    uint64_t d = 0, p = 0;
    if (split == geometry.npos || !number(geometry.substr(0, split), d) || !number(geometry.substr(split + 1), p) ||
        d > meta::ReadMapInfo::kMaxSlots || p > meta::ReadMapInfo::kMaxSlots)
      return false;
    topo.options.replica_type = kytestore::ReplicaType::EcAw;
    topo.ec = meta::BlobValidation::Layout(topo.options.replica_type, {uint16_t(d), uint16_t(p), 0});
    if (!d || !p || !meta::BlobValidation::ValidEc(topo.ec, topo.options.replica_type) ||
        topo.options.ec_shard_index >= d + p || peer.shard >= d + p)
      return false;
  } else
    return false;
  if (!number(f[11], topo.revision) || !topo.revision) return false;
  if (f[12] != "-") {
    std::string_view list = f[12];
    for (;;) {
      if (topo.discarded.size() == RepairTopology::kMaxDiscardRanges) return false;
      const auto comma = list.find(',');
      const auto range = list.substr(0, comma);
      const auto plus = range.find('+');
      DiscardedPages pages;
      if (plus == range.npos || !number(range.substr(0, plus), pages.first) ||
          !number(range.substr(plus + 1), pages.count))
        return false;
      topo.discarded.push_back(pages);
      if (comma == list.npos) break;
      list.remove_prefix(comma + 1);
    }
    if (!topo.ValidDiscardRanges()) return false;
  }
  in_addr ip{};
  if (::inet_pton(AF_INET, f[7].c_str(), &ip) != 1 || !topo.options.ValidProfile()) return false;
  const bool ec = topo.options.replica_type == kytestore::ReplicaType::EcAw;
  if (ec == (peer.shard == KYTESTORE_NO_EC_SHARD) || (!ec && id != peer.chunk_id)) return false;
  peer.target = {f[13], f[14]};
  if (!peer.target.Valid()) return false;
  peer.host = f[7];
  peer.port = uint16_t(port);
  auto [it, inserted] = entries.try_emplace(id, topo);
  auto& saved = it->second;
  if (!inserted && (!saved.SameTarget(topo))) return false;
  if (saved.sources.size() >= meta::ReadMapInfo::kMaxSlots) return false;
  saved.sources.emplace_back(std::move(peer));
  return true;
}
Result MockRepairTopologyClient::Load(const std::string& path) {
  std::error_code error;
  if (!std::filesystem::is_regular_file(path, error) || std::filesystem::file_size(path, error) > (4U << 20) || error)
    return {Code::kInvalidArgument, "mock-repair-topology requires a regular file up to 4 MiB"};
  std::ifstream file(path);
  if (!file) return {Code::kIoError, "open mock repair topology"};
  Entries next;
  std::string line;
  size_t lineno = 0;
  while (std::getline(file, line)) {
    ++lineno;
    if (auto comment = line.find('#'); comment != line.npos) line.resize(comment);
    std::istringstream row(line);
    Row fields;
    if (!(row >> fields.front())) continue;
    for (size_t i = 1; i < fields.size(); ++i) row >> fields[i];
    std::string extra;
    if (!row || (row >> extra) || !Add(fields, next))
      return {Code::kInvalidArgument, "invalid mock repair topology at line " + std::to_string(lineno)};
  }
  if (!file.eof()) return {Code::kIoError, "read mock repair topology"};
  entries_.swap(next);
  return {};
}
Result MockRepairTopologyClient::Resolve(uint64_t id, RepairTopology& out, IoDeadline deadline) {
  if (deadline.Expired()) return IoDeadline::Rejected();
  const auto it = entries_.find(id);
  if (it == entries_.end()) return {Code::kNotFound, "mock topology has no entry for this chunk"};
  out = it->second;
  return {};
}
}  // namespace kyte::v2::local
