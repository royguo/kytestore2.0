#include "metastore/fdb/group_parts.h"

#include "metaserver/record_format.h"
#include "metaserver/row_codec.h"

namespace kyte::metastore::fdb {
using namespace kyte::meta;
static constexpr uint8_t kEvidenceVersion = 1;
GroupParts GroupParts::Encode(uint64_t cluster_id, std::string_view key, GroupRecord g) {
  if (!g.ValidDecisionRevisions()) RecordFormat::Invalid();
  RowWriter evidence;
  evidence(kEvidenceVersion, g.last_decision_revision, g.source_revision, g.durable);
  evidence(RecordFormat::Checksum(cluster_id, key, evidence.data));
  // The head must be independently decodable. Keep the minimum valid high-water mark for its
  // own revision fields; the exact shared counter accompanies the donor mask in the other key.
  g.source_revision = 0;
  g.last_decision_revision = std::max({g.chunk.seal_revision, g.chunk.trim.revision, g.freeze_operation_id});
  for (auto revision : g.repair_revisions) g.last_decision_revision = std::max(g.last_decision_revision, revision);
  for (auto revision : g.delete_revisions) g.last_decision_revision = std::max(g.last_decision_revision, revision);
  std::fill(g.durable.begin(), g.durable.end(), false);
  return {RowCodec::Encode(cluster_id, key, std::move(g)), std::move(evidence.data)};
}

StoreRow GroupParts::Decode(uint64_t cluster_id, std::string_view key) const {
  auto row = RowCodec::Decode(cluster_id, key, body);
  auto& g = std::get<GroupRecord>(row);
  if (evidence.size() < 5) RecordFormat::Invalid();
  const std::string_view bytes = evidence;
  const auto payload = bytes.substr(0, bytes.size() - 4);
  RowReader checksum(bytes.substr(payload.size()));
  uint32_t crc;
  checksum(crc);
  if (crc != RecordFormat::Checksum(cluster_id, key, payload)) RecordFormat::Invalid();
  RowReader reader(payload);
  uint8_t version;
  const size_t slots = g.durable.size();
  g.durable.clear();
  reader(version, g.last_decision_revision, g.source_revision, g.durable);
  if (version != kEvidenceVersion || !reader.bytes.empty() || g.durable.size() != slots || !g.ValidDecisionRevisions())
    RecordFormat::Invalid();
  return row;
}
}  // namespace kyte::metastore::fdb
