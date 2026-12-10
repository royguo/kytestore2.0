#include <photon/photon.h>

#include "chunkserver/chunk_types.h"
#include "client/internal_chunk_client.h"
#include "common/log.h"
#include "common/photon_log.h"
#include "common/request_context.h"
#include "tool.h"

namespace kytestore::tools {
using namespace kyte::v2::local;

class LiveChunk {
 public:
  static void Describe(const ChunkInfo& info, Report& out) {
    static constexpr const char* phases[] = {"unsealed", "sealed", "logical_deleted", "frozen"};
    out.fields.insert(
        out.fields.end(),
        {{"unique_id", info.unique_id},
         {"state", kChunkStatusNames[info.Status()]},
         {"phase", phases[static_cast<size_t>(info.disposition.phase)]},
         {"health", info.disposition.health == ReplicaHealth::Healthy ? "healthy" : kChunkStatusNames[info.Status()]},
         {"observed_eof", info.length},
         {"readable_eof", info.readable_end},
         {"capacity", info.capacity},
         {"chunk_journal_sn", info.chunk_journal_sn},
         {"writer_epoch", info.freeze.writer_epoch},
         {"freeze_operation_id", info.freeze.freeze_operation_id},
         {"seal_revision", info.seal_revision},
         {"seal_time", info.seal_time},
         {"decided_seal_size", info.seal_revision ? Value(info.final_size) : Value(nullptr)},
         {"preallocated", uint64_t(info.preallocate)},
         {"recovery_flags", uint64_t(info.recovery_flags)},
         {"damage_reasons", uint64_t(info.damage_reasons)}});
    auto& ranges = out.tables["damaged_pages"];
    for (size_t i = 0; i < info.damage_range_count; ++i)
      ranges.push_back({{"first_page", info.damaged_pages[i].first}, {"page_count", info.damaged_pages[i].count}});
    auto& reasons = out.tables["damage"];
    for (auto [bit, name] : {std::pair{PageChecksum, "page_crc"}, std::pair{SequenceRegression, "sequence_regression"},
                             std::pair{InvalidFooter, "invalid_footer"}, std::pair{MissingSuffix, "missing_suffix"},
                             std::pair{StorageFailure, "storage_failure"},
                             std::pair{ReplicaExcluded, "replica_excluded"}, std::pair{UnknownRange, "unknown_range"}})
      if (info.damage_reasons & bit) reasons.push_back({{"reason", name}});
  }
  static Result Verify(InternalChunkClient& rpc, const Options& o, const ChunkInfo& info, Report& out) {
    const bool pinned = info.disposition == ChunkStatus::Sealed;
    if (pinned) {
      client::ReplicaDescriptor view;
      auto result = rpc.OpenReplica(o.chunk, view);
      if (!result.ok()) return result;
      if (view.unique_id != info.unique_id || view.seal_revision != info.seal_revision || view.length != info.length)
        return {Code::kConflict, "replica changed while opening the sealed view"};
    }
    out.fields.emplace_back("view", pinned ? "pinned_sealed" : "point_in_time");
    if (info.disposition == ChunkStatus::BrokenNotAvailable)
      return {Code::kChunkBroken, "local replica is unavailable"};
    if (info.disposition == ChunkStatus::LogicalDeleted) return {Code::kChunkDeleted, "replica is logically deleted"};
    const auto begin = o.offset.value_or(0);
    if (begin > info.readable_end) return {Code::kOutOfRange, "offset exceeds readable EOF"};
    const auto length = o.length.value_or(info.readable_end - begin);
    if (length > info.readable_end - begin) return {Code::kReadPastEnd, "range exceeds readable EOF"};
    constexpr size_t batch = ChunkStoreOptions::kMaxIoBatchPages * kPayloadBytes;
    std::vector<char> buffer(std::min<uint64_t>(batch, length));
    uint64_t verified = 0;
    Result result;
    while (verified < length) {
      const auto count = std::min<uint64_t>(batch, length - verified);
      iovec part{buffer.data(), size_t(count)};
      result = rpc.ReadIntoV(o.chunk, begin + verified, {&part, 1});
      if (!result.ok()) {
        out.fields.emplace_back("failed_range_offset", begin + verified);
        out.fields.emplace_back("failed_range_bytes", count);
        break;
      }
      verified += count;
    }
    out.fields.emplace_back("verified_offset", begin);
    out.fields.emplace_back("verified_bytes", verified);
    if (!result.ok()) return result;
    if (!pinned) {
      ChunkInfo current;
      result = rpc.GetInfo(o.chunk, current);
      if (!result.ok()) return result;
      if (current.unique_id != info.unique_id || current.readable_end < begin + length)
        return {Code::kConflict, "replica changed during verification"};
    }
    if (!o.offset && !o.length && info.disposition == ChunkStatus::BrokenReadOnly)
      return {Code::kChunkBroken, "readable bytes verified; local metadata still records replica damage"};
    return {};
  }
};

Result ChunkTools::Online(const Options& o, Report& out) {
  logging::SetLevel(logging::Level::WARNING);
  logging::PhotonLog::Install();
  if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) < 0) return {Code::kIoError, "initialize Photon"};
  struct Runtime {
    ~Runtime() { photon::fini(); }
  } runtime;
  tracing::Context::ExchangeCallerTrace({o.trace_id, 0, 0});
  if (o.trace_id) out.fields.emplace_back("trace_id", o.trace_id);
  InternalChunkClient rpc;
  ChunkServerTarget actual;
  if (o.command != Command::Inventory) out.fields.emplace_back("chunk_id", o.chunk);
  auto result = rpc.Connect({o.host, o.port, o.rdma_port}, kytestore::TransportProtocol::kTCP,
                            client::ClientOptions::kDefaultTimeoutUs, o.expected, &actual);
  if (!actual.Empty()) {
    out.fields.emplace_back("node_id", actual.node_id);
    out.fields.emplace_back("disk_id", actual.disk_id);
  }
  if (!result.ok()) return result;
  if (o.command == Command::Inventory) {
    protocol::ChunkInventoryPage page;
    result = rpc.Inventory(o.cursor, static_cast<uint32_t>(o.limit), page);
    if (!result.ok()) return result;
    out.fields.insert(out.fields.end(), {{"incarnation", page.cursor.incarnation},
                                         {"position", page.cursor.position},
                                         {"ceiling", page.cursor.ceiling},
                                         {"done", uint64_t(page.Done())}});
    auto& units = out.tables["units"];
    for (const auto& unit : page.units)
      units.push_back({{"chunk_id", unit.id}, {"unique_id", unit.uid}, {"profile", uint64_t(unit.profile)}});
    return {};
  }
  if (o.command == Command::Repair) {
    client::ChunkRepairResult receipt;
    result = rpc.Repair({o.chunk, o.kind, o.first_page, o.page_count}, receipt);
    if (result.ok())
      out.fields.insert(out.fields.end(), {{"unique_id", receipt.unique_id},
                                           {"verified_bytes", receipt.verified_bytes},
                                           {"published", uint64_t(receipt.published)}});
    return result;
  }
  ChunkInfo info;
  result = rpc.GetInfo(o.chunk, info);
  if (!result.ok()) return result;
  LiveChunk::Describe(info, out);
  return o.command == Command::Verify ? LiveChunk::Verify(rpc, o, info, out) : Result{};
}
}  // namespace kytestore::tools
