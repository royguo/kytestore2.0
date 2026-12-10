#include "client/repair_sources.h"

#include <cstring>

#include "common/request_context.h"
#include "protocol/read_sources.h"
#include "protocol/uaw_tail.h"

namespace kyte::v2::local {
bool RepairSources::SelectAlternates(RepairTopology& fresh, bool opened, std::vector<ReplicaLocation>& failed_donors,
                                     std::vector<ReplicaLocation>& rotated_members) const {
  // Read errors identify a donor. A local transfer or readback error only
  // identifies a set. Rotate one member and keep its healthy EC partners eligible.
  const ReplicaLocation* alternate = nullptr;
  if (failed_source_) {
    // An open can fail against an obsolete address hint. A newly resolved
    // endpoint for that same disk can establish a fresh, identity-checked view.
    const bool changed_endpoint =
        !opened && std::any_of(fresh.sources.begin(), fresh.sources.end(), [&](const auto& location) {
          return location.SameReplica(*failed_source_) &&
                 (location.host != failed_source_->host || location.port != failed_source_->port ||
                  location.rdma_port != failed_source_->rdma_port);
        });
    if (!changed_endpoint) failed_donors.push_back(*failed_source_);
  } else if (opened) {
    alternate = NextMember(rotated_members);
    if (!alternate) return false;
    rotated_members.push_back(*alternate);
    if (count_ == 1) failed_donors.push_back(*alternate);
  }
  std::erase_if(fresh.sources, [&](const auto& location) {
    return Contains(failed_donors, location) || (alternate && location.SameReplica(*alternate));
  });
  return CanSupply(fresh);
}
Result RepairSources::Open(ReplicaClient& client, const RepairTopology& topology, uint64_t logical_id,
                           IoDeadline deadline) {
  kytestore::tracing::StageTimer source(kytestore::tracing::Stage::RepairSource);
  const bool ec = meta::BlobValidation::IsEc(topology.options.replica_type);
  const size_t data = ec ? topology.ec.data_units : 1;
  const size_t formal = data + topology.ec.parity_units;
  if (ec &&
      (!meta::BlobValidation::ValidEc(topology.ec, topology.options.replica_type) ||
       topology.options.ec_shard_index >= meta::BlobValidation::Slots(topology.options.replica_type, topology.ec, 0)))
    return {Code::kConflict, "invalid MS repair geometry"};
  if (ec && !topology.length) return {};
  readers_.resize(data);
  locations_.resize(data);
  std::vector<uint16_t> shards;
  uint64_t used = 0;
  Result failure{Code::kUnavailable, "insufficient matching repair sources"};
  // A mirror of the required shard needs one transport stream. Try it before
  // opening the independent views needed for matrix reconstruction.
  if (ec) {
    for (const auto& location : topology.sources) {
      if (location.shard != topology.options.ec_shard_index) continue;
      auto result = OpenOne(client, topology, location, 0, deadline);
      if (result.ok()) {
        count_ = 1;
        failed_source_ = nullptr;
        return {};
      }
      failure = std::move(result);
    }
  }
  if (ec && topology.options.ec_shard_index >= formal)
    return {Code::kUnavailable, "historical redo requires a verified copy of the same unit"};
  if (ec && topology.length > topology.formal_prefix) {
    auto s = OpenTail(client, topology, deadline);
    if (!s.ok() || !topology.formal_prefix) return s;
  }
  for (const auto& location : topology.sources) {
    // Relocation can give a mirror a fresh physical unit ID. MS binds each donor to its disk and UID.
    const bool named_mirror = topology.group_id && location.chunk_id && location.unique_id && location.target.Valid();
    if (!ec && ((location.chunk_id != logical_id && !named_mirror) || location.shard != KYTESTORE_NO_EC_SHARD))
      return {Code::kInvalidArgument, "invalid mirror source identity or shard"};
    if (ec && !protocol::ReadSources::Formal(location.shard, topology.options.ec_shard_index, formal, used)) continue;
    auto result = OpenOne(client, topology, location, count_, deadline);
    if (!result.ok()) {
      failure = std::move(result);
      continue;
    }
    if (!ec) {
      count_ = 1;
      failed_source_ = nullptr;
      return {};
    }
    used |= protocol::ReadSources::Bit(location.shard);
    shards.push_back(location.shard);
    ++count_;
    if (count_ == data) {
      if (!codec_.Prepare(data, topology.ec.parity_units, shards, topology.options.ec_shard_index))
        return {Code::kInvalidArgument, "singular EC repair matrix"};
      failed_source_ = nullptr;
      return {};
    }
  }
  return failure;
}
void RepairSources::Close() noexcept {
  for (auto& reader : readers_) reader.reset();
}
Result RepairSources::Read(uint64_t offset, ChunkBuffer& buffer, void (*yield)(), IoDeadline deadline) {
  kytestore::tracing::StageTimer source(kytestore::tracing::Stage::RepairSource);
  constexpr size_t pages_per_rpc = RepairBandwidth::kQuantum / kPageBytes;
  for (size_t first = 0; first < buffer.page_count; first += pages_per_rpc) {
    const auto pages = std::min(pages_per_rpc, buffer.page_count - first);
    size_t bytes = 0;
    for (size_t i = 0; i < pages; ++i) {
      const auto payload = buffer.Payload(first + i);
      iov_[i] = {const_cast<char*>(payload.data()), payload.size()};
      bytes += payload.size();
    }
    const auto prefix = offset < tail_at_ ? std::min<uint64_t>(bytes, tail_at_ - offset) : 0;
    if (prefix == bytes) {
      auto result = ReadPrefix(offset, {iov_.data(), pages}, bytes, yield, deadline);
      if (!result.ok()) return result;
      offset += bytes;
      continue;
    }
    size_t remaining = prefix;
    size_t segments = 0;
    while (remaining) {
      const auto n = std::min(remaining, iov_[segments].iov_len);
      prefix_iov_[segments] = {iov_[segments].iov_base, n};
      remaining -= n;
      ++segments;
    }
    if (prefix) {
      auto s = ReadPrefix(offset, {prefix_iov_.data(), segments}, prefix, yield, deadline);
      if (!s.ok()) return s;
    }
    if (prefix < bytes) {
      uint64_t pos = offset;
      for (const auto& b : std::span(iov_).first(pages)) {
        const auto end = pos + b.iov_len;
        if (end > tail_at_) {
          const auto from = std::max(tail_at_, pos);
          if (end - tail_at_ > tail_bytes_.size()) return {Code::kCorruption, "repair extends beyond verified tail"};
          std::memcpy(static_cast<char*>(b.iov_base) + (from - pos), tail_bytes_.data() + (from - tail_at_),
                      end - from);
        }
        pos = end;
      }
    }
    offset += bytes;
  }
  return {};
}
Result RepairSources::ReadPrefix(uint64_t offset, std::span<const iovec> output, size_t bytes, void (*yield)(),
                                 IoDeadline deadline) {
  if (count_ == 1) {
    auto result = ReadOne(0, offset, output, deadline);
    if (!result.ok()) return result;
  } else {
    scratch_.resize(bytes);
    const iovec input{scratch_.data(), bytes};
    for (size_t source = 0; source < count_; ++source) {
      auto result = ReadOne(source, offset, {&input, 1}, deadline);
      if (!result.ok()) return result;
      size_t pos = 0;
      for (size_t i = 0; i < output.size(); ++i) {
        auto* out = static_cast<uint8_t*>(output[i].iov_base);
        if (!source) std::memset(out, 0, output[i].iov_len);
        codec_.Accumulate(source, scratch_.data() + pos, out, output[i].iov_len);
        pos += output[i].iov_len;
      }
      if (yield) yield();
    }
  }
  return {};
}
Result RepairSources::OpenTail(ReplicaClient& client, const RepairTopology& plan, IoDeadline deadline) {
  const auto k = size_t(plan.ec.data_units), p = size_t(plan.ec.parity_units);
  const size_t packet = plan.ec.stripe_size_bytes / k;
  const auto target = plan.options.ec_shard_index;
  if (!plan.tail || target >= k) return {Code::kConflict, "missing sealed data tail decision"};
  const auto& cut = *plan.tail;
  const uint64_t used = cut.protected_end - cut.parity_prefix;
  if (!used || used >= plan.ec.stripe_size_bytes ||
      !protocol::UawRedo::ValidWindow(plan.ec, cut.redo_start, cut.redo_end) || target * packet >= used ||
      plan.length - plan.formal_prefix != std::min<uint64_t>(packet, used - target * packet))
    return {Code::kConflict, "inconsistent target data or redo bounds"};
  std::vector<std::string> pieces(k + p);
  std::vector<uint8_t> available(k + p);
  std::vector<uint16_t> rows;
  for (size_t i = 0; i < k; ++i) {
    pieces[i].resize(packet);
    if (i * packet >= used) {
      available[i] = 1;
      rows.push_back(static_cast<uint16_t>(i));
    }
  }
  const size_t zero_rows = rows.size();
  std::string verified;
  meta::Status status{KYTESTORE_UNAVAILABLE, "insufficient valid UAW sources"};
  for (const auto& location : plan.sources) {
    const size_t slot = location.shard;
    if (slot >= k + 2 * p || (slot >= k && slot < k + p) || slot == target) continue;
    const bool redo = slot >= k;
    const size_t row = redo ? slot - p : slot;
    if (available[row]) continue;
    auto s = OpenOne(client, plan, location, 0, deadline);
    if (!s.ok()) {
      if (deadline.Expired()) return IoDeadline::Rejected();
      continue;
    }
    const auto at = redo ? cut.redo_start : plan.formal_prefix;
    const size_t n = redo ? cut.redo_end - at : std::min<uint64_t>(packet, used - slot * packet);
    std::string window;
    if (redo) window.resize(n);
    char* dest = redo ? window.data() : pieces[row].data();
    for (size_t pos = 0; pos < n;) {
      const auto take = std::min(n - pos, RepairBandwidth::kQuantum);
      const iovec bytes{dest + pos, take};
      s = ReadOne(0, at + pos, {&bytes, 1}, deadline);
      if (!s.ok()) break;
      pos += take;
    }
    readers_[0].reset();
    if (deadline.Expired()) return IoDeadline::Rejected();
    if (!s.ok() ||
        (redo && !protocol::UawTail::Parity(window, cut, plan.group_id, plan.ec, uint16_t(row - k), pieces[row])))
      continue;
    available[row] = 1;
    rows.push_back(static_cast<uint16_t>(row));
    if (rows.size() < k) continue;
    // A transport-valid data row can still disagree with the sealed digest. Try the independent sets
    // introduced by this donor before fetching another, keeping the implicit zero rows in every set.
    // A background repair has no overall deadline. Bound each decoding search by the donor view lifetime.
    const auto verify_by = deadline.Capped(ChunkRepairOptions::kViewLifetimeUs);
    status = protocol::UawTail::RestoreWithNewest(cut, plan.ec, pieces, rows, zero_rows, verify_by, verified);
    if (status.code != KYTESTORE_CRC_FAILED) break;
  }
  if (!status.ok()) return {static_cast<Code>(status.code), std::move(status.message)};
  tail_bytes_ = verified.substr(target * packet, plan.length - plan.formal_prefix);
  tail_at_ = plan.formal_prefix;
  failed_source_ = nullptr;
  return {};
}
bool RepairSources::Contains(std::span<const ReplicaLocation> locations, const ReplicaLocation& candidate) {
  return std::any_of(locations.begin(), locations.end(),
                     [&](const auto& entry) { return entry.SameReplica(candidate); });
}
const ReplicaLocation* RepairSources::NextMember(std::span<const ReplicaLocation> tried) const {
  for (size_t i = 0; i < count_; ++i)
    if (!Contains(tried, *locations_[i])) return locations_[i];
  return nullptr;
}
bool RepairSources::CanSupply(const RepairTopology& plan) {
  if (!meta::BlobValidation::IsEc(plan.options.replica_type)) return !plan.sources.empty();
  if (!meta::BlobValidation::ValidEc(plan.ec, plan.options.replica_type)) return false;
  std::vector<bool> distinct(plan.ec.data_units + plan.ec.parity_units);
  for (const auto& location : plan.sources) {
    if (location.shard == plan.options.ec_shard_index) return true;
    if (location.shard < distinct.size()) distinct[location.shard] = true;
  }
  if (plan.tail && plan.options.ec_shard_index < plan.ec.data_units && plan.length > plan.formal_prefix)
    return !plan.sources.empty();
  return plan.options.ec_shard_index < distinct.size() &&
         std::count(distinct.begin(), distinct.end(), true) >= plan.ec.data_units;
}
Result RepairSources::SourceError(Result result, const ReplicaLocation& source, uint64_t opened_uid) {
  result.message +=
      "; source=" + source.host + " port=" + std::to_string(source.port) + " chunk=" + std::to_string(source.chunk_id);
  if (opened_uid) result.message += " uid=" + std::to_string(opened_uid);
  if (source.shard != KYTESTORE_NO_EC_SHARD) result.message += " shard=" + std::to_string(source.shard);
  return result;
}
Result RepairSources::OpenOne(ReplicaClient& client, const RepairTopology& topology, const ReplicaLocation& location,
                              size_t slot, IoDeadline deadline) {
  if (deadline.Expired()) return IoDeadline::Rejected();
  auto failed = [&](Result error, uint64_t uid = 0) {
    failed_source_ = &location;
    return SourceError(std::move(error), location, uid);
  };
  std::unique_ptr<ReplicaReader> reader;
  auto result = client.Open(location, reader, deadline);
  if (!result.ok()) return failed(std::move(result));
  if (!reader) return failed({Code::kInternal, "missing source view"});
  const auto& d = reader->descriptor;
  if ((d.seal_revision != topology.revision) || !d.unique_id ||
      (location.unique_id && d.unique_id != location.unique_id) ||
      d.length != location.sealed_length.value_or(topology.length) || d.disposition != topology.final_state ||
      d.readable_end != d.length || d.seal_time != topology.seal_time ||
      (d.length < topology.length && location.shard == topology.options.ec_shard_index))
    return failed({Code::kConflict, "source differs from authoritative descriptor"}, d.unique_id);
  readers_[slot] = std::move(reader);
  locations_[slot] = &location;
  return {};
}
Result RepairSources::ReadOne(size_t slot, uint64_t offset, std::span<const iovec> buffers, IoDeadline deadline) {
  size_t bytes = 0;
  for (const auto& b : buffers) bytes += b.iov_len;
  auto result = budget_.Acquire(RepairTraffic::Receive, bytes, deadline);
  if (!result.ok()) return result;
  result = readers_[slot]->Read(offset, buffers, deadline);
  if (!result.ok()) {
    failed_source_ = locations_[slot];
    return SourceError(std::move(result), *failed_source_, readers_[slot]->descriptor.unique_id);
  }
  return result;
}
}  // namespace kyte::v2::local
