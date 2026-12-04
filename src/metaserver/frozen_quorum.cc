#include "kyte/meta/frozen_quorum.h"

#include <algorithm>
#include <bit>

#include "kyte/meta/blob_validation.h"
#include "kyte/protocol/read_sources.h"
#include "kyte/protocol/uaw_redo.h"

namespace kyte::meta {
bool FrozenQuorum::Healthy(const GroupRecord& g, size_t i) {
  if (!g.fences[i] || (g.isolated_slots & (UINT64_C(1) << i))) return false;
  if (i < g.observations.size() && g.observations[i] &&
      g.observations[i]->info.disposition.health != kytestore::ReplicaHealth::Healthy)
    return false;
  const auto& f = *g.fences[i];
  return !f.absent && f.stable.unique_id && f.stable.unique_id == g.chunk.plan.replicas[i].unique_id &&
         f.stable.disposition.phase == kytestore::ChunkPhase::Frozen &&
         f.stable.disposition.health == kytestore::ReplicaHealth::Healthy && f.stable.readable_end == f.stable.length;
}
bool FrozenQuorum::BlocksAppend(const GroupRecord& g) {
  const auto& p = g.chunk.plan;
  if (g.fences.size() != p.replicas.size() || !BlobValidation::ValidatePlan(p).ok()) return false;
  bool all_data = true, parity = false, redo = false;
  for (size_t i = 0; i < g.fences.size(); ++i) {
    const auto& f = g.fences[i];
    const auto& slot = p.replicas[i];
    // RecordWork verified the freeze token and binding. Even an unreadable frozen unit rejects Appends.
    const bool frozen = f && !f->absent && slot.unique_id && f->stable.unique_id == slot.unique_id;
    if (p.replica_type != ReplicaType::EcUaw) {
      if (frozen) return true;  // Replica and aligned EC require every unit on each Append.
    } else if (slot.role == UnitRole::Data) {
      all_data &= frozen;
    } else if (slot.role == UnitRole::Parity) {
      parity |= frozen;
    } else if (slot.role == UnitRole::Redo) {
      redo |= frozen;
    }
  }
  // UAW writes data on every Append, all parity on stripe completion and all redo on a partial stripe.
  return p.replica_type == ReplicaType::EcUaw && (all_data || (parity && redo));
}
// A healthy empty instance or a tag lookup returning NotFound on the planned disk is an explicit zero vote.
// A timeout contributes no vote. Any observed payload sends recovery through ordinary data/redo verification.
bool FrozenQuorum::EmptyPrivate(const GroupRecord& g) {
  const auto& p = g.chunk.plan;
  if (g.confirmed || g.fences.empty() || g.fences.size() != p.replicas.size()) return false;
  uint64_t empty = 0;
  for (size_t i = 0; i < g.fences.size(); ++i) {
    const auto& f = g.fences[i];
    if (!f) continue;
    if (f->stable.length) return false;
    if (f->absent || Healthy(g, i)) empty |= UINT64_C(1) << i;
  }
  if (p.replica_type == ReplicaType::Replica) return std::popcount(empty) > p.replica_count / 2;
  const size_t formal = p.ec.data_units + p.ec.parity_units;
  const auto mask = protocol::ReadSources::Mask(formal);
  if (std::popcount(empty & mask) < p.ec.data_units) return false;
  if (p.replica_type == ReplicaType::EcAw) return true;
  if (p.replica_type != ReplicaType::EcUaw || g.fences.size() != formal + p.ec.parity_units) return false;
  const auto redo_mask = protocol::ReadSources::Mask(g.fences.size()) & ~mask;
  const auto empty_redo = empty & redo_mask;
  // The first partial stripe writes D0 and every redo stream before acknowledgement. When D0 is unavailable,
  // require an explicit empty observation from every redo. The formal quorum above rules out a full stripe.
  return empty_redo && ((empty & 1) || empty_redo == redo_mask);
}
bool FrozenQuorum::Replicas(const GroupRecord& g, uint64_t& end, uint64_t& eligible, Digest& digest) {
  const size_t count = g.fences.size();
  const auto& p = g.chunk.plan;
  if (!count || count > ReadMapInfo::kMaxSlots || count != p.replica_count || count != p.replicas.size()) return false;
  // Boyer-Moore finds the only possible strict majority in two bounded passes.
  auto valid = [&](size_t i) {
    if (!Healthy(g, i)) return false;
    const auto& f = *g.fences[i];
    return f.stable.length >= g.confirmed && f.stable.length <= p.capacity_bytes &&
           (count == 1 || f.stable.length == g.confirmed || f.content_digest != Digest{});
  };
  auto agrees = [&](size_t i) {
    const auto& f = *g.fences[i];
    return f.stable.length == end && (end == g.confirmed || f.content_digest == digest);
  };
  size_t votes = 0;
  for (size_t i = 0; i < count; ++i) {
    if (!valid(i)) continue;
    if (!votes) {
      end = g.fences[i]->stable.length;
      digest = g.fences[i]->content_digest;
    }
    if (agrees(i))
      ++votes;
    else
      --votes;
  }
  votes = 0;
  eligible = 0;
  for (size_t i = 0; i < count; ++i) {
    if (valid(i) && agrees(i)) {
      eligible |= UINT64_C(1) << i;
      ++votes;
    }
  }
  return votes > count / 2;
}
bool FrozenQuorum::Stripes(const GroupRecord& g, uint64_t& stripes, uint64_t& eligible) {
  const auto& p = g.chunk.plan;
  const size_t k = p.ec.data_units, formal = k + p.ec.parity_units;
  if (!k || !p.packet_bytes || !p.ec.stripe_size_bytes || formal > ReadMapInfo::kMaxSlots || g.fences.size() < formal ||
      g.fences.size() != p.replicas.size())
    return false;
  std::array<uint64_t, ReadMapInfo::kMaxSlots> lengths{};
  size_t n = 0;
  for (size_t i = 0; i < formal; ++i)
    if (Healthy(g, i) && g.fences[i]->stable.length <= p.unit_capacity_bytes)
      lengths[n++] = g.fences[i]->stable.length / p.packet_bytes;
  if (n < k) return false;
  std::nth_element(lengths.begin(), lengths.begin() + k - 1, lengths.begin() + n, std::greater<>{});
  stripes = lengths[k - 1];
  if (stripes > p.capacity_bytes / p.ec.stripe_size_bytes) return false;
  eligible = 0;
  for (size_t i = 0; i < formal; ++i) {
    if (Healthy(g, i) && g.fences[i]->stable.length <= p.unit_capacity_bytes &&
        g.fences[i]->stable.length / p.packet_bytes >= stripes)
      eligible |= UINT64_C(1) << i;
  }
  return true;
}
uint64_t FrozenTailPlan::DataEnd(const ChunkPlan& p, size_t i) const {
  const auto at = prefix + i * uint64_t(p.packet_bytes);
  return prefix / p.ec.data_units + (end > at ? std::min<uint64_t>(p.packet_bytes, end - at) : 0);
}

bool FrozenQuorum::CoversTail(const ChunkPlan& p, const ReadTail& cut, uint64_t sources) {
  const unsigned k = p.ec.data_units, formal = k + p.ec.parity_units;
  const auto used = (cut.protected_end - cut.parity_prefix + p.packet_bytes - 1) / p.packet_bytes;
  const auto formal_mask = protocol::ReadSources::Mask(formal);
  return (!cut.parity_prefix || std::popcount(sources & formal_mask) >= k) &&
         std::popcount(sources & (protocol::ReadSources::Mask(used) | ~formal_mask)) >= int(used);
}

FrozenTailPlan FrozenQuorum::Uaw(const GroupRecord& g) {
  FrozenTailPlan plan;
  const auto& p = g.chunk.plan;
  const auto& progress = *g.chunk.uaw;
  const size_t formal = p.ec.data_units + p.ec.parity_units;
  uint64_t stripes = 0;
  if (!Stripes(g, stripes, plan.eligible)) return plan;
  plan.end = plan.prefix = stripes * p.ec.stripe_size_bytes;
  const auto floor = progress.units[formal].valid_end;
  uint64_t common = UINT64_MAX;
  for (size_t i = formal; i < g.fences.size(); ++i) {
    if (!Healthy(g, i)) continue;
    const auto length = g.fences[i]->stable.length;
    if (length >= floor && length <= p.redo_capacity_bytes) common = std::min(common, length);
  }
  // Every partial append updates every redo. At an exact stripe boundary,
  // the frozen first data row also excludes an acknowledged next partial stripe.
  if (common == UINT64_MAX && (!(plan.eligible & 1) || g.fences[0]->stable.length != stripes * p.packet_bytes))
    return plan;
  plan.redo_end = g.previous_redo_end.value_or(common == UINT64_MAX ? floor : common);
  if (plan.redo_end < floor || plan.redo_end > common) return plan;
  const FrozenRedo* tail = nullptr;
  for (size_t i = formal; i < g.fences.size(); ++i) {
    if (!Healthy(g, i) || g.fences[i]->stable.length < plan.redo_end) continue;
    const auto bit = UINT64_C(1) << i;
    if (!plan.redo_end) {
      plan.eligible |= bit;
      continue;
    }
    const auto& f = *g.fences[i];
    if (f.fence.writer.redo_end != plan.redo_end || !f.redo) {
      plan.probe_slots |= bit;
      continue;
    }
    if (tail && *tail != *f.redo) return plan;
    tail = &*f.redo;
    plan.eligible |= bit;
  }
  if (plan.redo_end && !tail && common != UINT64_MAX) return plan;
  if (tail && tail->stripe_begin > plan.prefix) return plan;
  if (!tail || tail->stripe_begin < plan.prefix) {
    if (plan.end >= g.confirmed) plan.step = FrozenTailPlan::Step::Adopt;
    return plan;
  }
  if (tail->visible > p.capacity_bytes - plan.prefix || tail->window_start < progress.redo_window_start ||
      !protocol::UawRedo::ValidWindow(p.ec, tail->window_start, plan.redo_end))
    return plan;
  plan.end += tail->visible;
  if (plan.end < g.confirmed ||
      (plan.end == g.confirmed ? progress.tail_digest != tail->digest || progress.version != tail->version
                               : tail->version <= progress.version))
    return plan;
  plan.proof = ReadTail{0,        p.key.placement_revision, p.writer_epoch, tail->version, plan.prefix,
                        plan.end, tail->window_start,       plan.redo_end,  tail->digest};
  const auto used = (tail->visible + p.packet_bytes - 1) / p.packet_bytes;
  bool short_data = false, all_touched_frozen = true;
  for (size_t i = 0; i < g.fences.size(); ++i) {
    if (i >= used && i < formal) continue;
    if (!Healthy(g, i))
      all_touched_frozen = false;
    else if (i < used && g.fences[i]->stable.length < plan.DataEnd(p, i)) {
      plan.eligible &= ~(UINT64_C(1) << i);
      short_data = true;
    }
  }
  if (CoversTail(p, *plan.proof, plan.eligible))
    plan.step = FrozenTailPlan::Step::Verify;
  else if (all_touched_frozen && short_data && !g.previous_redo_end && tail->previous_end >= floor) {
    // A missing receipt cannot disprove an ACK. All participants in this fanout
    // are frozen and its data is physically incomplete. Try exactly one predecessor.
    plan.step = FrozenTailPlan::Step::Previous;
    plan.redo_end = tail->previous_end;
    plan.probe_slots = 0;
    for (size_t i = formal; i < g.fences.size(); ++i) plan.probe_slots |= UINT64_C(1) << i;
  }
  return plan;
}
}  // namespace kyte::meta
