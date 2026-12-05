#include <openssl/sha.h>

#include <cassert>

#include "client/repair_sources.h"
#include "protocol/uaw_redo.h"
#include "ut/common/ec_repair_oracle.h"
#include "ut/common/memory_chunk_fs.h"
#include "ut/common/repair_peers.h"

namespace kytestore::tests::repair_tail_fault {
using namespace kyte::v2::local;
using kyte::protocol::UawRedo;

static void Restore(const std::string& original) {
  constexpr size_t packet = 4;
  ChunkCreateProfile profile{packet, false, ReplicaType::EcUaw};
  profile.ec_shard_index = 0;
  RepairTopology plan{std::min(packet, original.size()), 17, ChunkStatus::Sealed, profile, {}, 8};
  plan.group_id = 51;
  plan.ec = {2, 2, 2 * packet};
  plan.formal_prefix = 0;
  auto& cut = plan.tail.emplace();
  cut.placement = 5;
  cut.epoch = 11;
  cut.version = 3;
  cut.protected_end = original.size();
  cut.redo_end = std::min(packet, original.size()) + UawRedo::kBytes;
  SHA256(reinterpret_cast<const uint8_t*>(original.data()), original.size(), cut.digest.data());

  std::array<std::string, 2> pieces;
  for (size_t i = 0; i < pieces.size(); ++i) {
    pieces[i] = original.substr(std::min(original.size(), i * packet), packet);
    pieces[i].resize(packet, 0);
  }
  repair_fixture::ReplicaPeer peer;
  peer.data[1] = pieces[1].substr(0, original.size() > packet ? original.size() - packet : 0);
  if (!peer.data[1].empty()) peer.data[1][0] ^= 7;  // Read succeeds but this row disagrees with the durable digest.
  for (uint16_t i = 0; i < 2; ++i) {
    UawRedo record;
    record.kind = UawRedo::Kind::Snapshot;
    record.layout = plan.ec;
    record.ordinal = i;
    record.group = plan.group_id;
    record.placement = cut.placement;
    record.epoch = cut.epoch;
    record.version = cut.version;
    record.visible = original.size();
    record.digest = cut.digest;
    auto& window = peer.data[4 + i];
    window = ec_repair::Parity(pieces, i).substr(0, std::min(packet, original.size()));
    record.payload_size = window.size();
    record.AppendTo(window);
  }
  for (uint16_t slot : {1, 4, 5})
    plan.sources.push_back({"donor", uint16_t(10 + slot), slot, uint64_t(100 + slot), {}, 0, peer.data[slot].size()});
  bool refuse_data = false;
  peer.on_open = [&](const ReplicaLocation& donor) -> Result {
    if (refuse_data && donor.shard == 1) return {Code::kUnavailable, "data donor offline"};
    const auto length = peer.data[donor.shard].size();
    peer.descriptor = {1, length, 17, ChunkStatus::Sealed, profile, length, plan.revision};
    return {};
  };
  RepairBandwidth budget;
  auto open = [&](const RepairTopology& decision) {
    RepairSources sources(budget);
    const auto status = sources.Open(peer, decision, plan.group_id, IoDeadline(2'000'000));
    if (status.ok()) {
      storage_fixture::MemoryFS disk;
      ChunkBuffer slice;
      assert(disk.AcquireBuffer(1, decision.length - 1, slice).ok());
      assert(sources.Read(1, slice, nullptr, {}).ok() && slice.Payload(0) == original.substr(1, decision.length - 1));
      assert(disk.AcquireBuffer(decision.length, 1, slice).ok());
      assert(sources.Read(decision.length, slice, nullptr, {}).code == Code::kCorruption);
    }
    sources.Close();
    assert(peer.opened == peer.closed);
    return status.code;
  };
  RepairSources timed_out(budget);
  assert(timed_out.Open(peer, plan, plan.group_id, IoDeadline(0)).code == Code::kDeadlineExceeded && !peer.opened);
  auto missing = plan;
  missing.sources.clear();
  assert(open(missing) == Code::kUnavailable);
  auto invalid = plan;
  invalid.tail->redo_end = 0;
  assert(open(invalid) == Code::kConflict && !peer.opened);
  // A bad redo CRC removes one equation; a bad data row still cannot pass the authority digest.
  peer.data[5].back() ^= 1;
  if (original.size() > packet) assert(open(plan) == Code::kCrcFailed);
  peer.data[5].back() ^= 1;
  assert(open(plan) == Code::kOk);
  if (original.size() > packet) {
    refuse_data = true;
    assert(open(plan) == Code::kOk);  // Two independent redo equations can replace an unavailable data donor.
    peer.on_read = [](uint16_t, uint16_t slot, uint64_t) -> Result {
      return slot == 4 ? Result{Code::kIoError, "redo read failed"} : Result{};
    };
    assert(open(plan) == Code::kUnavailable);
    peer.on_read = {};
    refuse_data = false;
    peer.data[1] = original.substr(packet);
    const auto before = peer.opened;
    assert(open(plan) == Code::kOk && peer.opened == before + 2);
  }
}
int Entry(int, char**) {
  Restore("abcdefg");
  Restore("xy");  // One unsent all-zero systematic row is known from the sealed EOF.
  return 0;
}
}  // namespace kytestore::tests::repair_tail_fault
