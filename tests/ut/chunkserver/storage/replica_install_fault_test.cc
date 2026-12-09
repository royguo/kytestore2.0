#include <cassert>

#include "chunkserver/chunk_repair.h"
#include "ut/common/ec_repair_oracle.h"
#include "ut/common/memory_chunk_fs.h"
#include "ut/common/repair_peers.h"

namespace kytestore::tests::replica_install_fault {
using namespace kyte::v2::local;

// Keep the durable seal separate from the requested state so inspection can observe a torn footer.
class InstallDisk final : public storage_fixture::MemoryFS {
 public:
  Result SyncCreated(ChunkObjectKey key) override {
    return chunks.contains(key) ? Result{} : Result{Code::kNotFound, {}};
  }
  Result Seal(ChunkObjectKey key, uint64_t length, uint64_t time, uint64_t uid) override {
    assert(chunks.contains(key) && key.generation == uid);
    seals[key] = {1, length, time};
    return {};
  }
  Result InspectChunk(uint64_t id, ChunkState& state, RecoveryStats&, bool& retry, ChunkInspection) override {
    retry = false;
    const auto key = state.Object(id);
    const auto seal = seals.find(key);
    if (seal == seals.end()) return {Code::kCorruption, "missing mock footer"};
    state.length = short_footer ? seal->second.size - 1 : seal->second.size;
    state.seal_time = seal->second.time;
    return {};
  }
  Result Delete(ChunkObjectKey key) override {
    seals.erase(key);
    return chunks.erase(key) ? Result{} : Result{Code::kNotFound, {}};
  }
  std::map<ChunkObjectKey, SealTarget> seals;  // Persisted lengths and seal times by physical generation.
  bool short_footer = false;                   // Read back an EOF one byte shorter than the requested seal.
};

class Journal final : public ChunkLifecycle {
 public:
  Result Persist(uint64_t, ChunkState&) override { return {Code::kUnsupported, {}}; }
  Result Install(uint64_t, ChunkState& s) override {
    s.chunk_journal_sn = ++installed;
    return {};
  }
  uint64_t installed = 0;  // Count only published installation records.
};

static void MirrorFaults() {
  constexpr uint64_t id = 51;
  constexpr size_t length = 2 * kPayloadBytes + 7;
  const ChunkCreateProfile profile{length};
  const ChunkRepairRequest install{id, RepairKind::InstallReplica};
  enum class Fault { StaleDonor, CorruptSuffix, ShortFooter, NewAuthority };
  for (auto fault : {Fault::StaleDonor, Fault::CorruptSuffix, Fault::ShortFooter, Fault::NewAuthority}) {
    MemoryLocalKV kv;
    InstallDisk disk;
    Journal journal;
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    repair_fixture::TopologyPeer meta;
    meta.topology = {length, 17, ChunkStatus::Sealed, profile, {{"donor", 1, KYTESTORE_NO_EC_SHARD, id}}, 4};
    repair_fixture::ReplicaPeer peer;
    ec_repair::Encode(peer.data, length);
    peer.descriptor = {100, length, 17, ChunkStatus::Sealed, profile, length, 4};
    ChunkRepairer repair(store, meta, peer, {2});
    unsigned lookups = 0;
    meta.during_resolve = [&] {
      if (fault == Fault::NewAuthority && ++lookups == 2) ++meta.topology.revision;
    };
    if (fault == Fault::StaleDonor) ++peer.descriptor.seal_revision;
    if (fault == Fault::CorruptSuffix)
      peer.on_read = [](uint16_t, uint16_t, uint64_t offset) -> Result {
        return offset ? Result{Code::kCrcFailed, "corrupt suffix on donor"} : Result{};
      };
    disk.short_footer = fault == Fault::ShortFooter;
    ChunkRepairResult receipt;
    const auto expected = fault == Fault::CorruptSuffix ? Code::kCrcFailed
                          : fault == Fault::ShortFooter ? Code::kCorruption
                                                        : Code::kConflict;
    const auto rejected = repair.Repair(install, receipt);
    assert(rejected.code == expected && !receipt.published && journal.installed == 0);
    ChunkState state;
    assert(store.ReplicaInfo(id, state).code == Code::kNotFound);
    assert(store.ReclaimRepairObjects().ok() && disk.chunks.empty() && disk.seals.empty());
    assert(peer.opened == peer.closed);
    meta.during_resolve = {};
    peer.on_read = {};
    peer.descriptor.seal_revision = meta.topology.revision;
    disk.short_footer = false;
    assert(repair.Repair(install, receipt).ok() && receipt.published && receipt.verified_bytes == length);
    assert(store.ReplicaInfo(id, state).ok() && state.unique_id == receipt.unique_id && state.WasSealed());
    std::string result;
    assert(store.Read(id, kPayloadBytes - 1, length - kPayloadBytes + 1, result).ok());
    assert(result == peer.data[0].substr(kPayloadBytes - 1));
    assert(journal.installed == 1 && disk.chunks.size() == 1 && peer.opened == peer.closed);
  }
}

static void EcQuorum() {
  constexpr uint64_t id = 82;
  constexpr size_t length = 2 * kPayloadBytes + 31;
  ChunkCreateProfile profile{length, false, kytestore::ReplicaType::EcAw};
  profile.ec_shard_index = 2;
  MemoryLocalKV kv;
  InstallDisk disk;
  Journal journal;
  LocalChunkStore store(kv, disk);
  store.SetLifecycle(&journal);
  repair_fixture::TopologyPeer meta;
  meta.topology = {length, 13, ChunkStatus::Sealed, profile, {}, 2};
  meta.topology.ec = {6, 3, 6 * 65536};
  for (uint16_t slot : {0, 1, 3, 5, 7, 7})
    meta.topology.sources.push_back({"donor", static_cast<uint16_t>(20 + slot), slot, 100U + slot});
  repair_fixture::ReplicaPeer peer;
  ec_repair::Encode(peer.data, length);
  peer.descriptor = {100, length, 13, ChunkStatus::Sealed, profile, length, 2};
  ChunkRepairer repair(store, meta, peer, {2});
  ChunkRepairResult receipt;
  const ChunkRepairRequest install{id, RepairKind::InstallReplica};
  assert(repair.Repair(install, receipt).code == Code::kUnavailable);
  assert(!receipt.published && disk.chunks.empty() && journal.installed == 0 && peer.opened == peer.closed);
  meta.topology.sources.push_back({"spare", 28, 8, 108});
  assert(repair.Repair(install, receipt).ok() && receipt.published && receipt.verified_bytes == length);
  std::string bytes;
  assert(store.Read(id, 0, length, bytes).ok() && bytes == peer.data[2]);
  assert(journal.installed == 1 && peer.opened == peer.closed);
}
int Entry(int, char**) {
  MirrorFaults();
  EcQuorum();
  return 0;
}
}  // namespace kytestore::tests::replica_install_fault
