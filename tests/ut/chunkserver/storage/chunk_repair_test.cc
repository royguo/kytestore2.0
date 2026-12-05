#include <photon/photon.h>
#include <photon/thread/thread11.h>

#include <cassert>
#include <cstring>
#include <filesystem>
#include <iostream>

#include "chunkserver/chunk_journal.h"
#include "chunkserver/chunk_journal_reader.h"
#include "chunkserver/chunk_recovery.h"
#include "chunkserver/chunk_scrubber.h"
#include "chunkserver/file_chunk_fs.h"
#include "chunkserver/photon_chunk_meta_checkpoint.h"
#include "transport/photon_chunk.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/ec_repair_oracle.h"

namespace kytestore::tests::chunk_repair {
using namespace kyte::v2::local;
using kytestore::client::ReplicaDescriptor;

void Check(const Result& r) {
  if (!r.ok()) {
    std::cerr << kytestore::client::CodeName(r.code) << " " << r.message << '\n';
    std::abort();
  }
}
class Meta final : public RepairTopologyClient {
 public:
  RepairTopology topology;
  std::function<void()> during_resolve;
  Code failure = Code::kOk;
  Result Resolve(uint64_t, RepairTopology& out, IoDeadline) override {
    if (during_resolve) during_resolve();
    if (failure != Code::kOk) return {failure, "mock topology unavailable"};
    out = topology;
    return {};
  }
};
class Peer final : public ReplicaClient {
 public:
  std::array<std::string, 9> data;
  ReplicaDescriptor descriptor;
  size_t opened = 0, closed = 0;
  bool fail = false;
  std::function<Result(const ReplicaLocation&)> on_open;
  std::function<Result(uint16_t, uint16_t, uint64_t)> on_read;
  class View final : public ReplicaReader {
   public:
    View(Peer& peer, const ReplicaLocation& location)
        : peer_(peer),
          port_(location.port),
          shard_(location.shard),
          data_(peer.data.at(shard_ == KYTESTORE_NO_EC_SHARD ? 0 : shard_)) {
      ++peer.opened;
    }
    ~View() { ++peer_.closed; }
    Result Read(uint64_t offset, std::span<const iovec> buffers, IoDeadline) override {
      if (peer_.fail) return {Code::kIoError, "source disk EIO"};
      if (peer_.on_read) {
        auto result = peer_.on_read(port_, shard_, offset);
        if (!result.ok()) return result;
      }
      for (const auto& b : buffers) {
        if (offset > data_.size() || b.iov_len > data_.size() - offset) return {Code::kReadPastEnd, {}};
        std::memcpy(b.iov_base, data_.data() + offset, b.iov_len);
        offset += b.iov_len;
      }
      return {};
    }

   private:
    Peer& peer_;
    uint16_t port_, shard_;
    const std::string& data_;
  };
  Result Open(const ReplicaLocation& source, std::unique_ptr<ReplicaReader>& out, IoDeadline) override {
    if (on_open) {
      auto result = on_open(source);
      if (!result.ok()) return result;
    }
    out = std::make_unique<View>(*this, source);
    out->descriptor = descriptor;
    out->descriptor.unique_id += source.chunk_id;
    out->descriptor.options.ec_shard_index = source.shard;
    return {};
  }
};
// Stop one already-admitted old reader between disk batches on the owner.
class Gate final : public ChunkFS {
 public:
  explicit Gate(PhotonFileChunkFS& fs) : fs(fs) {}
  PhotonFileChunkFS& fs;
  bool armed = false, entered = false, release = false;
  bool pause_reclaim = false, reclaim_entered = false;
  size_t failed_stage_reads = 0, staged_creates = 0;
  Result Create(ChunkObjectKey k, ChunkCreateProfile o, uint64_t uid) override {
    if (k.generation) ++staged_creates;
    return fs.Create(k, o, uid);
  }
  Result ReadPage(ChunkObjectKey k, uint64_t n, Page& p, IoTrace* t) override { return fs.ReadPage(k, n, p, t); }
  Result WritePage(ChunkObjectKey k, uint64_t n, const Page& p, IoTrace* t) override {
    return fs.WritePage(k, n, p, t);
  }
  Result ReadPages(ChunkObjectKey k, uint64_t n, std::span<Page> pages, IoTrace* t, IoDeadline d) override {
    if (k.generation && failed_stage_reads) {
      --failed_stage_reads;
      return {Code::kIoError, "staging readback failed"};
    }
    if (armed && !k.generation && n == 1) {
      armed = false;
      entered = true;
      while (!release) photon::thread_usleep(100);
    }
    return fs.ReadPages(k, n, pages, t, d);
  }
  Result SyncCreated(ChunkObjectKey k) override { return fs.SyncCreated(k); }
  Result Seal(ChunkObjectKey k, uint64_t n, uint64_t time, uint64_t uid) override { return fs.Seal(k, n, time, uid); }
  Result Delete(ChunkObjectKey k) override {
    if (pause_reclaim && !k.generation) {
      reclaim_entered = true;
      while (pause_reclaim) photon::thread_usleep(100);
    }
    return fs.Delete(k);
  }
  Result InspectChunk(uint64_t id, ChunkState& s, RecoveryStats& stats, bool& retry, ChunkInspection mode) override {
    return fs.InspectChunk(id, s, stats, retry, mode);
  }
};

void SealedRepairLifecycle(const std::string& path) {
  std::filesystem::create_directory(path);
  constexpr uint64_t id = 82;
  const ChunkCreateProfile options{8192};
  const std::string bytes(kPayloadBytes + 17, 's');
  const ChunkRepairRequest whole{id, RepairKind::WholeChunk};
  for (unsigned boot = 0; boot < 3; ++boot) {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    RecoveryStats recovery;
    uint64_t generation = 0;
    Check(RecoverChunks(path, fs.disk_id(), fs, journal, kv, recovery, generation));
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    if (!boot) {
      Check(store.Create(id, options));
      Check(store.Append(id, kytestore::tests::ObservedUid(store, id), 0, bytes));
      Check(store.Seal(id, kytestore::tests::ObservedUid(store, id), 0));
      Page page;
      Check(fs.ReadPage(id, 0, page));
      page[kHeaderBytes] ^= std::byte{1};
      Check(fs.WritePage(id, 0, page));
      std::string read;
      assert(store.Read(id, 0, 1, read).code == Code::kCrcFailed);
    }
    ChunkState state;
    Check(store.ReplicaInfo(id, state));
    assert(state.status == ChunkStatus::BrokenReadOnly && !state.seal_time && state.WasSealed());
    std::optional<ChunkState> prior = state;
    JournalRecord reopen{state.chunk_journal_sn + 1, id, bytes.size(), 0, ChunkStatus::Writable, options};
    reopen.replaces_unique_id = state.unique_id;
    reopen.unique_id = state.unique_id == 1 ? 2 : 1;
    assert(ChunkJournalReader::Apply(prior, reopen).code == Code::kCorruption);
    Meta meta;
    meta.topology = {bytes.size(), 0, ChunkStatus::Writable, options, {{"peer", 1, KYTESTORE_NO_EC_SHARD, id}}, 1};
    Peer peer;
    peer.descriptor = {739, bytes.size(), 0, ChunkStatus::Writable, options, bytes.size(), 1};
    peer.data[0] = bytes;
    ChunkRepairer repair(store, meta, peer);
    ChunkRepairResult receipt;
    assert(repair.Repair(whole, receipt).code == Code::kConflict && !peer.opened);
    assert(store.Append(id, kytestore::tests::ObservedUid(store, id), bytes.size(), "x").code == Code::kChunkBroken);
    if (boot == 1) {  // This boot replayed the journal. Force the next boot through a checkpoint.
      assert(!generation);
      PhotonChunkMetaCheckpoint cp(path, fs.disk_id());
      cp.BindJournal(journal, kv);
      Check(cp.Dump(kv, 1));
    }
    if (boot != 2) continue;
    assert(generation);
    meta.topology.final_state = ChunkStatus::Sealed;
    peer.descriptor.disposition = ChunkStatus::Sealed;
    Check(repair.Repair(whole, receipt));
    assert(receipt.published && receipt.unique_id != state.unique_id);
    std::string read;
    Check(store.Read(id, 0, bytes.size(), read));
    assert(read == bytes);
    assert(store.Append(id, kytestore::tests::ObservedUid(store, id), bytes.size(), "x").code == Code::kChunkSealed);
    Check(store.ReclaimRepairObjects());
    Check(store.Delete(id, ObservedUid(store, id)));
    assert(repair.Repair(whole, receipt).code == Code::kChunkDeleted);
    Check(store.ReclaimDeleted(id));
    assert(repair.Repair(whole, receipt).code == Code::kNotFound);
    Check(store.Create(id, options));
    Check(store.Stat(id, state));
    assert(!state.WasSealed() && state.status == ChunkStatus::Writable);
  }
}

void DamagePage(PhotonFileChunkFS& fs, LocalChunkStore& store, uint64_t id, uint64_t page) {
  Page bytes;
  Check(fs.ReadPage(id, page, bytes));
  bytes[0] ^= std::byte{1};
  Check(fs.WritePage(id, page, bytes));
  std::string output;
  assert(store.Read(id, page * kPayloadBytes, 1, output).code == Code::kCrcFailed && output.empty());
}

void Run(const std::string& path) {
  constexpr uint64_t id = 27;
  constexpr size_t bytes = 5 * kPayloadBytes + 19;
  ChunkCreateProfile options{2 * bytes, false, kytestore::ReplicaType::Replica};
  uint64_t new_uid = 0;
  std::string original(bytes, 'a'), correct(bytes, 'b'), out;
  {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    MemoryLocalKV kv;
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    RecoveryStats startup;
    uint64_t generation = 0;
    Check(RecoverChunks(path, fs.disk_id(), fs, journal, kv, startup, generation));
    PhotonChunkMetaCheckpoint cp(path, fs.disk_id());
    cp.BindJournal(journal, kv);
    Gate gate(fs);
    LocalChunkStore store(kv, gate);
    store.SetLifecycle(&journal);
    store.SetCooperativeYield([] { photon::thread_usleep(1); });
    Check(store.Create(id, options));
    Check(store.Append(id, kytestore::tests::ObservedUid(store, id), 0, original));
    ChunkState old;
    Check(store.Stat(id, old));
    Meta meta;
    meta.topology = {bytes, 0, ChunkStatus::Writable, options, {{"peer", 1, KYTESTORE_NO_EC_SHARD, id}}, 1};
    Peer peer;
    peer.descriptor = {123, bytes, 0, ChunkStatus::Writable, options, bytes, 1};
    peer.data[0] = correct;
    ChunkRepairer repair(store, meta, peer, {2});
    ChunkRepairResult result;
    const ChunkRepairRequest whole{id, RepairKind::WholeChunk};
    assert(repair.Repair(whole, result).code == Code::kConflict);
    assert(repair.Repair({id + 1, RepairKind::WholeChunk}, result).code == Code::kNotFound);
    Check(store.Seal(id, kytestore::tests::ObservedUid(store, id), 0));
    for (uint64_t page : {2, 3}) DamagePage(fs, store, id, page);
    ChunkState damaged;
    Check(kv.Get(id, damaged));
    auto pending = damaged;
    pending.recheck_pending = true;
    Check(kv.Put(id, pending));
    assert(repair.Repair({id, RepairKind::Pages, 0, 1}, result).code == Code::kBusy && !peer.opened);
    Check(kv.Put(id, damaged));
    auto expired = whole;
    expired.timeout_us = 0;
    assert(repair.Repair(expired, result).code == Code::kInvalidArgument);
    assert(repair.Repair(whole, result).code == Code::kConflict);  // Writable topology cannot authorize repair.
    meta.topology.final_state = ChunkStatus::Sealed;
    peer.descriptor.disposition = ChunkStatus::Sealed;
    assert(repair.Repair(whole, result, IoDeadline(0)).code == Code::kDeadlineExceeded);
    assert(repair.Repair({id, RepairKind::Pages, 5, 2}, result).code == Code::kOutOfRange);
    // A healthy page or a mixed range fails before contacting the topology provider.
    meta.during_resolve = [] { assert(false && "unconfirmed range reached the topology provider"); };
    assert(repair.Repair({id, RepairKind::Pages, 0, 1}, result).code == Code::kConflict);
    assert(repair.Repair({id, RepairKind::Pages, 3, 3}, result).code == Code::kConflict);
    assert(!peer.opened && !result.verified_bytes && !result.published);
    Check(store.Read(id, 4 * kPayloadBytes, 10, out));
    assert(out == original.substr(0, 10));
    // A read may discover more damage while repair is awaiting the topology.
    Page before_repair, after_repair;
    Check(fs.ReadPage(id, 3, before_repair));
    meta.during_resolve = [&] { DamagePage(fs, store, id, 5); };
    assert(repair.Repair({id, RepairKind::Pages, 3, 1}, result).code == Code::kConflict);
    Check(fs.ReadPage(id, 3, after_repair));
    assert(before_repair == after_repair && !result.verified_bytes && !result.published);
    meta.during_resolve = {};
    peer.fail = true;
    assert(repair.Repair({id, RepairKind::Pages, 3, 1}, result).code == Code::kIoError);
    assert(repair.Repair(whole, result).code == Code::kIoError && !result.published);
    // A failing peer followed by rapid retries must not accumulate staging objects.
    assert(repair.Repair(whole, result).code == Code::kBusy && gate.repair_garbage.size() == 1);
    Check(store.ReclaimRepairObjects());
    Check(store.Read(id, 0, 10, out));
    assert(out == original.substr(0, 10));
    peer.fail = false;
    Check(repair.Repair({id, RepairKind::Pages, 3, 1}, result));
    assert(result.unique_id == old.unique_id && !result.published && result.verified_bytes == kPayloadBytes);
    Check(store.Read(id, 3 * kPayloadBytes, 10, out));
    assert(out == correct.substr(0, 10));
    Check(store.Read(id, 4 * kPayloadBytes, 10, out));
    assert(out == original.substr(0, 10));
    assert(store.Append(id, kytestore::tests::ObservedUid(store, id), bytes, "x").code == Code::kChunkBroken);
    const ChunkRepairRequest last_page{id, RepairKind::Pages, 5, 1, 1000};
    meta.during_resolve = [] { photon::thread_usleep(3000); };
    assert(repair.Repair(last_page, result).code == Code::kDeadlineExceeded && !result.published);
    const auto verified_before = repair.Stats()[size_t(RepairKind::Pages)].verified_bytes;
    KVRecord candidate{id};
    Check(kv.Get(id, candidate.state));
    Check(repair.RepairInBackground(candidate));
    assert(repair.Stats()[size_t(RepairKind::Pages)].verified_bytes == verified_before + kPayloadBytes);
    meta.during_resolve = {};
    Check(cp.Dump(kv, 1));
    gate.armed = true;
    std::string before;
    auto* read = photon::thread_enable_join(
        photon::thread_create11([&] { Check(store.Read(id, 0, 2 * kPayloadBytes, before)); }));
    while (!gate.entered) photon::thread_usleep(50);
    Check(repair.Repair(whole, result));
    new_uid = result.unique_id;
    assert(new_uid && new_uid != old.unique_id && result.published && result.verified_bytes == bytes);
    Check(store.Read(id, 0, bytes, out));
    assert(out == correct);
    Check(store.ReclaimRepairObjects());
    assert(std::filesystem::exists(path + "/27.chunk"));
    gate.release = true;
    photon::thread_join(read);
    assert(before == original.substr(0, 2 * kPayloadBytes));
    gate.pause_reclaim = true;
    auto* reclaim = photon::thread_enable_join(photon::thread_create11([&] { Check(store.ReclaimRepairObjects()); }));
    while (!gate.reclaim_entered) photon::thread_usleep(50);
    assert(repair.Repair(whole, result).code == Code::kConflict);
    gate.pause_reclaim = false;
    photon::thread_join(reclaim);
    assert(!std::filesystem::exists(path + "/27.chunk"));
    assert(repair.Repair(whole, result).code == Code::kConflict);
    assert(peer.opened == peer.closed);
  }
  for (int phase = 0; phase < 2; ++phase) {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    Check(RecoverChunks(path, fs.disk_id(), fs, journal, kv, stats, generation));
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    ChunkState state;
    Check(store.Stat(id, state));
    assert(state.replacement && state.unique_id == new_uid);
    Check(store.Read(id, 0, bytes, out));
    assert(out == correct);
    if (!phase) {
      assert(store.Append(id, kytestore::tests::ObservedUid(store, id), bytes, "x").code == Code::kChunkSealed);
      PhotonChunkMetaCheckpoint cp(path, fs.disk_id());
      cp.BindJournal(journal, kv);
      Check(cp.Dump(kv, 2));
    } else {
      assert(store.Read(id, bytes, 1, out).code == Code::kReadPastEnd);
      Check(store.Delete(id, ObservedUid(store, id)));
      Check(store.ReclaimDeleted(id));
      Check(store.Create(id, options));
      constexpr uint64_t missing = 29, empty = 30;
      Check(store.Create(missing, options));
      Check(store.Append(missing, kytestore::tests::ObservedUid(store, missing), 0, original));
      Check(store.Stat(missing, state));
      Check(fs.Delete(missing));
      assert(!store.Read(missing, 0, 8, out).ok());
      ChunkState damaged;
      Check(store.ReplicaInfo(missing, damaged));
      assert(damaged.status == ChunkStatus::BrokenNotAvailable);
      Meta simple;
      Peer remote;
      ChunkRepairResult receipt;
      simple.topology = {bytes, 10, ChunkStatus::Sealed, options, {{"peer", 1, KYTESTORE_NO_EC_SHARD, missing}}, 1};
      remote.descriptor = {35, bytes, 10, ChunkStatus::Sealed, options, bytes, 1};
      remote.data[0] = correct;
      ChunkRepairer replace(store, simple, remote);
      uint64_t observed = 0;
      assert(replace.Repair({missing, RepairKind::WholeChunk}, receipt).code == Code::kConflict && !remote.opened);
      assert(store.FinalizeSeal(missing, damaged.unique_id, {1, bytes, 10}, observed).code == Code::kSealNeedsRepair);
      assert(replace.Repair({missing, RepairKind::Pages, 0, 1}, receipt).code == Code::kInvalidArgument);
      Check(replace.Repair({missing, RepairKind::WholeChunk}, receipt));
      Check(store.Read(missing, 0, bytes, out));
      assert(out == correct);
      Check(store.Create(empty, options));
      Check(store.Stat(empty, state));
      Check(store.MarkReadOnly(empty, state.unique_id, 0));
      simple.topology.length = 0;
      simple.topology.sources.front().chunk_id = empty;
      remote.descriptor.length = remote.descriptor.readable_end = 0;
      assert(replace.Repair({empty, RepairKind::WholeChunk}, receipt).code == Code::kConflict);
      assert(store.FinalizeSeal(empty, state.unique_id, {1, 0, 10}, observed).code == Code::kSealNeedsRepair);
      Check(replace.Repair({empty, RepairKind::WholeChunk}, receipt));
      assert(receipt.published && !receipt.verified_bytes);
      Check(store.Read(empty, 0, 0, out));
      assert(out.empty());
      constexpr uint64_t ec_id = 28;
      auto ec = options;
      ec.replica_type = kytestore::ReplicaType::EcAw;
      ec.ec_shard_index = 2;
      Check(store.Create(ec_id, ec));
      Check(store.Append(ec_id, kytestore::tests::ObservedUid(store, ec_id), 0, original));
      Check(store.Seal(ec_id, kytestore::tests::ObservedUid(store, ec_id), 10));
      for (uint64_t page : {1, 2, 3, 5}) DamagePage(fs, store, ec_id, page);
      Meta meta;
      meta.topology = {bytes, 10, ChunkStatus::Sealed, ec, {}, 1};
      meta.topology.ec = {6, 3, 6 * 65536};
      for (uint16_t shard : {0, 1, 3, 5, 7, 8})
        meta.topology.sources.push_back({"peer", 1, shard, 100 + uint64_t(shard)});
      Peer peer;
      peer.descriptor = {0, bytes, 10, ChunkStatus::Sealed, ec, bytes, 1};
      ec_repair::Encode(peer.data, bytes);
      ChunkRepairer repair(store, meta, peer, {2});
      ChunkRepairResult r;
      Check(repair.Repair({ec_id, RepairKind::Pages, 2, 1}, r));
      Check(store.Read(ec_id, 2 * kPayloadBytes, kPayloadBytes, out));
      assert(out == peer.data[2].substr(2 * kPayloadBytes, kPayloadBytes));
      ChunkInfo partial;
      Check(store.GetInfo(ec_id, partial));
      assert(partial.damage_range_count == 3 && partial.damaged_pages[0].first == 1 &&
             partial.damaged_pages[1].first == 3 && partial.damaged_pages[2].first == 5);
      // A matching shard is last in the topology but should require only one open.
      meta.topology.sources.push_back({"mirror", 2, 2, 702});
      const auto before = peer.opened;
      Check(repair.Repair({ec_id, RepairKind::Pages, 3, 1}, r));
      assert(peer.opened == before + 1);
      meta.topology.sources.pop_back();
      meta.topology.sources.pop_back();
      assert(repair.Repair({ec_id, RepairKind::WholeChunk}, r).code == Code::kUnavailable);
      meta.topology.sources.push_back({"peer", 1, 8, 108});
      Check(repair.Repair({ec_id, RepairKind::WholeChunk}, r));
      assert(r.published);
      Check(store.Read(ec_id, 0, bytes, out));
      assert(out == peer.data[2]);
      assert(peer.opened == peer.closed);
    }
  }
}
void InstallationAndQuarantine(const std::string& path) {
  std::filesystem::create_directory(path);
  constexpr uint64_t id = 91, revision = 17, length = 3 * kPayloadBytes + 11;
  ChunkCreateProfile options{length + 1024};
  Meta meta;
  meta.topology = {length, 0, ChunkStatus::Sealed, options, {{"source", 1, KYTESTORE_NO_EC_SHARD, id}}, revision};
  Peer peer;
  peer.data[0] = std::string(length, 'd');
  peer.descriptor = {813, length, 0, ChunkStatus::Sealed, options, length, revision};
  uint64_t installed = 0;
  for (size_t boot = 0; boot < 3; ++boot) {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    Check(RecoverChunks(path, fs, journal, kv, stats, generation));
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    ChunkRepairer repair(store, meta, peer);
    ChunkRepairResult receipt;
    ChunkInfo info;
    std::string data;
    if (!boot) {
      uint64_t eof = 0;
      assert(store.SealAt(id, 1, 0, 12, eof).code == Code::kNotFound && eof == UINT64_MAX);
      Check(store.Create(90, options));
      Check(store.Append(90, kytestore::tests::ObservedUid(store, 90), 0, "abc"));
      const auto sn = journal.LastChunkJournalSn();
      assert(store.SealAt(90, kytestore::tests::ObservedUid(store, 90), 2, 0, eof).code == Code::kOffsetMismatch &&
             eof == 3 && journal.LastChunkJournalSn() == sn);
      Check(store.SealAt(90, kytestore::tests::ObservedUid(store, 90), 3, 0, eof));
      Check(store.SealAt(90, kytestore::tests::ObservedUid(store, 90), 3, 12, eof));
      assert(store.SealAt(90, kytestore::tests::ObservedUid(store, 90), 4, 0, eof).code == Code::kOffsetMismatch &&
             eof == 3 && journal.LastChunkJournalSn() == sn + 1);
      assert(repair.Repair({90, RepairKind::InstallReplica}, receipt).code == Code::kAlreadyExists);
      meta.during_resolve = [&] {
        assert(store.GetInfo(id, info).code == Code::kBusy && store.Create(id, options).code == Code::kBusy);
        assert(store.GetInfo(90, info).ok() && info.disposition.phase == ChunkPhase::Sealed);
      };
      meta.topology.discarded = {{3, 1}};
      assert(repair.Repair({id, RepairKind::InstallReplica}, receipt).code == Code::kConflict);
      assert(store.GetInfo(id, info).code == Code::kNotFound);
      meta.topology.discarded = {{1, 1}};
      peer.fail = true;
      assert(repair.Repair({id, RepairKind::InstallReplica}, receipt).code == Code::kIoError && !receipt.published);
      Check(store.ReclaimRepairObjects());
      assert(store.GetInfo(id, info).code == Code::kNotFound);
      peer.fail = false;
      unsigned lookups = 0;
      meta.during_resolve = [&] {
        if (++lookups == 2) ++meta.topology.revision;
      };
      assert(repair.Repair({id, RepairKind::InstallReplica}, receipt).code == Code::kConflict && !receipt.published);
      assert(store.GetInfo(id, info).code == Code::kNotFound);
      Check(store.ReclaimRepairObjects());
      meta.topology.revision = revision;
      meta.during_resolve = {};
      Check(repair.Repair({id, RepairKind::InstallReplica}, receipt));
      assert(receipt.published && receipt.verified_bytes == length && receipt.unique_id != peer.descriptor.unique_id);
      installed = receipt.unique_id;
      meta.during_resolve = {};
    }
    Check(store.GetInfo(id, info));
    assert(info.disposition.phase == ChunkPhase::Sealed && info.disposition.health == ReplicaHealth::Healthy &&
           info.readable_end == length && info.length == length);
    assert(repair.Repair({id, RepairKind::InstallReplica}, receipt).code == Code::kAlreadyExists);
    assert(store.Read(id, kPayloadBytes, 1, data).code == Code::kCrcFailed);
    Check(store.Read(id, 2 * kPayloadBytes, kPayloadBytes + 11, data));
    assert(data == peer.data[0].substr(2 * kPayloadBytes));
    ChunkState selection;
    Check(store.ReplicaInfo(id, selection));
    assert(selection.unique_id == installed);
    if (boot == 1) {
      assert(repair.Quarantine(id, revision + 1, info.chunk_journal_sn).code == Code::kConflict);
      assert(repair.Quarantine(id, revision, info.chunk_journal_sn - 1).code == Code::kConflict);
      ChunkState source_view;
      Check(store.OpenReplicaView(id, source_view));
      Check(repair.Quarantine(id, revision, info.chunk_journal_sn));
      ChunkBuffer range;
      uint64_t previous = 0;
      assert(store.ReadReplicaRange(id, source_view.unique_id, 0, 1, range, previous, nullptr, {}).code ==
             Code::kChunkBroken);
      store.CloseReplicaView(id);
      assert(store.Read(id, 0, 1, data).code == Code::kChunkBroken && data.empty());
      Check(store.GetInfo(id, info));
      assert(info.length == length && !info.readable_end && info.disposition.phase == ChunkPhase::Sealed);
      assert(repair.Repair({id, RepairKind::Pages, 0, 1}, receipt).code == Code::kInvalidArgument);
      Check(repair.Repair({id, RepairKind::WholeChunk}, receipt));
      assert(receipt.published && receipt.unique_id != installed);
      installed = receipt.unique_id;
      Check(store.ReclaimRepairObjects());
      PhotonChunkMetaCheckpoint checkpoint(path, fs.disk_id());
      checkpoint.BindJournal(journal, kv);
      Check(checkpoint.Dump(kv, generation + 1));
    } else if (boot == 2) {
      assert(generation);
      auto stale = info.chunk_journal_sn;
      Check(store.Delete(id, ObservedUid(store, id)));
      Check(store.ReclaimDeleted(id));
      assert(store.GetInfo(id, info).code == Code::kNotFound);
      Check(store.Create(id, options));
      Check(store.Seal(id, kytestore::tests::ObservedUid(store, id), 0));
      assert(repair.Quarantine(id, revision, stale).code == Code::kConflict);
    }
  }
}
void RestoreMissingObject(const std::string& path) {
  std::filesystem::create_directory(path);
  PhotonFileChunkFS fs(path);
  Check(fs.Ready());
  PhotonChunkJournal journal(path, fs.disk_id());
  Check(journal.Ready());
  MemoryLocalKV directory;
  RecoveryStats startup;
  uint64_t generation = 0;
  Check(RecoverChunks(path, fs, journal, directory, startup, generation));
  Gate gate(fs);
  LocalChunkStore store(directory, gate);
  store.SetLifecycle(&journal);
  store.SetCooperativeYield([] { photon::thread_usleep(50); });
  constexpr uint64_t id = 101;
  const ChunkCreateProfile options{65536};
  const std::string data(kPayloadBytes + 17, 'v');
  Check(store.Create(id, options));
  Check(store.Append(id, kytestore::tests::ObservedUid(store, id), 0, data));
  Check(store.Seal(id, kytestore::tests::ObservedUid(store, id), 0));
  ChunkState old;
  Check(store.Stat(id, old));
  Check(fs.Delete(old.Object(id)));
  Meta meta;
  meta.topology = {data.size(), 0, ChunkStatus::Sealed, options, {{"peer", 1, KYTESTORE_NO_EC_SHARD, id}}, 1};
  Peer peer;
  peer.descriptor = old.Descriptor();
  peer.descriptor.seal_revision = 1;
  peer.data[0] = data;
  ChunkRepairer repair(store, meta, peer);
  ChunkScrubber scrub(store, directory, &repair);
  assert(scrub.Tick().code == Code::kCorruption);
  ChunkState broken;
  Check(store.ReplicaInfo(id, broken));
  assert(broken.status == ChunkStatus::BrokenNotAvailable);
  Check(scrub.Tick());
  ChunkState installed;
  Check(store.Stat(id, installed));
  assert(installed.status == ChunkStatus::Sealed && installed.unique_id != old.unique_id &&
         scrub.Stats().repair_completed == 1);
  Check(store.ReclaimRepairObjects());
  assert(gate.repair_garbage.empty());
  std::string recovered;
  Check(store.Read(id, 0, data.size(), recovered));
  assert(recovered == data);

  Check(store.Delete(id, ObservedUid(store, id)));
  Check(store.ReclaimDeleted(id));
  const auto next = id + 1;
  Check(store.Create(next, options));
  Check(store.Append(next, kytestore::tests::ObservedUid(store, next), 0, data));
  Check(store.Seal(next, kytestore::tests::ObservedUid(store, next), 0));
  ChunkScrubber cold(store, directory, nullptr);
  Check(cold.Tick());
  Check(cold.Tick());  // Header/footer and data page zero.
  gate.armed = true;
  auto* reading = photon::thread_enable_join(photon::thread_create11([&] { Check(cold.Tick()); }));
  while (!gate.entered) photon::thread_usleep(50);
  bool deleted = false;
  auto* deleting = photon::thread_enable_join(photon::thread_create11([&] {
    Check(store.Delete(next, ObservedUid(store, next)));
    deleted = true;
  }));
  ChunkState current;
  do {
    photon::thread_usleep(50);
    Check(directory.Get(next, current));
  } while (current.status != ChunkStatus::LogicalDeleted);
  assert(deleted && store.ReclaimDeleted(next).code == Code::kBusy);  // The pinned scrub IO still owns its object.
  gate.release = true;
  photon::thread_join(reading);
  photon::thread_join(deleting);
  assert(deleted && !cold.Stats().defects);
}

void InPlaceRepairEvidence(const std::string& path) {
  std::filesystem::create_directory(path);
  PhotonFileChunkFS fs(path);
  Check(fs.Ready());
  PhotonChunkJournal journal(path, fs.disk_id());
  Check(journal.Ready());
  MemoryLocalKV directory;
  RecoveryStats startup;
  uint64_t generation = 0;
  Check(RecoverChunks(path, fs, journal, directory, startup, generation));
  LocalChunkStore store(directory, fs);
  store.SetLifecycle(&journal);
  constexpr uint64_t id = 108, size = 4 * kPayloadBytes, prefix = kPayloadBytes + 19;
  const ChunkCreateProfile profile{size};
  Meta meta;
  meta.topology = {size, 55, ChunkStatus::Sealed, profile, {{"source", 1, KYTESTORE_NO_EC_SHARD, id}}, 1};
  Peer peer;
  peer.descriptor = {927, size, 55, ChunkStatus::Sealed, profile, size, 1};
  peer.data[0].assign(size, 'a');
  ChunkRepairer repair(store, meta, peer);
  Check(store.Create(id, profile));
  const auto uid = ObservedUid(store, id);
  auto local = peer.data[0].substr(0, prefix);
  local.back() = 'b';
  Check(store.Append(id, uid, 0, local));
  uint64_t eof = 0;
  assert(store.FinalizeSeal(id, uid, {1, size, 55}, eof).code == Code::kSealNeedsRepair);
  KVRecord candidate{id};
  Check(directory.Get(id, candidate.state));
  const auto before = candidate.state.chunk_journal_sn;
  // A donor CRC error says nothing about the local prefix.
  peer.on_read = [](uint16_t, uint16_t, uint64_t) -> Result { return {Code::kCrcFailed, "donor checksum failed"}; };
  assert(repair.RepairInBackground(candidate).code == Code::kCrcFailed);
  Check(directory.Get(id, candidate.state));
  assert(candidate.state.chunk_journal_sn == before && candidate.state.damage->reasons == MissingSuffix);
  peer.on_read = {};
  // Each copy passes its local CRC, but the shared bytes differ.
  assert(repair.RepairInBackground(candidate).code == Code::kCorruption);
  Check(directory.Get(id, candidate.state));
  assert(candidate.state.damage->reasons == (MissingSuffix | UnknownRange) && !candidate.state.damage->count);
  Check(repair.RepairInBackground(candidate));
  Check(store.ReclaimRepairObjects());

  Check(directory.Get(id, candidate.state));
  const auto key = candidate.state.Object(id);
  for (uint64_t index : {0, 1}) {
    Page page;
    Check(fs.ReadPage(key, index, page));
    page[kHeaderBytes] ^= std::byte{1};
    Check(fs.WritePage(key, index, page));
  }
  std::string read;
  assert(store.Read(id, 0, 1, read).code == Code::kCrcFailed);
  Check(directory.Get(id, candidate.state));
  assert(repair.RepairInBackground(candidate).code == Code::kCrcFailed);
  Check(directory.Get(id, candidate.state));
  assert(candidate.state.damage->reasons == PageChecksum && candidate.state.damage->count == 1 &&
         candidate.state.damage->pages[0].first == 0 && candidate.state.damage->pages[0].count == 2);
  // The next page repair must preserve evidence if its preflight finds the object missing.
  Check(fs.Delete(key));
  Check(directory.Get(id, candidate.state));
  assert(repair.RepairInBackground(candidate).code == Code::kChunkBroken);
  Check(directory.Get(id, candidate.state));
  assert(candidate.state.status == ChunkStatus::BrokenNotAvailable &&
         (candidate.state.damage->reasons & StorageFailure));
  Check(repair.RepairInBackground(candidate));
  Check(store.Read(id, 0, size, read));
  assert(read == peer.data[0]);

  const auto short_id = id + 1;
  Check(store.Create(short_id, profile));
  const auto short_uid = ObservedUid(store, short_id);
  Check(store.Append(short_id, short_uid, 0, std::string_view(peer.data[0]).substr(0, kPayloadBytes)));
  assert(store.FinalizeSeal(short_id, short_uid, {1, size, 55}, eof).code == Code::kSealNeedsRepair);
  Check(fs.Delete(short_id));
  meta.topology.sources.front().chunk_id = short_id;
  candidate.id = short_id;
  Check(directory.Get(short_id, candidate.state));
  assert(repair.RepairInBackground(candidate).code == Code::kNotFound);
  Check(directory.Get(short_id, candidate.state));
  assert(candidate.state.status == ChunkStatus::BrokenNotAvailable &&
         candidate.state.damage->reasons == (MissingSuffix | StorageFailure));
  Check(repair.RepairInBackground(candidate));
  Check(store.Read(short_id, 0, size, read));
  assert(read == peer.data[0]);
}
void AuthoritativeTrim(const std::string& path) {
  std::filesystem::create_directory(path);
  PhotonFileChunkFS fs(path);
  Check(fs.Ready());
  PhotonChunkJournal journal(path, fs.disk_id());
  MemoryLocalKV directory;
  RecoveryStats startup;
  uint64_t generation = 0;
  Check(RecoverChunks(path, fs, journal, directory, startup, generation));
  LocalChunkStore store(directory, fs);
  store.SetLifecycle(&journal);
  constexpr uint64_t id = 87, length = 5 * kPayloadBytes;
  const ChunkCreateProfile profile{length};
  Check(store.Create(id, profile));
  const auto uid = ObservedUid(store, id);
  std::string original, read;
  for (unsigned i = 0; i < 5; ++i) {
    std::string page(kPayloadBytes, char('A' + i));
    Check(store.Append(id, uid, original.size(), page));
    original += page;
  }
  Check(store.Seal(id, uid, 11));
  Meta meta;
  meta.topology = {length, 11, ChunkStatus::Sealed, profile, {{"source", 1, KYTESTORE_NO_EC_SHARD, id}}, 1, {{1, 1}}};
  Peer peer;
  peer.descriptor = {22, length, 11, ChunkStatus::Sealed, profile, length, 1};
  peer.data[0] = original;  // Both replicas missed the physical Trim.
  ChunkRepairer repair(store, meta, peer, {1});
  ChunkRepairResult receipt;
  const ChunkRepairRequest page{id, RepairKind::Pages, 2, 1};
  DamagePage(fs, store, id, 2);
  Check(repair.Repair(page, receipt));
  assert(receipt.published && receipt.unique_id == uid);
  Check(store.Read(id, 0, length, read));
  assert(read == original);

  DamagePage(fs, store, id, 2);
  KVRecord candidate{id};
  Check(directory.Get(id, candidate.state));
  meta.failure = Code::kUnavailable;
  const auto opened = peer.opened;
  assert(repair.RepairInBackground(candidate).code == Code::kUnavailable && peer.opened == opened);
  meta.failure = Code::kOk;
  size_t lookups = 0;
  meta.during_resolve = [&] {
    if (++lookups == 2) meta.topology.discarded = {{1, 2}};
  };
  // The damage and initial discard are disjoint. Adding a discard at the
  // same seal revision invalidates the staged whole replacement.
  assert(repair.RepairInBackground(candidate).code == Code::kConflict && lookups == 2);
  assert(repair.Stats()[size_t(RepairKind::WholeChunk)].attempts == 1);
  ChunkState current;
  Check(directory.Get(id, current));
  assert(current.unique_id == uid && current.damage == candidate.state.damage);
  Check(store.ReclaimRepairObjects());
  meta.during_resolve = [&] { ++lookups; };
  assert(repair.Repair(page, receipt).code == Code::kConflict && !receipt.published);
  lookups = 0;
  peer.on_read = [](uint16_t, uint16_t, uint64_t offset) -> Result {
    assert(offset < kPayloadBytes || offset >= 3 * kPayloadBytes);
    return {};
  };
  Check(repair.RepairInBackground(candidate));
  assert(lookups == 2 && repair.Stats()[size_t(RepairKind::WholeChunk)].completed == 1);
  Check(store.Stat(id, current));
  assert(current.unique_id != uid && current.status == ChunkStatus::Sealed && current.length == length);
  Check(store.Read(id, 0, kPayloadBytes, read));
  assert(read == original.substr(0, kPayloadBytes));
  assert(store.Read(id, kPayloadBytes, 1, read).code == Code::kCrcFailed && read.empty());
  assert(store.Read(id, 2 * kPayloadBytes, 1, read).code == Code::kCrcFailed && read.empty());
  Check(store.Read(id, 3 * kPayloadBytes, 2 * kPayloadBytes, read));
  assert(read == original.substr(3 * kPayloadBytes));
  Check(store.ReclaimRepairObjects());

  // A discard wholly inside the trusted prefix also selects whole replacement
  // for an automatic missing-suffix repair.
  const uint64_t short_id = id + 1;
  Check(store.Create(short_id, profile));
  const auto short_uid = ObservedUid(store, short_id);
  Check(store.Append(short_id, short_uid, 0, std::string_view(original).substr(0, 3 * kPayloadBytes)));
  uint64_t observed = 0;
  assert(store.FinalizeSeal(short_id, short_uid, {1, length, 11}, observed).code == Code::kSealNeedsRepair);
  meta.topology.sources.front().chunk_id = short_id;
  candidate.id = short_id;
  Check(directory.Get(short_id, candidate.state));
  Check(repair.RepairInBackground(candidate));
  Check(store.Stat(short_id, current));
  assert(current.unique_id != short_uid && current.length == length && current.status == ChunkStatus::Sealed);
  assert(store.Read(short_id, kPayloadBytes, 1, read).code == Code::kCrcFailed);
  Check(store.Read(short_id, 3 * kPayloadBytes, 2 * kPayloadBytes, read));
  assert(read == original.substr(3 * kPayloadBytes));
}
void SourceReselection(const std::string& path) {
  std::filesystem::create_directory(path);
  PhotonFileChunkFS fs(path);
  Check(fs.Ready());
  PhotonChunkJournal journal(path, fs.disk_id());
  Check(journal.Ready());
  MemoryLocalKV kv;
  Gate gate(fs);
  LocalChunkStore store(kv, gate);
  store.SetLifecycle(&journal);
  store.SetCooperativeYield([] { photon::thread_usleep(1); });
  constexpr size_t size = 6 * kPayloadBytes + 13;
  constexpr auto attempts = ChunkRepairOptions{}.attempts_per_source_set;
  const ChunkCreateProfile mirror{size, false, kytestore::ReplicaType::Replica};
  Meta meta;
  Peer peer;
  ec_repair::Encode(peer.data, size);
  ChunkRepairer repair(store, meta, peer, {2});
  ChunkRepairResult receipt;
  std::string data;
  auto mirrors = [&](uint64_t id) {
    meta.topology = {
        size, 17, ChunkStatus::Sealed, mirror, {{"first", 1, KYTESTORE_NO_EC_SHARD, id, {"node1", "disk1"}}}, 4};
    peer.descriptor = {330, size, 17, ChunkStatus::Sealed, mirror, size, 4};
  };
  // The only known endpoint refuses the connection. A fresh lookup supplies a new donor.
  mirrors(300);
  size_t opens = 0, lookups = 0;
  peer.on_open = [&](const auto& location) -> Result {
    if (location.port != 1) return {};
    ++opens;
    return {Code::kUnavailable, "source offline"};
  };
  meta.during_resolve = [&] {
    if (++lookups == 2) meta.topology.sources.push_back({"second", 2, KYTESTORE_NO_EC_SHARD, 300, {"node2", "disk2"}});
  };
  Check(repair.Repair({300, RepairKind::InstallReplica}, receipt));
  assert(receipt.published && opens == attempts && lookups == 3);
  Check(store.Read(300, 0, size, data));
  assert(data == peer.data[0]);
  mirrors(304);
  opens = lookups = 0;
  meta.during_resolve = [&] {
    if (++lookups == 2) meta.topology.sources.front().port = 9;
  };
  Check(repair.Repair({304, RepairKind::InstallReplica}, receipt));
  assert(receipt.published && opens == attempts && lookups == 3);

  // A target-side readback error identifies no donor. Rotate the source after
  // retrying the full transfer, reusing one unpublished physical generation.
  mirrors(301);
  meta.during_resolve = {};
  meta.topology.sources.push_back({"second", 2, KYTESTORE_NO_EC_SHARD, 301, {"node2", "disk2"}});
  std::vector<uint16_t> opened_ports;
  peer.on_open = [&](const auto& location) -> Result {
    opened_ports.push_back(location.port);
    return {};
  };
  gate.failed_stage_reads = attempts;
  const auto created = gate.staged_creates;
  Check(repair.Repair({301, RepairKind::InstallReplica}, receipt));
  assert(opened_ports.size() == attempts + 1 && std::count(opened_ports.begin(), opened_ports.end(), 1) == attempts &&
         opened_ports.back() == 2 && receipt.published && gate.staged_creates == created + 1);
  Check(store.Read(301, 0, size, data));
  assert(data == peer.data[0]);

  // A changed seal decision during failover must leave the logical ID absent.
  mirrors(302);
  lookups = 0;
  peer.on_open = {};
  peer.fail = true;
  meta.during_resolve = [&] {
    if (++lookups == 2) ++meta.topology.revision;
  };
  assert(repair.Repair({302, RepairKind::InstallReplica}, receipt).code == Code::kConflict && !receipt.published);
  ChunkState missing;
  assert(store.ReplicaInfo(302, missing).code == Code::kNotFound);
  Check(store.ReclaimRepairObjects());

  // Lose the direct shard mirror, then lose a shard in the middle of the first
  // decoding set after some target pages have been written. A duplicate shard
  // cannot fill its place. The independent encoder supplies the expected bytes.
  meta.during_resolve = {};
  peer.fail = false;
  auto ec = mirror;
  ec.replica_type = kytestore::ReplicaType::EcAw;
  ec.ec_shard_index = 2;
  meta.topology = {size, 17, ChunkStatus::Sealed, ec, {}, 4, {{2, 1}}};
  meta.topology.ec = {6, 3, 6 * 65536};
  for (uint16_t shard : {0, 1, 3, 4, 5, 6, 6, 7, 2})
    meta.topology.sources.push_back({"ec", uint16_t(20 + shard), shard, 500 + uint64_t(shard)});
  peer.descriptor.options = ec;
  size_t mirror_failures = 0, shard_failures = 0, spare_reads = 0;
  peer.on_read = [&](uint16_t, uint16_t shard, uint64_t offset) -> Result {
    assert(offset < 2 * kPayloadBytes || offset >= 3 * kPayloadBytes);
    if (offset && shard == 2) {
      ++mirror_failures;
      return {Code::kBusy, "pinned mirror busy"};
    }
    if (offset && shard == 4) {
      ++shard_failures;
      return {Code::kCrcFailed, "bad donor page"};
    }
    if (shard == 7) ++spare_reads;
    return {};
  };
  Check(repair.Repair({303, RepairKind::InstallReplica}, receipt));
  assert(mirror_failures == attempts && shard_failures == attempts && spare_reads && receipt.verified_bytes == size);
  assert(receipt.published && peer.opened == peer.closed);
  Check(store.Read(303, 0, 2 * kPayloadBytes, data));
  assert(data == peer.data[2].substr(0, 2 * kPayloadBytes));
  assert(store.Read(303, 2 * kPayloadBytes, 1, data).code == Code::kCrcFailed && data.empty());
  Check(store.Read(303, 3 * kPayloadBytes, size - 3 * kPayloadBytes, data));
  assert(data == peer.data[2].substr(3 * kPayloadBytes));
  const auto& stats = repair.Stats()[size_t(RepairKind::InstallReplica)];
  assert(stats.source_reselections == 5);
}
int Entry(int argc, char** argv) {
  assert(argc == 2 && photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_LIBAIO) == 0);
  Run(argv[1]);
  SealedRepairLifecycle(std::string(argv[1]) + "/sealed-repair");
  InstallationAndQuarantine(std::string(argv[1]) + "/installation");
  RestoreMissingObject(std::string(argv[1]) + "/missing-object");
  InPlaceRepairEvidence(std::string(argv[1]) + "/in-place-evidence");
  AuthoritativeTrim(std::string(argv[1]) + "/authoritative-trim");
  SourceReselection(std::string(argv[1]) + "/source-reselection");
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::chunk_repair
