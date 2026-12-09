#include "chunkserver/local_chunk.h"

#include <cstdlib>
#include <iostream>
#include <limits>
#include <random>
#include <vector>

#include "protocol/chunk_format.h"
#include "protocol/metadata_format.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/memory_chunk_fs.h"
#include "ut/common/random.h"

namespace kytestore::tests::local_chunk {

using namespace kyte::v2::local;
void Check(bool condition, const char* label) {
  if (!condition) {
    std::cerr << "FAIL: " << label << '\n';
    std::exit(1);
  }
}
using storage_fixture::MemoryFS;

// The page image and metadata survive rebuilding LocalChunkStore. A fault can refuse the
// submission or change a controlled number of pages before returning its completion status.
class CompletionFS final : public MemoryFS {
 public:
  Result WritePages(ChunkObjectKey id, uint64_t start, std::span<const Page> pages, IoTrace* trace,
                    IoDeadline deadline) override {
    if (fault == Code::kOk) return ChunkFS::WritePages(id, start, pages, trace, deadline);
    Result failure{std::exchange(fault, Code::kOk), "injected device response"};
    failure.data_io_not_started = rejected;
    assert(persisted <= pages.size() && (!rejected || !persisted));
    assert(ChunkFS::WritePages(id, start, pages.first(persisted), trace, deadline).ok());
    return failure;
  }
  Code fault = Code::kOk;
  bool rejected = false;
  size_t persisted = 0;
};

class FreezeJournal final : public ChunkLifecycle {
 public:
  Result Persist(uint64_t id, ChunkState& state) override {
    assert(id == 1);
    state.chunk_journal_sn = ++sequence;
    durable = state;
    return {};
  }
  uint64_t sequence = 0;
  ChunkState durable{};
};

static void WriteCompletionAndRestart() {
  const std::string prefix = "old";
  const std::string suffix(kPayloadBytes, 'x');
  for (auto code : {Code::kNoSpace, Code::kIoError}) {
    for (const int written : {-1, 0, 1, 2}) {
      MemoryLocalKV kv;
      CompletionFS fs;
      FreezeJournal journal;
      uint64_t uid = 0;
      const bool retryable = written < 0 || (written == 0 && code == Code::kNoSpace);
      {
        LocalChunkStore store(kv, fs);
        assert(store.Create(1).ok());
        uid = ObservedUid(store, 1);
        assert(store.Append(1, uid, 0, prefix).ok());
        store.SetLifecycle(&journal);
        fs.chunks[1][1] = {};  // Empty physical slot beyond the committed prefix.
        fs.fault = code;
        fs.rejected = written < 0;
        fs.persisted = written > 0 ? static_cast<size_t>(written) : 0;
        const auto failed = store.Append(1, uid, prefix.size(), suffix);
        if (retryable) {
          assert(failed.code == code && failed.data_io_not_started == fs.rejected);
        } else {
          assert(failed.code == Code::kOutcomeUnknown && failed.cause == code);
          assert(store.SyncChunk(1, uid, prefix.size()).code == Code::kOutcomeUnknown);
        }
        std::string seen;
        assert(store.Read(1, 0, prefix.size(), seen).ok() && seen == prefix);
        ChunkState state;
        assert(kv.Get(1, state).ok() && state.unique_id == uid && state.length == prefix.size());
        assert(state.NeedsWriteRecovery() == !retryable);
      }
      if (!retryable) {
        assert(journal.sequence == 1 && journal.durable.NeedsWriteRecovery());
        assert(kv.Put(1, journal.durable).ok());
      }
      LocalChunkStore reopened(kv, fs);
      reopened.SetLifecycle(&journal);
      if (retryable) {
        assert(reopened.Append(1, uid, prefix.size(), suffix).ok());
      } else {
        assert(reopened.Append(1, uid, prefix.size(), suffix).code == Code::kConflict);
        ChunkInfo info;
        const auto frozen = reopened.FreezeChunk(1, uid, {3, 7}, info);
        if (written == 2) {
          assert(frozen.ok() && info.length == prefix.size() + suffix.size());
        } else {
          assert(frozen.code == Code::kOutcomeUnknown);
          ChunkState state;
          assert(kv.Get(1, state).ok() && state.length == prefix.size() && state.NeedsWriteRecovery());
          assert(reopened.FreezeChunk(1, uid, {3, 7}, info).code == Code::kOutcomeUnknown);
          continue;
        }
      }
      std::string recovered;
      assert(reopened.Read(1, 0, prefix.size() + suffix.size(), recovered).ok() && recovered == prefix + suffix);
    }
  }
}

void WriteWatermark() {
  MemoryLocalKV kv;
  MemoryFS fs;
  LocalChunkStore store(kv, fs);
  // With 85 of 100 pages used, exactly one five-page thick Create fits at 90%.
  fs.space = {100, 15, kPageBytes};
  const ChunkCreateProfile thick{3 * kPayloadBytes, true};
  Check(store.AcceptsNewGroups(), "report admission below the disk watermark");
  fs.on_create = [&] {
    Check(!store.AcceptsNewGroups(), "reserved capacity is excluded from placement");
    Check(store.Create(2, thick).code == Code::kBusy, "overlapping thick Create reserves distinct space");
  };
  Check(store.Create(1, thick).ok(), "exactly filling the watermark is permitted");
  fs.space.free_units = 10;
  Check(!store.AcceptsNewGroups(), "full disks remain routed but decline new groups");
  const auto uid = ObservedUid(store, 1);
  Check(store.Create(1, thick).code == Code::kAlreadyExists, "watermark preserves duplicate Create semantics");
  Check(store.Create(2, {kPayloadBytes, false}).code == Code::kNoSpace, "thin header needs capacity");
  auto rejected = store.Append(1, uid, 0, "x");
  Check(rejected.code == Code::kNoSpace && rejected.data_io_not_started, "stop in-place growth at the exact watermark");
  Check(store.Append(1, uid, 0, "").ok(), "empty append at watermark");
  Check(store.Append(1, uid, 1, "x").code == Code::kOffsetMismatch, "watermark preserves offset mismatch");
  Check(store.Append(1, uid ^ 1, 0, "x").code == Code::kConflict, "watermark preserves identity conflict");
  Check(store.GetIoResources().watermark_rejections == 3, "physical and in-flight watermark rejection counters");
  // Lower usage or an online threshold increase admits traffic again without reopening the chunk.
  store.SetStopWritingCapacityRate(100);
  Check(store.AcceptsNewGroups(), "higher watermark restores placement");
  Check(store.Append(1, uid, 0, "x").ok(), "online watermark increase");
  fs.space.free_units = 0;
  Check(store.Append(1, uid, 1, "y").code == Code::kNoSpace, "100 percent still stops writes on a full disk");
  fs.space.free_units = 11;
  store.SetStopWritingCapacityRate(90);
  Check(store.Create(2, {1000 * kPayloadBytes, false}).ok(), "thin virtual capacity is not charged on Create");
  auto thin = ObservedUid(store, 2);
  Check(store.Append(2, thin, 0, std::string(2 * kPayloadBytes, 'a')).code == Code::kNoSpace,
        "reject the whole multi-page request before the first IO");
  Check(store.Append(2, thin, 0, "z").ok(), "admitted growth fits after reclaim");
}
class FailingKV final : public LocalKV {
 public:
  MemoryLocalKV inner;
  bool fail = false;
  Result Get(std::uint64_t id, ChunkState& state) override { return inner.Get(id, state); }
  Result PrepareCreate(uint64_t id) override { return inner.PrepareCreate(id); }
  void CancelCreate(uint64_t id) noexcept override { inner.CancelCreate(id); }
  Result Put(std::uint64_t id, const ChunkState& state) override {
    if (fail) return {Code::kIoError, "injected metadata publication failure"};
    return inner.Put(id, state);
  }
};
void BasicAndRandom() {
  MemoryLocalKV kv;
  MemoryFS fs;
  LocalChunkStore store(kv, fs);
  Check(Crc32c("123456789") == 0xe3069283U, "standard CRC32C vector");
  Check(store.Create(1, {0, false, kytestore::ReplicaType::EcAw, 8}).code == Code::kInvalidArgument,
        "explicit replica profile requires a capacity");
  Check(store.Create(1).ok(), "create");
  Check(store.Create(1).code == Code::kAlreadyExists, "duplicate create");
  Check(store.Append(999, 1, 0, "a").code == Code::kNotFound, "missing chunk");
  std::string expected(2048, 'a');
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, expected).ok(), "first 2KiB tail");
  Check(fs.chunks[1].size() == 1, "tail writes physical file");
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 2048, std::string(2048, 'b')).ok(),
        "second 2KiB append");
  expected.append(2048, 'b');
  ChunkState state;
  Check(store.Stat(1, state).ok() && state.length == 4096, "full page and partial tail");
  Check(fs.chunks[1].size() == 2, "full page plus padded tail page");
  std::string output;
  Check(store.Read(1, 2040, 2056, output).ok() && output == expected.substr(2040), "page-tail read");
  Check(store.Create(900).ok(), "offset mismatch fixture");
  Check(store.Append(900, kytestore::tests::ObservedUid(store, 900), 2048, "x").code == Code::kOffsetMismatch,
        "stale append offset");
  Check(store.Append(900, kytestore::tests::ObservedUid(store, 900), 0, "x").ok(), "matching retry after mismatch");
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 4096, "").ok(), "empty append");
  Check(store.Read(1, 4096, 0, output).ok() && output.empty(), "empty EOF read");
  Check(store.Read(1, 4096, 1, output).code == Code::kReadPastEnd && output.empty(), "past EOF");
  Check(store.Read(1, std::numeric_limits<std::uint64_t>::max(), 8, output).code == Code::kOffsetOverflow,
        "offset overflow rejected");
  std::mt19937 random(42);
  for (unsigned step = 0; step < 200; ++step) {
    std::string input(random() % 9000, '\0');
    FillRandomBytes(input, random);
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), expected.size(), input).ok(), "random append");
    expected += input;
    for (unsigned sample = 0; sample < 5; ++sample) {
      const auto offset = random() % (expected.size() + 1);
      const auto length = std::min<std::size_t>(random() % 10000, expected.size() - offset);
      Check(store.Read(1, offset, length, output).ok() && output == expected.substr(offset, length),
            "random byte read");
    }
  }
  Check(store.Read(1, 0, expected.size(), output).ok() && output == expected, "whole chunk read");
  fs.chunks[1][1][123] ^= std::byte{1};
  output = "must be cleared";
  Check(store.Read(1, 0, 8192, output).code == Code::kCrcFailed && output.empty(),
        "corruption returns no partial output");
  Check(store.Create(2).ok() &&
            store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, std::string(kPayloadBytes, 'x')).ok(),
        "CRC field setup");
  fs.chunks[2][0][0] ^= std::byte{1};
  Check(store.Read(2, 0, 1, output).code == Code::kCrcFailed, "CRC field corruption");
}
void RecomputeCrc(Page& page, uint64_t unique_id, uint64_t index) {
  const auto crc = ChunkFormat::PageCrc(page, 1, unique_id, index);
  for (std::size_t i = 0; i < 4; ++i) page[i] = static_cast<std::byte>((crc >> (8 * i)) & 255);
}
void PageFormat() {
  static_assert(kHeaderBytes == 14 && kPayloadBytes == 4082);
  ChunkState state;
  state.unique_id = 41;
  Page tail{};
  ChunkFormat::EncodePage(1, state.unique_id, 0, 6, 1, tail);
  Check(ChunkFormat::ValidateLogicalPage(tail, 1, state, 0, 3).code == Code::kInvalidPage,
        "writable tail must match the observed extent");
  state.target.revision = 1;
  Check(ChunkFormat::ValidateLogicalPage(tail, 1, state, 0, 3).ok(), "seal can retain a shorter prefix");
  Check(ChunkFormat::ValidateLogicalPage(tail, 1, state, 0, 7).code == Code::kInvalidPage,
        "seal cannot expose bytes beyond the physical payload");
  tail[kHeaderBytes + 4] ^= std::byte{1};
  Check(ChunkFormat::ValidateLogicalPage(tail, 1, state, 0, 3).code == Code::kCrcFailed,
        "bytes past a shortened EOF still participate in physical page CRC");
  for (std::size_t size : std::array<std::size_t, 7>{1, 2048, kPayloadBytes, kPayloadBytes + 1, 4096, 2 * kPayloadBytes,
                                                     2 * kPayloadBytes + 1}) {
    MemoryFS fs;
    LocalChunkStore store(fs, 0);
    Check(store.Create(1).ok(), "boundary create");
    std::string expected(size, 'x'), output;
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, expected).ok(), "boundary append");
    Check(fs.chunks[1].size() == (size + kPayloadBytes - 1) / kPayloadBytes, "page count");
    for (const auto& entry : fs.chunks[1]) {
      const auto used = std::min(kPayloadBytes, size - entry.first * kPayloadBytes);
      const auto& page = entry.second;
      Check(std::to_integer<unsigned>(page[4]) == (used & 255) && std::to_integer<unsigned>(page[5]) == (used >> 8),
            "LE header size");
      for (std::size_t i = kHeaderBytes + used; i < kPageBytes; ++i)
        Check(page[i] == std::byte{0}, "canonical padding");
    }
    Check(store.Read(1, 0, size, output).ok() && output == expected, "boundary read");
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), size, "z").ok(), "boundary append");
    Check(store.Read(1, 0, size + 1, output).ok() && output == expected + "z", "boundary append read");
  }
  for (unsigned mode = 0; mode < 6; ++mode) {
    MemoryFS fs;
    LocalChunkStore store(fs, 0);
    Check(store.Create(1).ok() &&
              store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(4096, 'x')).ok(),
          "header corruption setup");
    Page& page = fs.chunks[1][mode == 4 ? 0 : 1];
    if (mode == 0) page[4] ^= std::byte{1};  // size bit flip, CRC not updated
    if (mode == 1) {
      page[4] = std::byte{0};
      page[5] = std::byte{0};
    }
    if (mode == 2) {
      page[4] = std::byte{255};
      page[5] = std::byte{255};
    }
    if (mode == 3) page[4] = std::byte{5};                                      // valid range, wrong tail size
    if (mode == 4) page[4] = std::byte((kPayloadBytes - 1) & 255);              // short interior page
    if (mode == 5) page[kHeaderBytes + (4096 % kPayloadBytes)] = std::byte{1};  // valid CRC, bad padding
    ChunkState identity;
    Check(store.Stat(1, identity).ok(), "read test identity");
    if (mode != 0) RecomputeCrc(page, identity.unique_id, mode == 4 ? 0 : 1);
    std::string output = "stale";
    Check(store.Read(1, 0, 4096, output).code == (mode == 0 ? Code::kCrcFailed : Code::kInvalidPage) && output.empty(),
          "malformed page refused");
    ChunkState state;
    Check(store.Stat(1, state).code == Code::kChunkBroken, "malformed page fenced");
  }
}
void WriteSequenceReservation() {
  class ReservationFS final : public ChunkFS {
   public:
    explicit ReservationFS(uint64_t boot_ns) : ChunkFS(boot_ns) {}
    using ChunkFS::StartWriteSequence;
    uint64_t persisted = 0, attempts = 0;
    bool fail = true;
    Result PersistWriteSeqLimit(uint64_t upper) override {
      persisted = upper;
      ++attempts;
      return fail ? Result{Code::kIoError, "injected barrier failure"} : Result{};
    }
    Result Create(ChunkObjectKey, ChunkCreateProfile, uint64_t) override { return {}; }
    Result ReadPage(ChunkObjectKey, uint64_t, Page&, IoTrace*) override { return {}; }
    Result WritePage(ChunkObjectKey, uint64_t, const Page&, IoTrace*) override { return {}; }
  };
  constexpr auto range = ChunkStoreOptions::kWriteSeqReservationSize;
  constexpr uint64_t boot = 3 * range + 123;
  uint64_t sn = 0;
  ReservationFS fresh(boot);
  Check(fresh.StartWriteSequence(10).code == Code::kIoError && fresh.persisted == boot + range - 1,
        "clock ahead of disk reserves from boot");
  Check(fresh.NextWriteSeqSn(sn).code == Code::kIoError && !sn, "failed clock-seeded reservation cannot issue");
  fresh.fail = false;
  Check(fresh.NextWriteSeqSn(sn).ok() && sn == boot, "first Append uses boot timestamp");
  const auto durable_writes = fresh.attempts;
  Check(fresh.NextWriteSeqSn(sn).ok() && sn == boot + 1 && fresh.attempts == durable_writes,
        "in-range Append increments without a durability operation");

  // Abandon the rest of the range and remount with a wall clock behind it.
  ReservationFS restarted(1);
  restarted.fail = false;
  Check(restarted.StartWriteSequence(fresh.persisted).ok() && restarted.persisted == fresh.persisted + range,
        "remount skips entire previous reservation");
  Check(restarted.NextWriteSeqSn(sn).ok() && sn == fresh.persisted + 1, "clock rollback cannot reuse a sequence");
  ReservationFS no_clock(0);
  no_clock.fail = false;
  Check(no_clock.StartWriteSequence(0).ok() && no_clock.NextWriteSeqSn(sn).ok() && sn == 1,
        "unavailable wall clock still starts with a valid sequence");

  ReservationFS latest(UINT64_MAX);
  latest.fail = false;
  Check(latest.StartWriteSequence(0).ok() && latest.persisted == UINT64_MAX && latest.NextWriteSeqSn(sn).ok() &&
            sn == UINT64_MAX,
        "saturating boot seed issues final sequence exactly once");
  Check(latest.NextWriteSeqSn(sn).code == Code::kNoSpace && latest.attempts == 1, "maximum boot seed cannot wrap");
  ReservationFS exhausted(1);
  Check(exhausted.StartWriteSequence(UINT64_MAX).code == Code::kNoSpace && !exhausted.attempts,
        "exhausted disk cannot publish another range");

  // Last representable interval and ambiguous persistence failure.
  ReservationFS fs(boot);
  sn = 0;
  Check(fs.StartWriteSequence(UINT64_MAX - 2).code == Code::kIoError && fs.persisted == UINT64_MAX,
        "failed range reservation");
  Check(fs.NextWriteSeqSn(sn).code == Code::kIoError && !sn, "unconfirmed range is unusable");
  fs.fail = false;
  Check(fs.NextWriteSeqSn(sn).ok() && sn == UINT64_MAX - 1, "reservation can retry before issuing SNs");
  const auto attempts = fs.attempts;
  Check(fs.NextWriteSeqSn(sn).ok() && sn == UINT64_MAX && fs.attempts == attempts, "common path uses reserved range");
  Check(fs.NextWriteSeqSn(sn).code == Code::kNoSpace && fs.attempts == attempts, "SN exhaustion never wraps");
}
void PageWriteSequence() {
  MemoryFS fs;
  LocalChunkStore store(fs, 0);
  Check(store.Create(1).ok(), "write sequence fixture");
  const auto length = 3 * kPayloadBytes + 2;
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(length, 'a')).ok(),
        "append across IO batches");
  auto& pages = fs.chunks.at(1);
  auto seq = [&](size_t index) { return ChunkFormat::WriteSeqSn(pages.at(index)); };
  const auto written = seq(0);
  Check(written == kytestore::SystemUtil::ProcessStartUnixNanos(), "first Append uses process startup seed");
  for (size_t i = 1; i < 4; ++i) Check(seq(i) == written, "same Append SN across IO batches");

  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), length, "b").ok() && seq(3) == written + 1 &&
            seq(2) == written,
        "partial tail receives next Append SN");
  pages.at(0)[kPageWriteSeqOffset + 7] ^= std::byte{1};
  std::string output;
  Check(store.Read(1, 0, 1, output).code == Code::kCrcFailed && output.empty(), "write sequence corruption fails CRC");

  for (size_t suffix : {size_t{17}, kPayloadBytes}) {
    const uint64_t id = 100 + suffix;
    Check(store.Create(id).ok(), "create sequence regression fixture");
    Check(store.Append(id, kytestore::tests::ObservedUid(store, id), 0, std::string(kPayloadBytes + suffix, 'y')).ok(),
          "two valid pages");
    ChunkState state;
    Check(store.Stat(id, state).ok(), "recover fixture identity");
    auto& second = fs.chunks.at(id).at(1);
    ChunkFormat::EncodePage(id, state.unique_id, 1, suffix, ChunkFormat::WriteSeqSn(second) - 1, second);
    Check(store.Read(id, 0, kPayloadBytes + suffix, output).code == Code::kInvalidPage && output.empty(),
          "read detected CRC-valid sequence regression");
    ChunkInfo info;
    Check(store.GetInfo(id, info).ok() && info.Status() == KYTESTORE_CHUNK_BROKEN_READONLY &&
              info.length == kPayloadBytes + suffix && info.readable_end == kPayloadBytes,
          "regression preserves EOF and bounds the readable prefix");
    Check(store.Read(id, 0, kPayloadBytes, output).ok() && output == std::string(kPayloadBytes, 'y'),
          "verified prefix still readable");
    const auto outside = store.Read(id, kPayloadBytes, 1, output);
    Check(outside.code == Code::kReadPastEnd &&
              outside.message.find("readable_end=" + std::to_string(kPayloadBytes)) != std::string::npos &&
              outside.message.find("observed_eof=" + std::to_string(kPayloadBytes + suffix)) != std::string::npos,
          "stale suffix reports both bounds");
  }
}
void Failures() {
  FailingKV kv;
  MemoryFS fs;
  LocalChunkStore store(kv, fs, 20000, 0);  // Exercise uncertain-tail reads from disk.
  Check(store.Create(1).ok(), "create failure test");
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, "old").ok(), "initial committed tail");
  ChunkState state;
  Check(store.Stat(1, state).ok(), "published tail identity");
  ChunkFormat::EncodePage(1, state.unique_id, 0, 3, 1234567, fs.chunks.at(1).at(0));
  fs.fail_after_writes = 1;
  const auto partial = store.Append(1, kytestore::tests::ObservedUid(store, 1), 3, std::string(9000, 'z'));
  Check(partial.code == Code::kOutcomeUnknown && partial.cause == Code::kIoError,
        "second write failure preserves device cause");
  Check(store.Stat(1, state).ok() && state.NeedsWriteRecovery() && state.length == 3,
        "uncertain write holds published length");
  std::string output = "stale";
  Check(store.Read(1, 0, 3, output).ok() && output == "old", "old tail survives a partial append");
  Check(store.Read(1, 3, 1, output).code == Code::kReadPastEnd && output.empty(), "uncertain extension hidden");
  fs.chunks[1][0][kHeaderBytes] ^= std::byte{1};
  Check(store.Read(1, 0, 3, output).code == Code::kCrcFailed && output.empty(), "torn old prefix cannot pass");
  Check(store.Read(1, 0, 3, output).code == Code::kCrcFailed && output.empty(),
        "damaged tail remains probeable after isolation");
  fs.fail_after_writes = -1;
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 3, "retry").code == Code::kChunkBroken,
        "proven tail damage fences writes");
  Check(store.Create(2).ok(), "create metadata failure test");
  Check(store.Create(3).ok(), "create bounds test");
  kv.fail = true;
  const auto lost_publication = store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, "data");
  Check(lost_publication.code == Code::kOutcomeUnknown && lost_publication.cause == Code::kIoError,
        "data written before metadata publication failed");
  Check(fs.chunks[2].size() == 1, "data IO precedes volatile length update");
  kv.fail = false;
  Check(store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, "retry").code == Code::kChunkBroken,
        "failed state update fences chunk");
  Check(store.Create(4).ok(), "failure does not stop unrelated chunk");
  auto& healthy = store;
  Check(healthy.Create(5, {20000, false}).ok(), "create with a write threshold");
  Check(healthy.Append(5, kytestore::tests::ObservedUid(healthy, 5), 0, std::string(20001, 'x')).ok(),
        "one request can cross capacity");
  Check(healthy.Append(5, kytestore::tests::ObservedUid(healthy, 5), 20001, "x").code == Code::kChunkCapacityExceeded,
        "crossed chunk cannot grow again");
  Check(healthy.Append(3, kytestore::tests::ObservedUid(healthy, 3), 0, std::string(kPayloadBytes, 'x')).ok(),
        "full page");
  fs.fail_reads = true;
  Check(healthy.Read(3, 0, 1, output).code == Code::kIoError && output.empty(), "read IO failure");
  fs.fail_reads = false;
  Check(healthy.Read(3, 0, 1, output).ok() && output == "x", "read succeeds after transient IO error");
}
void CacheAndRestart() {
  MemoryFS fs;
  LocalChunkStore store(fs, kPageBytes);
  Check(store.Create(1).ok() && store.Create(2).ok(), "cache create");
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, "abc").ok(), "cache first append");
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 3, "def").ok() && fs.read_count == 0,
        "hot tail avoids read");
  Check(store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, "other").ok(), "cache evict");
  Check(store.CachedTailBytes() == kPageBytes, "bounded cache");
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 6, "ghi").ok() && fs.read_count == 1,
        "evicted tail reload");
  std::string output;
  LocalChunkStore restarted(fs, 0);
  Check(restarted.Read(1, 0, 9, output).code == Code::kNotFound, "restart has no recovered length");
  Check(restarted.Append(1, 1, 9, "j").code == Code::kNotFound, "restart cannot append unknown file");
  Check(restarted.Create(1).code == Code::kAlreadyExists, "restart preserves existing file");
  Check(restarted.CachedTailBytes() == 0, "cache disabled");
  Check(store.Append(2, kytestore::tests::ObservedUid(store, 2), 5, "evict").ok(), "evict first tail");
  fs.chunks[1][0][4000] ^= std::byte{1};
  Check(store.Read(1, 0, 1, output).code == Code::kCrcFailed, "padding CRC checked after eviction");
  Check(store.Read(2, 0, 10, output).ok() && output == "otherevict", "unrelated chunk remains usable");
  LocalChunkStore after_bad(fs, 0);
  Check(after_bad.Read(1, 0, 1, output).code == Code::kNotFound, "no persisted quarantine or recovery");
}
void HotTailCopyCounts() {
  MemoryFS fs;
  LocalChunkStore store(fs, kPageBytes);
  Check(store.Create(1).ok(), "create tail copy fixture");
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(4096, 'a')).ok(), "seed partial tail");
  ChunkBuffer input;
  Check(store.PrepareBuffer(4096, 4096, input).ok(), "prepare second write");
  for (size_t i = 0; i < input.page_count; ++i) {
    auto payload = input.Payload(i);
    std::fill_n(const_cast<char*>(payload.data()), payload.size(), 'b');
  }
  IoOperationMetrics io;
  IoTrace trace(&io, false);
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), input, &trace).ok(), "append to hot tail");
  Check(io.counters[size_t(IoCounter::PageCopyBytes)] == 4096 % kPayloadBytes &&
            io.counters[size_t(IoCounter::TailCacheFillBytes)] == kHeaderBytes + 8192 % kPayloadBytes &&
            fs.read_count == 0,
        "copy only the old prefix and live new tail");
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 8192, std::string(3 * kPayloadBytes + 1 - 8192, 'c'))
            .ok(),
        "replace cached tail with a shorter one");
  ChunkBuffer out;
  IoOperationMetrics read_metrics;
  IoTrace tail_trace(&read_metrics, false);
  Check(store.Read(1, 3 * kPayloadBytes, 1, out, &tail_trace).ok(), "read shorter cached tail");
  Check(out.read_tail && out.blocks.empty() && !read_metrics.counters[size_t(IoCounter::PageCopyBytes)],
        "a cached tail-only reply borrows the immutable page");
  ChunkState state;
  Check(store.Stat(1, state).ok(), "get chunk identity");
  Check(out.At(0) == fs.chunks.at(1).at(3) && ChunkFormat::ValidatePage(out.At(0), 1, state.unique_id, 3, 1).ok(),
        "reused tail has canonical zero padding and valid CRC");
  const Page held = out.At(0);
  Check(store.Append(1, state.unique_id, state.length, "x").ok() && out.At(0) == held,
        "an outstanding reply survives copy-on-write and cache eviction");
}
class DiscardedReadTest {
 public:
  static void Run() {
    MemoryFS fs;
    LocalChunkStore store(fs, 0);
    std::string output;
    Check(store.Create(7).ok(), "resource pressure setup");
    fs.write_busy = true;
    Check(store.Append(7, ObservedUid(store, 7), 0, "x").code == Code::kBusy, "no-effect write backpressure");
    ChunkState state;
    Check(store.Stat(7, state).ok() && state.length == 0, "Busy must not fence");
    fs.write_busy = false;
    Check(store.Append(7, kytestore::tests::ObservedUid(store, 7), 0, std::string(2 * kPayloadBytes, 'z')).ok(),
          "append after pressure");
    fs.read_busy = true;
    Check(store.Read(7, 0, 1, output).code == Code::kBusy, "read backpressure");
    fs.read_busy = false;
    Check(store.Stat(7, state).ok(), "read Busy must not fence");
    fs.chunks[7][0].fill(std::byte{0});
    auto result = store.Read(7, 0, 1, output);
    Check(result.code == Code::kCrcFailed && output.empty(), "unexpected zero inside writable data");
    Check(store.Stat(7, state).code == Code::kChunkBroken, "known writable range is fenced");
    Check(store.Create(8).ok() && store.Append(8, kytestore::tests::ObservedUid(store, 8), 0, "old").ok(),
          "partial batch setup");
    fs.busy_page = 1;
    Check(store.Append(8, kytestore::tests::ObservedUid(store, 8), 3, std::string(kPayloadBytes, 'x')).code ==
              Code::kOutcomeUnknown,
          "second page refused after first page completed");
    Check(store.Read(8, 0, 3, output).ok() && output == "old", "verified old tail survives partial batch refusal");
    Check(store.Append(8, kytestore::tests::ObservedUid(store, 8), 3, "z").code == Code::kConflict,
          "partial batch cannot be blindly retried");
  }
};
void DamageEvidence() {
  ChunkState state{10 * kPayloadBytes, ChunkStatus::BrokenReadOnly};
  state.unique_id = 13;
  state.options.capacity = 128ULL << 20;
  state.target = {7, state.length, 121};
  for (auto page : {4, 2, 3, 8}) state.RecordDamage(PageChecksum, page);
  Check(state.damage->count == 2 && state.damage->pages[0] == DamageInfo::Range{2, 3}, "adjacent damage ranges merge");
  Check(!state.RecordDamage(PageChecksum, 3), "repeated observation leaves evidence unchanged");
  auto snapshot = state;
  state.RecordDamage(PageChecksum, 9);
  Check(snapshot.damage->pages[1].count == 1 && state.damage->pages[1].count == 2, "snapshot retains previous ranges");
  state.options.creation_tag = 0xfedcba9876543210ULL;
  ChunkMetaCheckpointFormat::Record wire{};
  KVRecord decoded;
  ChunkMetaCheckpointFormat::EncodeRecord(wire.data(), 3, state.JournaledState());
  Check(ChunkMetaCheckpointFormat::DecodeRecord(wire, decoded) && decoded.state.target == state.target &&
            decoded.state.options.creation_tag == state.options.creation_tag && *decoded.state.damage == *state.damage,
        "checkpoint carries immutable seal and damage evidence");
  for (uint64_t i = 11; i < 32; i += 2) state.RecordDamage(PageChecksum, i);
  Check((state.damage->reasons & UnknownRange) && !state.damage->count, "fragmentation falls back to whole repair");
}
static void VerifyIdentityBeforeRead() {
  class Disk final : public MemoryFS {
   public:
    Result InspectChunk(uint64_t id, ChunkState& observed, RecoveryStats&, bool& retry, ChunkInspection) override {
      ++inspections;
      retry = false;
      return inspect(id, observed);
    }
    unsigned inspections = 0;
    std::function<Result(uint64_t, ChunkState&)> inspect;
  };
  enum class Change { Healthy, Retry, Replacement, Shorter, Broken };
  for (const auto change : {Change::Healthy, Change::Retry, Change::Replacement, Change::Shorter, Change::Broken}) {
    MemoryLocalKV kv;
    Disk disk;
    LocalChunkStore store(kv, disk);
    assert(store.Create(81).ok());
    ChunkState original;
    assert(store.Stat(81, original).ok());
    assert(store.Append(81, original.unique_id, 0, "snapshot").ok() && kv.Get(81, original).ok());
    original.verify_read_identity = true;
    assert(kv.Put(81, original).ok());
    disk.inspect = [&](uint64_t id, ChunkState& inspected) -> Result {
      assert(id == 81 && inspected.unique_id == original.unique_id);
      if (change == Change::Retry && disk.inspections == 1) return {Code::kBusy, "disk inspecting"};
      if (change == Change::Broken) inspected.SetStatus(ChunkStatus::BrokenNotAvailable);
      if (change == Change::Replacement || change == Change::Shorter) {
        auto replacement = original;
        if (change == Change::Replacement)
          ++replacement.unique_id;
        else
          replacement.length = 2;
        assert(kv.Put(id, replacement).ok());
      }
      return {};
    };
    std::string bytes = "old";
    auto read = store.Read(81, 0, 8, bytes);
    if (change == Change::Retry) {
      assert(read.code == Code::kBusy && bytes.empty());
      assert(kv.Get(81, original).ok() && original.verify_read_identity);
      read = store.Read(81, 0, 8, bytes);
    }
    if (change == Change::Healthy || change == Change::Retry) {
      assert(read.ok() && bytes == "snapshot");
      auto verified = disk.inspections;
      assert(kv.Get(81, original).ok() && !original.verify_read_identity);
      assert(store.Read(81, 2, 3, bytes).ok() && bytes == "aps" && disk.inspections == verified);
    } else {
      const auto wanted = change == Change::Broken        ? Code::kChunkBroken
                          : change == Change::Replacement ? Code::kConflict
                                                          : Code::kReadPastEnd;
      assert(read.code == wanted && bytes.empty());
    }
  }
}
int Entry(int, char**) {
  VerifyIdentityBeforeRead();
  WriteCompletionAndRestart();
  WriteWatermark();
  DamageEvidence();
  DiscardedReadTest::Run();
  BasicAndRandom();
  PageFormat();
  WriteSequenceReservation();
  PageWriteSequence();
  Failures();
  CacheAndRestart();
  HotTailCopyCounts();
  std::cout << "PASS local chunk: CRC32C, file tails, 1000 random reads, fail-stop, LRU/restart refusal\n";
  return 0;
}
}  // namespace kytestore::tests::local_chunk
