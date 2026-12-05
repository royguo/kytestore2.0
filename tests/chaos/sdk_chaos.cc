#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <iostream>
#include <mutex>
#include <numeric>

#include "blob_chaos.h"
#include "metaserver/arguments.h"
#include "protocol/chunk_rpc.h"
#include "protocol/control_listener.h"
#include "protocol/meta_catalog.h"
#include "protocol/meta_io.h"
#include "protocol/root_rpc.h"

namespace kytestore::chaos {
using Catalog = kyte::protocol::MetaCatalogWire;
using MapWire = kyte::protocol::MetaIoWire;
using Root = kyte::root::RootWire;
using Socket = kyte::protocol::ControlSocket;
using Deadline = kyte::v2::local::IoDeadline;

enum class Fault {
  Discovery,
  CreateReply,
  MapReply,
  ReadCrc,
  AllReadCrc,
  HandleBudget,
  AppendReply,
  CrcAndBusy,
  SlowDisk,
  PendingRemoval,
  NamePage,
  SyncReply,
  MultiReadCrc,
  MultiReadNewMap,
  LateWriteReceipt,
  PartialWriteReceipt,
  RejectedWrite,
  DiskRetryStorm,
  CorruptWriteReceipt,
  MixedWriteRejection,
  ResizeReplyLost
};
constexpr std::array kFaultNames{
    "drop_discovery",           "drop_create_ack",         "drop_read_map",         "bad_replica_crc",
    "all_replica_crc",          "handle_budget",           "drop_append_ack",       "crc_and_busy",
    "slow_disk_isolation",      "pending_removal",         "invalid_name_page",     "drop_sync_ack",
    "multipread_range_crc",     "multipread_new_map",      "late_write_receipt",    "partial_write_receipt",
    "definite_write_rejection", "single_disk_retry_storm", "corrupt_write_receipt", "partial_write_rejection",
    "drop_resize_ack"};

// Script only the peer responses used by the SDK. No service or database runs in this suite.
class Peers {
 public:
  Peers(Fault fault, uint64_t seed) : fault_(fault), data_(Payload(seed, 8192)) {
    for (size_t i = 0; i < disks_.size(); ++i)
      Require(disks_[i].Start("127.0.0.1", 0, 4, [this, i](int fd, unsigned) { Disk(fd, i); }).ok(), "start mock disk");
    Require(meta_.Start("127.0.0.1", 0, 1, [this](int fd, unsigned) { Meta(fd); }).ok(), "start mock MS");
    Require(root_.Start("127.0.0.1", 0, 1, [this](int fd, unsigned) { Discover(fd); }).ok(), "start mock RS");
  }

  void Trial(uint64_t seed) {
    Sdk sdk;
    auto addr = "127.0.0.1:" + std::to_string(root_.port());
    if (fault_ == Fault::SlowDisk) {
      SlowDiskTrial(addr, 2);
      SlowDiskTrial(addr, 1);
      return;
    }
    SdkOptions options{addr, 700, 150, 100};
    if (fault_ == Fault::HandleBudget) options.max_memory_bytes = 256U << 10;
    if (fault_ == Fault::PendingRemoval) options.request_timeout_ms = 250;
    if (fault_ == Fault::DiskRetryStorm) options.read_source_cooldown_ms = kStormCooldownMs;
    Check(sdk.Initialize(options), "initialize");
    BlobId id{};
    auto status = sdk.CreateBlob({65536, ReplicaType::Replica, "seeded", {}, 2}, id);
    if (fault_ == Fault::Discovery || fault_ == Fault::CreateReply) {
      if (fault_ == Fault::CreateReply) {
        Require(status.code == KYTESTORE_OUTCOME_UNKNOWN && !id.low && !id.high,
                "lost create ACK reported definite outcome");
      } else {
        Require(
            (status.code == KYTESTORE_UNAVAILABLE || status.code == KYTESTORE_DEADLINE_EXCEEDED) && !id.high && !id.low,
            "discovery outage exposed a created ID");
      }
      enabled_ = false;
      // A fresh caller can distinguish a discovery failure from a lost creation receipt.
      Sdk fresh;
      Check(fresh.Initialize({addr}), "fresh SDK");
      if (fault_ == Fault::Discovery)
        Check(fresh.CreateBlob({65536, ReplicaType::Replica, "seeded", {}, 2}, id), "create after recovery");
      Check(fresh.LookupBlobId("seeded", id), "lookup after acknowledgement loss");
      Require(id.high == kId.high && id.low == kId.low && !operation_changed_, "create replay changed identity");
    } else {
      Check(status, "create");
      Require(id.high == kId.high && id.low == kId.low, "wrong blob ID");
      if (fault_ == Fault::AppendReply)
        WriteWithoutReceipt(sdk, id);
      else if (fault_ == Fault::DiskRetryStorm)
        DiskRetryStorm(sdk);
      else if (fault_ == Fault::LateWriteReceipt || fault_ == Fault::PartialWriteReceipt ||
               fault_ == Fault::RejectedWrite || fault_ == Fault::CorruptWriteReceipt ||
               fault_ == Fault::MixedWriteRejection)
        WriteReceiptTrial(sdk, id);
      else if (fault_ == Fault::SyncReply) {
        BlobHandle writer;
        Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer), "open barrier writer");
        uint64_t end = 17;
        Require(writer.Sync(end).code == KYTESTORE_OUTCOME_UNKNOWN && !end, "missing MS receipt published a barrier");
        enabled_ = false;
        Check(writer.Sync(end), "replay barrier");
        Require(!end && !operation_changed_, "Sync replay changed the publication");
        BlobAppendResult appended{};
        Check(writer.Append(data_, appended), "append on published writer");
        Check(writer.Close(), "finish Close with silent Seal targets");
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (notified_ != 3 && std::chrono::steady_clock::now() < until) std::this_thread::yield();
        Require(notified_ == 3 && !operation_changed_, "SDK did not send the committed decision once to both disks");
      } else if (fault_ == Fault::ResizeReplyLost) {
        BlobHandle writer;
        Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer), "open resize writer");
        BlobAppendResult result{};
        Check(writer.Append(data_, result), "append before resize");
        Require(sdk.TruncateBlob(id, 5).code == KYTESTORE_OUTCOME_UNKNOWN, "lost cut reply reported certainty");
        Require(!writer.Append("stale", result).ok() && !result.length, "ambiguous cut accepted a write");
        Require(sdk.TruncateBlob(id, 4).code == KYTESTORE_BUSY, "different cut superseded an ambiguous one");
        Require(writer.Close().code == KYTESTORE_OUTCOME_UNKNOWN, "Close acknowledged a missing resize decision");
        enabled_ = false;
        Check(writer.Close(), "resolve original resize on Close");
        Require(!operation_changed_, "receipt replay changed identity, extent or arguments");
      } else if (fault_ == Fault::PendingRemoval) {
        Check(sdk.UnlinkBlob(id, "seeded"), "wait for final unlink decision");
        Check(sdk.RenameBlob(id, "staged", "current", RenameMode::ReplaceExisting), "wait for displaced writer fence");
        const auto late = sdk.DeleteBlob(id);
        Require(late.code == KYTESTORE_OUTCOME_UNKNOWN && late.cause_code == KYTESTORE_DEADLINE_EXCEEDED,
                "unfinished deletion reported a definite outcome");
        Require(removals_ == 3 && !operation_changed_, "pending poll replayed or changed the accepted mutation");
        const auto malformed = sdk.HardLinkBlob(id, "alias");
        Require(malformed.code == KYTESTORE_OUTCOME_UNKNOWN && malformed.cause_code == KYTESTORE_PROTOCOL_ERROR,
                "malformed mutation acknowledgement reported a definite outcome");
      } else if (fault_ == Fault::NamePage) {
        for (int i = 0; i < 4; ++i) {
          BlobNamePage page{{"old"}, true};
          auto s = sdk.ListBlobNames(id, "b", 2, page);
          Require(s.code == KYTESTORE_PROTOCOL_ERROR && page.names.empty() && !page.has_more,
                  "invalid name page returned partial results");
        }
        // Once the corrupt directory peer recovers, resume at the original exclusive cursor.
        // A rejected page must never advance the caller past a live alias.
        BlobNamePage healthy;
        Check(sdk.ListBlobNames(id, "b", 2, healthy), "recover canonical aliases");
        Require(healthy.names == std::vector<std::string>{"c", "d"} && !healthy.has_more,
                "recovered name page skipped or duplicated an alias");
      } else
        ReaderTrial(sdk, id, addr, seed);
    }
    Require(hits_ > 0, "selected fault did not fire");
  }
  unsigned Hits() const { return hits_.load(); }

 private:
  static constexpr BlobId kId{7, 41};
  static constexpr unsigned kStormCallers = 8;
  static constexpr unsigned kHealthyBlob = 3 + kStormCallers;
  static constexpr unsigned kStormCooldownMs = 700;
  ChunkServerTarget Target(size_t i) const {
    return {std::string(32, static_cast<char>('a' + i)), std::string(32, static_cast<char>('0' + i))};
  }

  void WriteWithoutReceipt(Sdk& sdk, BlobId id) {
    BlobHandle writer;
    Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer), "open writer");
    BlobAppendResult out{};
    Completion done;
    Check(writer.AppendAsync(data_, out, done), "queue Append with a lost receipt");
    Require(done.Wait().code == KYTESTORE_OUTCOME_UNKNOWN && !out.length, "lost Append ACK reported a definite range");
    constexpr unsigned retries = 256;
    for (unsigned i = 0; i < retries; ++i)
      Require(writer.Append("next", out).code == KYTESTORE_OUTCOME_UNKNOWN && out.offset == UINT64_MAX,
              "uncertain writer accepted another append");
    std::cerr << "retry_experiment attempts=" << retries << " ms_stat=" << map_reads_
              << " disk_appends=" << append_calls_[0] + append_calls_[1] << '\n';
    Require(map_reads_ == 1, "retries on a terminal writer repeatedly refreshed MS");
    uint64_t end = 21;
    Require(writer.Sync(end).code == KYTESTORE_OUTCOME_UNKNOWN && !end, "Sync certified an unresolved Append");
    for (const auto& count : append_calls_) Require(count.load() == 1, "missing or replayed unit Append");
    Require(hits_ == disks_.size(), "a disk observed unexpected append bytes, offset or UID");

    BlobHandle second;
    Check(sdk.OpenBlob({id.high, id.low + 1}, BlobOpenMode::Append, second), "open a second writer");
    reject_stat_ = true;
    for (unsigned i = 0; i <= retries; ++i)
      Require(second.Append(data_, out).code == KYTESTORE_OUTCOME_UNKNOWN && out.offset == UINT64_MAX,
              "a failed MS refresh hid an unresolved data write");
    Require(map_reads_ == 2, "failed MS refresh was replayed on every application retry");
    reject_stat_ = false;
    std::this_thread::sleep_for(std::chrono::milliseconds(1020));
    for (unsigned i = 0; i < 2; ++i)
      Require(second.Append(data_, out).code == KYTESTORE_OUTCOME_UNKNOWN, "control recovery unfenced a writer");
    Require(map_reads_ == 3 && append_calls_[0] == 2 && append_calls_[1] == 2,
            "control recovery did not refresh once or replayed a payload");
  }

  void DiskRetryStorm(Sdk& sdk) {
    std::array<BlobHandle, kHealthyBlob + 1> writers;
    for (size_t i = 0; i < writers.size(); ++i)
      Check(sdk.OpenBlob({kId.high, kId.low + i}, BlobOpenMode::Append, writers[i]), "open separate writer");
    BlobAppendResult result;
    for (size_t i = 0; i < 3; ++i)
      Require(writers[i].Append(data_, result).code == KYTESTORE_OUTCOME_UNKNOWN && result.offset == UINT64_MAX,
              "missing receipt certified a range");
    constexpr unsigned retries = 256;
    std::array<std::future<void>, kStormCallers> callers;
    for (unsigned j = 0; j < callers.size(); ++j) {
      callers[j] = std::async(std::launch::async, [&, j] {
        BlobAppendResult range;
        for (unsigned i = 0; i < retries / callers.size(); ++i) {
          auto s = writers[3 + j].Append(data_, range);
          Require(s.code == KYTESTORE_UNAVAILABLE && range.offset == UINT64_MAX, "known-offline disk admitted payload");
        }
      });
    }
    for (auto& caller : callers) caller.get();
    Require(append_calls_[0] == 3 && append_calls_[1] == 3 && !disk_probes_,
            "local rejection sent data or probed a cooling disk");
    Require(map_reads_ == kHealthyBlob && !operation_changed_,
            "retry storm amplified MS traffic or sent an unbound inspection hint");
    Check(writers[kHealthyBlob].Append(data_, result), "unrelated single-disk writer during outage");
    Require(result.offset == 0 && result.length == data_.size(), "unrelated writer returned a wrong range");
    // Its first group is full. MS first offers the offline disk, then a healthy private placement.
    Check(writers[kHealthyBlob].Append(data_, result), "rotate around a known-offline private unit");
    Require(result.offset == data_.size() && result.length == data_.size() && replacements_ == 1 && !operation_changed_,
            "rotation failed to replace the exact private candidate");
    // A probe on the still-offline disk loses its reply. No data was issued and the writer remains reusable.
    std::this_thread::sleep_for(std::chrono::milliseconds(kStormCooldownMs + 15));
    auto s = writers[3].Append(data_, result);
    Require(!s.ok() && s.code != KYTESTORE_OUTCOME_UNKNOWN && disk_probes_ == 1 && append_calls_[0] == 5 &&
                append_calls_[1] == 3,
            std::string("unreachable probe result=") + kytestore_status_label(s.code) + " detail=" + s.message +
                " probes=" + std::to_string(disk_probes_) + " payloads=" + std::to_string(append_calls_[0]) + "/" +
                std::to_string(append_calls_[1]));
    enabled_ = false;
    std::this_thread::sleep_for(std::chrono::milliseconds(kStormCooldownMs + 15));
    Check(writers[3].Append(data_, result), "application retry when disk returns");
    Require(result.offset == 0 && result.length == data_.size() && disk_probes_ == 2 && check_hints_ == 1 &&
                append_calls_[0] == 6 && append_calls_[1] == 4,
            "returning disk did not recover exactly once");
    Require(writers[0].Append(data_, result).code == KYTESTORE_OUTCOME_UNKNOWN,
            "disk recovery cleared an unresolved writer");
    std::cerr << "disk_retry_storm local_retries=" << retries << " payloads_during_cooldown=0 probes=" << disk_probes_
              << " ms_checks=" << check_hints_ << " ms_stat=" << map_reads_ << '\n';
  }

  void WriteReceiptTrial(Sdk& sdk, BlobId id) {
    BlobHandle writer;
    Check(sdk.OpenBlob(id, BlobOpenMode::Append, writer), "open writer for receipt decision");
    BlobAppendResult first{}, second{};
    if (fault_ == Fault::RejectedWrite) {
      for (unsigned i = 0; i < 4; ++i) {
        auto rejected = writer.Append(data_, first, 150);
        Require(rejected.code == KYTESTORE_BUSY && first.offset == UINT64_MAX && map_reads_ == 1 && !check_hints_,
                "explicit overload poisoned the writer or repeatedly refreshed MS");
      }
      enabled_ = false;
      Check(writer.Append(data_, second, 150), "explicit application retry");
      Require(second.offset == 0 && second.length == data_.size(), "retry changed offset");
      for (auto& count : append_calls_) Require(count == 5, "unexpected internal retry");
      return;
    }
    Completion a, b;
    Check(writer.AppendAsync(data_, first, a, 150), "submit timed Append");
    if (fault_ == Fault::PartialWriteReceipt)
      Check(writer.AppendAsync("dependent", second, b, 500), "queue dependent Append");
    auto status = a.Wait();
    if (fault_ == Fault::LateWriteReceipt) {
      Require(status.ok() && first.offset == 0 && first.length == data_.size(), "lost a verified late receipt");
    } else if (fault_ == Fault::PartialWriteReceipt) {
      Require(status.code == KYTESTORE_OUTCOME_UNKNOWN && first.offset == UINT64_MAX,
              "a partial set of valid receipts cannot authorize success");
      auto cancelled = b.Wait();
      Require(cancelled.code == KYTESTORE_CANCELLED && cancelled.cause_code == KYTESTORE_OUTCOME_UNKNOWN &&
                  second.offset == UINT64_MAX,
              "dependent append transmitted after a partial write");
      // A FIFO barrier observes completion of the asynchronous read-only refresh.
      uint64_t end = 0;
      Require(writer.Sync(end).code == KYTESTORE_OUTCOME_UNKNOWN && map_reads_ == 1, "unresolved writer not refreshed");
    } else {
      const auto cause = fault_ == Fault::CorruptWriteReceipt ? KYTESTORE_CRC_FAILED : KYTESTORE_BUSY;
      Require(status.code == KYTESTORE_OUTCOME_UNKNOWN && status.cause_code == cause && first.offset == UINT64_MAX,
              "lost integrity or mixed results produced a definite outcome");
      auto retry = writer.Append(data_, second);
      Require(retry.code == status.code && retry.cause_code == cause && second.offset == UINT64_MAX &&
                  map_reads_ == 1 && !check_hints_,
              "caller retry lost the cause or reported a disk outage");
    }
    for (auto& count : append_calls_) Require(count == 1, "issued an extra unit write");
  }

  void SlowDiskTrial(const std::string& addr, uint32_t depth) {
    Sdk sdk;
    SdkOptions opts{addr, 5000, 3000, 100};
    opts.read_timeout_ms = 3000;  // The gate deliberately holds a healthy source while checking the shared depth.
    opts.io_threads = 1;
    opts.max_inflight_rpcs = depth;
    Check(sdk.Initialize(opts), "initialize a bounded network owner");
    const std::string_view expected(data_.data(), 4096);
    std::array<BlobHandle, 5> handles;
    for (size_t i = 0; i < handles.size(); ++i) {
      BlobId blob{kId.high, kId.low + (i == 4)};
      Check(sdk.OpenBlob(blob, BlobOpenMode::ReadOnly, handles[i]), "open isolation reader");
      ReadExactly(handles[i], 0, expected, false);
    }
    {
      std::lock_guard lock(gate_mutex_);
      hold_disk_ = true;
      slow_arrived_ = healthy_arrived_ = false;
    }
    std::array<Completion, 5> done;
    std::array<std::array<char, 4096>, 5> buffers{};
    std::array<size_t, 5> sizes{};
    auto submit = [&](size_t i) {
      Check(handles[i].PReadAsync(0, buffers[i].data(), buffers[i].size(), sizes[i], done[i]), "submit isolation read");
    };
    for (size_t i = 0; i < 4; ++i) submit(i);
    std::unique_lock lock(gate_mutex_);
    const bool slow = gate_.wait_for(lock, std::chrono::seconds(1), [&] { return slow_arrived_; });
    lock.unlock();
    submit(4);
    lock.lock();
    const auto wait = std::chrono::milliseconds(depth == 1 ? 40 : 750);
    const bool healthy = gate_.wait_for(lock, wait, [&] { return healthy_arrived_; });
    lock.unlock();
    if (healthy) Check(done[4].Wait(), "healthy callback while slow disk is held");
    lock.lock();
    hold_disk_ = false;
    lock.unlock();
    gate_.notify_all();
    for (size_t i = 0; i < handles.size(); ++i) {
      if (i != 4 || !healthy) Check(done[i].Wait(), "isolation read completion");
      Require(sizes[i] == expected.size() && std::string_view(buffers[i].data(), sizes[i]) == expected,
              "isolation read bytes changed");
      Check(handles[i].Close(), "close isolation handle");
    }
    std::string metrics;
    Check(sdk.GetMetricsText(metrics), "isolation limits");
    Require(slow && healthy == (depth > 1) && metrics.find("kytestore_sdk_blob_io_threads 1\n") != std::string::npos &&
                metrics.find("kytestore_sdk_blob_inflight_rpcs_peak " + std::to_string(depth) + "\n") !=
                    std::string::npos &&
                metrics.find("kytestore_sdk_blob_inflight_rpcs 0\n") != std::string::npos,
            "network depth or disk isolation");
    ++hits_;
  }
  void ReaderTrial(Sdk& sdk, BlobId id, const std::string& addr, uint64_t seed) {
    BlobHandle h;
    auto status = sdk.OpenBlob(id, BlobOpenMode::ReadOnly, h);
    if (fault_ == Fault::MapReply) {
      Require(!status.ok(), "incomplete map published a handle");
      enabled_ = false;
      Sdk fresh;
      Check(fresh.Initialize({addr}), "reopen SDK");
      Check(fresh.OpenBlob(id, BlobOpenMode::ReadOnly, h), "reopen after map loss");
    } else {
      Check(status, "open reader");
    }
    if (fault_ == Fault::HandleBudget) {
      const auto before = map_reads_.load();
      char byte{};
      size_t got = 1;
      Require(h.PRead(0, &byte, 1, got).code == KYTESTORE_OUT_OF_MEMORY && !got && map_reads_ == before,
              "local connection admission refreshed metadata");
      char second{};
      BlobReadRange ranges[] = {{7, &byte, 1}, {8, &second, 1}};
      auto sparse = h.MultiPRead(ranges, std::size(ranges));
      Require(sparse.code == KYTESTORE_OUT_OF_MEMORY && map_reads_ == before,
              "batch memory admission refreshed metadata");
      for (const auto& r : ranges)
        Require(r.status.code == KYTESTORE_OUT_OF_MEMORY && !r.bytes_read, "batch memory rejection exposed bytes");
      std::vector<BlobHandle> readers;
      for (size_t i = 0; i < 256; ++i) {
        BlobHandle next;
        auto opened = sdk.OpenBlob(id, BlobOpenMode::ReadOnly, next);
        if (!opened.ok()) {
          Require(opened.code == KYTESTORE_OUT_OF_MEMORY && !readers.empty(), "unexpected handle admission failure");
          ++hits_;
          break;
        }
        readers.push_back(std::move(next));
      }
      Require(hits_ != 0, "handle budget did not reject a new handle");
      readers.clear();
      BlobHandle recovered;
      Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, recovered), "released handle budget");
    } else {
      size_t at = seed % 2048, length = 1 + seed % 4096;
      auto expected = std::string_view(data_).substr(at, length);
      const auto before = map_reads_.load();
      if (fault_ == Fault::MultiReadCrc || fault_ == Fault::MultiReadNewMap) {
        const uint64_t first = fault_ == Fault::MultiReadNewMap ? KYTESTORE_BLOB_MAX_CAPACITY_BYTES : 0;
        if (first) ReadExactly(h, first + 9, std::string_view(data_).substr(9, 16), false);
        std::array<std::array<char, 16>, 3> buffers{};
        BlobReadRange ranges[] = {{first + 4112, buffers[0].data(), 16},
                                  {first + 4096, buffers[1].data(), 16},
                                  {first + (fault_ == Fault::MultiReadCrc ? 4080U : 9U), buffers[2].data(), 16}};
        Completion done;
        Check(h.MultiPReadAsync(ranges, std::size(ranges), done), "submit multi-range read");
        const auto result = done.Wait();
        Require(map_reads_ == before + 1, "batch did not share one metadata refresh");
        if (fault_ == Fault::MultiReadCrc) {
          Require(result.code == KYTESTORE_CRC_FAILED && ranges[1].status.code == result.code &&
                      !ranges[1].bytes_read && merged_crc_ == 1,
                  "merged CRC failure was not localized to its bad range");
        } else {
          Check(result, "replacement read map");
        }
        for (size_t i = 0; i < std::size(ranges); ++i) {
          if (fault_ == Fault::MultiReadCrc && i == 1) continue;
          auto expected = data_.substr(ranges[i].offset - first, ranges[i].length);
          if (fault_ == Fault::MultiReadNewMap)
            for (auto& byte : expected) byte ^= 0x55;
          Require(!ranges[i].status.code && ranges[i].bytes_read == expected.size() &&
                      std::string_view(buffers[i].data(), buffers[i].size()) == expected,
                  "healthy range returned unverified bytes or bytes from the previous map");
        }
        if (fault_ == Fault::MultiReadCrc) {
          BlobReadRange mixed[] = {{data_.size() + 1, nullptr, 0}, {4096, buffers[0].data(), 1}};
          for (const auto first : {KYTESTORE_OUT_OF_RANGE, KYTESTORE_CRC_FAILED}) {
            const auto s = h.MultiPRead(mixed, std::size(mixed));
            Require(s.code == first && mixed[0].status.code == first && mixed[1].status.code != first &&
                        !mixed[0].bytes_read && !mixed[1].bytes_read,
                    "batch error ordering changed between EOF validation and physical completion");
            std::swap(mixed[0], mixed[1]);
          }
          Require(map_reads_ == before + 3, "combined EOF and source faults spent multiple refreshes per batch");
        }
      } else if (fault_ == Fault::AllReadCrc) {
        Completion done;
        std::string out(length, '?');
        size_t got = 123;
        Check(h.PReadAsync(at, out.data(), length, got, done), "submit failed-source read");
        auto s = done.Wait();
        Require(s.code == KYTESTORE_CRC_FAILED && got == 0 && map_reads_ == before + 1,
                "exhausted sources lost the CRC error or the single refresh bound");
        publish_last_byte_ = true;
        s = h.PRead(data_.size() - 1, out.data(), 1, got);
        Require(s.code == KYTESTORE_CRC_FAILED && !got && map_reads_ == before + 2,
                "EOF discovery and exhausted sources each spent a refresh on the same PRead");
        enabled_ = false;
        // A fresh SDK has no negative source cache.
        Sdk fresh;
        Check(fresh.Initialize({addr}), "new read SDK");
        BlobHandle clean;
        Check(fresh.OpenBlob(id, BlobOpenMode::ReadOnly, clean), "reopen healthy source");
        ReadExactly(clean, at, expected, false);
        // The catalog publishes this byte. A physical short read must identify its unit, even if a sibling serves it.
        short_end_ = at + 1;
        short_disk_ = -1;
        ReadExactly(clean, at, expected.substr(0, 1), false);
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!check_hints_ && std::chrono::steady_clock::now() < until) std::this_thread::yield();
        Require(check_hints_ == 1 && !operation_changed_, "short published unit was not reported with its identity");
        ReadExactly(clean, at, expected.substr(0, 1), false);
        Require(clean.PRead(data_.size() + 1, out.data(), 1, got).code == KYTESTORE_OUT_OF_RANGE && !got &&
                    check_hints_ == 1,
                "caller overflow or a cooled source produced another inspection");
        short_all_ = true;
        auto exhausted = clean.PRead(at, out.data(), 1, got);
        const bool short_source =
            exhausted.code == KYTESTORE_READ_PAST_END ||
            (exhausted.code == KYTESTORE_UNAVAILABLE && exhausted.cause_code == KYTESTORE_READ_PAST_END);
        Require(short_source && !got, "missing published byte: " + std::string(kytestore_status_label(exhausted.code)) +
                                          " cause=" + kytestore_status_label(exhausted.cause_code) +
                                          " bytes=" + std::to_string(got));
        const auto until_all = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (short_reports_ != 3 && std::chrono::steady_clock::now() < until_all) std::this_thread::yield();
        Require(short_reports_ == 3 && !operation_changed_, "missing replica did not get its own inspection");
      } else if (fault_ == Fault::CrcAndBusy) {
        std::string out(length, '?');
        size_t got = 123;
        auto s = h.PRead(at, out.data(), length, got);
        Require(
            (s.code == KYTESTORE_CRC_FAILED || s.code == KYTESTORE_BUSY) && !got && hits_ >= 2 && map_reads_ == before,
            "admission on a remaining route triggered a map lookup");
      } else {
        ReadExactly(h, at, expected, true);
        ReadExactly(h, at + 1, expected.substr(1), false);
        Require(map_reads_ == before, "readable cached route triggered a map lookup");
      }
    }
    Check(h.Close(), "close");
  }

  void Discover(int fd) {
    Deadline deadline(1'000'000);
    Root::Frame frame;
    Root::Request request;
    if (!Socket::Transfer(fd, frame, false, deadline) || !Root::Decode(frame, request).ok()) return;
    if (request.op == Root::Request::Resolve) {
      for (size_t i = 0; i < disks_.size(); ++i) {
        const auto target = Target(i);
        if (request.report.node_id != target.node_id || request.report.disk_ids[0] != target.disk_id) continue;
        Root::Reply reply{};
        reply.namespace_id = kId.high;
        reply.heartbeat.session = 1;
        reply.endpoint = {"127.0.0.1", disks_[i].port()};
        Root::Encode(reply, frame);
        Socket::Transfer(fd, frame, true, deadline);
        break;
      }
      return;
    }
    if (request.op != Root::Request::Discover) return;
    if (enabled_ && fault_ == Fault::Discovery) {
      ++hits_;
      return;
    }
    Root::Reply reply{};
    reply.count = 1;
    reply.namespace_id = kId.high;
    Root::Encode(reply, frame);
    if (!Socket::Transfer(fd, frame, true, deadline)) return;
    Root::Encode(ChunkServerEndpoint{"127.0.0.1", meta_.port()}, frame);
    Socket::Transfer(fd, frame, true, deadline);
  }

  void Meta(int fd) {
    Deadline deadline(1'000'000);
    Catalog::Frame frame;
    if (!Socket::Transfer(fd, frame, false, deadline)) return;
    if (Catalog::Matches(frame)) {
      Catalog::Request req;
      Catalog::NameBuffer name;
      auto payload = Catalog::NameBody(frame, name);
      if (!Socket::Transfer(fd, payload, false, deadline) || !Catalog::Decode(frame, payload, req).ok()) return;
      Catalog::Reply reply{kId.high, {}, kId};
      if (req.op == Catalog::Op::Create) {
        auto id = std::pair{req.operation_high, req.operation_low};
        if (created_ && operation_ != id) operation_changed_ = true;
        operation_ = id;
        created_ = true;
        if (enabled_ && fault_ == Fault::CreateReply) {
          ++hits_;
          return;
        }
      } else if (!created_)
        reply.status.code = client::Code::kNotFound;
      Catalog::Encode(reply, frame);
      Socket::Transfer(fd, frame, true, deadline);
      return;
    }
    MapWire::Header request;
    std::string body;
    if (!MapWire::Decode(frame, request) || !MapWire::Receive(fd, request, body, deadline)) return;
    if (fault_ == Fault::NamePage || fault_ == Fault::PendingRemoval) {
      NamespaceReply(fd, request, body, deadline);
      return;
    }
    if (request.op != MapWire::Op::OpenRead) {
      WriterReply(fd, request, body, deadline);
      return;
    }
    ++map_reads_;
    if (enabled_ && fault_ == Fault::MapReply) {
      ++hits_;
      kyte::meta::RowWriter reply;
      reply(kyte::meta::Status{}, uint32_t{0});
      MapWire::Encode(request, reply.data, frame);
      if (Socket::Transfer(fd, frame, true, deadline))
        Socket::Transfer(fd, std::span(reply.data).first(reply.data.size() / 2), true, deadline);
      return;
    }
    kyte::meta::BlobReadMap map;
    const auto eof = data_.size() - (fault_ == Fault::AllReadCrc && !publish_last_byte_);
    const uint64_t first = fault_ == Fault::MultiReadNewMap ? KYTESTORE_BLOB_MAX_CAPACITY_BYTES : 0;
    map.info = {kId, 65536, first, first + eof, 1, ReplicaType::Replica, {}, 2};
    const bool replaced = fault_ == Fault::MultiReadNewMap && map_reads_ > 1;
    if (replaced) ++map.info.map_version;
    auto& block = map.blocks.emplace_back();
    block.groups.push_back({first, 1});
    if (fault_ == Fault::MultiReadCrc) block.groups.back().eligible_slots = 1;
    for (size_t i = 0; i < disks_.size(); ++i) {
      block.targets.push_back({Target(i), {"127.0.0.1", disks_[i].port()}});
      block.chunk_ids.push_back(1);
      block.unique_ids.push_back(i + 1 + (replaced ? 10 : 0));
      block.target_indices.push_back(i);
    }
    if (fault_ == Fault::SlowDisk) {
      BlobId id{};
      kyte::meta::RowReader input(body);
      input(id);
      if (id.high != kId.high || id.low < kId.low || id.low > kId.low + 1) return;
      const auto disk = id.low - kId.low;
      map.info.blob = id;
      map.info.replica_count = 1;
      block.targets = {block.targets[disk]};
      block.unique_ids = {disk + 1};
      block.chunk_ids = {1};
      block.target_indices = {0};
    }
    MapWire::SendReadMap(fd, request, map, deadline);
  }

  void NamespaceReply(int fd, const MapWire::Header& h, std::string_view input, const Deadline& deadline) {
    using namespace kyte::meta;
    using Op = MapWire::Op;
    RowWriter reply;
    reply(Status{}, uint32_t{0});
    if (h.op == Op::ListNames) {
      switch (hits_++) {
        case 0:
          reply(BlobNamePage{{"d", "c"}, false});
          break;
        case 1:
          reply(BlobNamePage{{"b"}, false});
          break;
        case 2:
          reply(BlobNamePage{{"c"}, true});
          break;
        case 3:
          reply(uint32_t{KYTESTORE_BLOB_NAME_PAGE_MAX + 1});
          break;
        default:
          reply(BlobNamePage{{"c", "d"}, false});
          break;
      }
    } else if (h.op == Op::HardLink) {
      reply(uint8_t{1});  // A successful HardLink has no result body.
    } else if (h.op == Op::DeleteBlob || h.op == Op::Unlink || h.op == Op::Rename) {
      ++removals_;
      removal_id_ = h.id;
      removal_op_ = h.op;
      if (h.op == Op::Rename) {
        RowReader request(input);
        BlobId source;
        std::string_view from, to;
        RenameMode mode;
        request(source, from, to, mode);
        if (!request.bytes.empty() || source.high != kId.high || source.low != kId.low || from != "staged" ||
            to != "current" || mode != RenameMode::ReplaceExisting)
          operation_changed_ = true;
      }
      reply(Decision<std::monostate>{Pending{1000}});
    } else if (h.op == Op::QueryOperation) {
      OperationQuery q;
      RowReader reader(input);
      reader(q);
      const bool unlink = removal_op_ == Op::Unlink, rename = removal_op_ == Op::Rename;
      const auto method = rename   ? MutationMethod::RenameBlob
                          : unlink ? MutationMethod::UnlinkBlob
                                   : MutationMethod::DeleteBlob;
      const auto args =
          rename ? Arguments::Rename(kId, "staged", "current", RenameMode::ReplaceExisting)
                 : Arguments::Removal(kId, unlink ? std::optional<std::string_view>("seeded") : std::nullopt);
      if (!reader.bytes.empty() || removal_id_ == OperationId{} || q.operation_id != removal_id_ ||
          q.method != method || !q.blob || q.blob->high != kId.high || q.blob->low != kId.low ||
          q.arguments_digest != args.Hash())
        operation_changed_ = true;
      if (++hits_ >= 2 && (unlink || rename))
        reply(OperationState{CompletedOperation{}});
      else
        reply(OperationState{Pending{unlink || rename ? uint64_t{1000} : UINT64_MAX}});
    } else
      return;
    Catalog::Frame frame;
    MapWire::Encode(h, reply.data, frame);
    if (Socket::Transfer(fd, frame, true, deadline)) Socket::Transfer(fd, reply.data, true, deadline);
  }

  kyte::meta::ChunkPlan WritePlan(BlobId blob, kyte::meta::ChunkKey key, bool committed, bool offline = false) const {
    using namespace kyte::meta;
    const bool small = fault_ == Fault::DiskRetryStorm && blob.low == kId.low + kHealthyBlob;
    ChunkPlan plan;
    plan.key = key;
    plan.writer_epoch = 1;
    plan.capacity_bytes = plan.unit_capacity_bytes = small ? data_.size() : 65536;
    plan.blob_start = key.index * plan.capacity_bytes;
    plan.replica_count = small ? 1 : 2;
    for (uint16_t i = 0; i < plan.replica_count; ++i) {
      const unsigned disk = offline ? 1 : i;
      plan.replicas.push_back({i,
                               Target(disk),
                               committed ? disk + 1U : 0U,
                               UnitRole::Replica,
                               i,
                               key.chunk_id,
                               {"127.0.0.1", disks_[disk].port()}});
    }
    return plan;
  }

  void WriterReply(int fd, const MapWire::Header& h, std::string_view input, const Deadline& deadline) {
    using namespace kyte::meta;
    using Op = MapWire::Op;
    RowWriter body;
    body(kyte::meta::Status{}, uint32_t{0});
    if (h.op == Op::Stat && reject_stat_) {
      ++map_reads_;
      body.data.clear();
      body(kyte::meta::Status{KYTESTORE_BUSY, "inspection temporarily busy"}, uint32_t{0});
    } else if (h.op == Op::Session || h.op == Op::Renew) {
      body(SessionLease{kId.high, 1, 1, 60'000'000});
    } else if (h.op == Op::OpenWrite || h.op == Op::CommitChunkGroup || h.op == Op::Stat) {
      BlobId blob{};
      ChunkKey key{};
      RowReader reader(input);
      if (h.op == Op::CommitChunkGroup) {
        CommitChunkGroupRequest request;
        reader(request);
        blob = request.writer.position.owner.blob;
        key = request.candidate;
      } else
        reader(blob);
      if (!key.chunk_id) key = {blob.low - kId.low + 1, 0, 1};
      auto plan = WritePlan(blob, key, h.op != Op::OpenWrite);
      if (h.op == Op::Stat) {
        ++map_reads_;
        BlobState state;
        state.blob = blob;
        state.capacity_bytes = 65536;
        state.replica_count = plan.replica_count;
        state.map_version = 2;
        state.open_tail = OpenTail{std::move(plan)};
        body(state);
      } else if (h.op == Op::OpenWrite) {
        WriteView view;
        view.owner = {blob, 1, 1};
        auto& state = view.view.state;
        state.blob = blob;
        state.capacity_bytes = 65536;
        state.map_version = 1;
        state.replica_count = plan.replica_count;
        view.candidate = PreparedChunkGroup{std::move(plan), {}, 5};
        body(Decision<WriteView>{std::move(view)});
      } else {
        const auto end = plan.blob_start;
        body(CommittedChunkGroup{std::move(plan), end, end, 2 + key.index});
      }
    } else if (h.op == Op::PrepareChunkGroup && fault_ == Fault::DiskRetryStorm) {
      PrepareChunkGroupRequest request;
      RowReader reader(input);
      reader(request);
      const auto blob = request.position.owner.blob;
      const ChunkKey initial{kHealthyBlob + 1, 0, 1}, offline{kHealthyBlob + 2, 1, 1}, spare{kHealthyBlob + 3, 1, 1};
      const bool replace = request.replace_candidate.has_value();
      if (blob.low != kId.low + kHealthyBlob || request.predecessor != initial ||
          (replace && (request.replace_candidate != offline || request.failed_create_slots != 1)))
        operation_changed_ = true;
      if (replace) ++replacements_;
      body(PreparedChunkGroup{WritePlan(blob, replace ? spare : offline, false, !replace), initial, 6});
    } else if (h.op == Op::RequestChunkCheck) {
      ChunkCheckHint hint;
      RowReader reader(input);
      reader(hint);
      if (hint.read_end) {
        if (hint.blob.high != kId.high || hint.blob.low != kId.low || hint.group_id != 1 || hint.unit_id != 1 ||
            hint.slot >= disks_.size() || (!short_all_ && hint.slot != short_disk_) ||
            hint.target != Target(hint.slot) || hint.unique_id != unsigned(hint.slot) + 1 ||
            hint.read_end != short_end_ || !reader.bytes.empty())
          operation_changed_ = true;
        else
          short_reports_.fetch_or(1U << hint.slot);
      } else if (hint.blob.high != kId.high || hint.group_id != hint.blob.low - kId.low + 1 ||
                 hint.unit_id != hint.group_id || hint.slot != 1 || hint.target != Target(1) || hint.unique_id != 2 ||
                 !reader.bytes.empty())
        operation_changed_ = true;
      ++check_hints_;
      body(std::monostate{});
    } else if (h.op == Op::Sync) {
      WriterProgress w;
      uint64_t end;
      RowReader reader(input);
      reader(w, end);
      if (!reader.bytes.empty() || end || !w.tail || w.tail->confirmed_length ||
          (sync_operation_ != OperationId{} && sync_operation_ != h.id))
        operation_changed_ = true;
      sync_operation_ = h.id;
      if (enabled_ && fault_ == Fault::SyncReply) {
        ++hits_;
        return;
      }
      body(Decision<PublishedEnd>{PublishedEnd{end, 2}});
    } else if (h.op == Op::ConfirmSync) {
      WriterPosition position;
      std::optional<ChunkKey> key;
      uint64_t end;
      RowReader reader(input);
      reader(position, key, end);
      if (!reader.bytes.empty() || !key || end || position.owner.blob.high != kId.high || h.id != OperationId{})
        operation_changed_ = true;
      body(PublishedEnd{end, 2});
    } else if (h.op == Op::Truncate && fault_ == Fault::ResizeReplyLost) {
      BlobId blob;
      uint64_t end;
      TailCutAuthority authority;
      RowReader reader(input);
      reader(blob, end, authority);
      const auto* progress = std::get_if<WriterProgress>(&authority);
      if (!reader.bytes.empty() || blob.low != kId.low || end != 5 || !progress || !progress->tail ||
          progress->tail->confirmed_length != data_.size() || h.id == OperationId{} ||
          (resize_operation_ != OperationId{} && resize_operation_ != h.id))
        operation_changed_ = true;
      resize_operation_ = h.id;
      if (enabled_) {
        ++hits_;
        return;
      }
      body(ResizeReply<AdoptedEnd>{AdoptedEnd{end, 3}, {}, {}});
    } else if (h.op == Op::CloseHandle) {
      WriterProgress w;
      RowReader reader(input);
      reader(w);
      if (fault_ == Fault::SyncReply && w.tail && w.tail->confirmed_length == data_.size())
        body(WriterCloseReply{AdoptedEnd{data_.size(), 3}, {{w.tail->key.chunk_id, 42, 2, 1000}}});
      else
        body(WriterCloseReply{Pending{1000}, {}});
    } else if (h.op == Op::EndSession)
      body(std::monostate{});
    else
      return;
    Catalog::Frame frame;
    MapWire::Encode(h, body.data, frame);
    if (Socket::Transfer(fd, frame, true, deadline)) Socket::Transfer(fd, body.data, true, deadline);
  }

  void Disk(int fd, size_t i) {
    using Codec = wire::FrameCodec;
    using Slot = wire::HeaderSlot;
    for (;;) {
      Deadline deadline(2'000'000);
      wire::Header h;
      auto bytes = [](wire::Header& header) {
        return std::span(reinterpret_cast<char*>(header.data()), header.size());
      };
      if (!Socket::Transfer(fd, bytes(h), false, deadline)) return;
      const auto op = Codec::GetOperation(Codec::Decode(h, Slot::OperationOrStatus));
      const auto len = Codec::Decode(h, Slot::Length);
      std::string body;
      bool corrupt = false;
      auto reply = Codec::ResponseHeader(h);
      if (op == wire::Operation::BindTarget) {
        if (len > Codec::kMaxTargetBytes) return;
        body.resize(len);
        if (!Socket::Transfer(fd, body, false, deadline)) return;
        body = Codec::EncodeTarget(Target(i));
      } else if (op == wire::Operation::Seal && fault_ == Fault::SyncReply) {
        if (Codec::Decode(h, Slot::SealMode) != static_cast<unsigned>(wire::SealMode::NotifyBatch) ||
            Codec::Decode(h, Slot::Offset) != kId.high || len != sizeof(wire::DiskSealFields))
          return;
        body.resize(len);
        if (!Socket::Transfer(fd, body, false, deadline)) return;
        const auto seal = Codec::DecodeDiskSeal(body.data());
        if (seal.task != 42 + i || seal.chunk != 1 || seal.uid != i + 1 || seal.revision != 2 || seal.time != 1000 ||
            seal.end != data_.size() || (notified_.fetch_or(1U << i) & (1U << i)))
          operation_changed_ = true;
        if (i) return;  // Drop this connection before performing any physical work.
        continue;       // The other target processes the notification without sending a reply.
      } else if (op == wire::Operation::Create) {
        Codec::Encode(reply, Slot::CreatedUid, i + 1);
      } else if (op == wire::Operation::Info && fault_ == Fault::DiskRetryStorm) {
        ++disk_probes_;
        if (i && enabled_) return;
        client::ChunkInfo info{};
        info.capacity = 65536;
        info.unique_id = i + 1;
        auto fields = Codec::EncodeInfo(info);
        body.assign(reinterpret_cast<const char*>(fields.data()), fields.size());
      } else if (op == wire::Operation::Append) {
        ++append_calls_[i];
        if (len != data_.size() || Codec::Decode(h, Slot::Offset) != 0 || Codec::Decode(h, Slot::UniqueId) != i + 1)
          return;
        body.resize(len);
        if (!Socket::Transfer(fd, body, false, deadline) || body != data_) return;
        ++hits_;
        if (fault_ == Fault::AppendReply || (fault_ == Fault::DiskRetryStorm && i && enabled_)) return;
        if (i && (fault_ == Fault::LateWriteReceipt || fault_ == Fault::PartialWriteReceipt))
          std::this_thread::sleep_for(std::chrono::milliseconds(fault_ == Fault::LateWriteReceipt ? 195 : 375));
        const bool reject = (fault_ == Fault::RejectedWrite && enabled_) || (fault_ == Fault::MixedWriteRejection && i);
        corrupt = fault_ == Fault::CorruptWriteReceipt && i;
        const auto id = Codec::Decode(h, Slot::ChunkId);
        wire::AppendFields fields{};
        const auto target = Target(i);
        Codec::Encode(fields, wire::AppendSlot::Chunk, id);
        Codec::Encode(fields, wire::AppendSlot::UniqueId, i + 1);
        Codec::Encode(fields, wire::AppendSlot::ObservedEof, reject ? 0 : len);
        Codec::Encode(fields, wire::AppendSlot::NodeBytes, target.node_id.size());
        body.assign(reinterpret_cast<const char*>(fields.data()), fields.size());
        body += target.node_id;
        body += target.disk_id;
        Codec::Encode(reply, Slot::ChunkId, body.size());
        Codec::Encode(reply, Slot::Offset, reject ? UINT64_MAX : 0);
        Codec::Encode(reply, Slot::OperationOrStatus, reject ? KYTESTORE_BUSY : KYTESTORE_OK);
      } else if (op == wire::Operation::Read) {
        const auto at = Codec::Decode(h, Slot::Offset);
        const auto uid = Codec::Decode(h, Slot::UniqueId);
        const bool replaced = fault_ == Fault::MultiReadNewMap && map_reads_ > 1 && uid == i + 11;
        if (Codec::Decode(h, Slot::ChunkId) != 1 || (uid != i + 1 && !replaced) || at > data_.size() ||
            len > data_.size() - at)
          return;
        if (fault_ == Fault::SlowDisk) {
          std::unique_lock lock(gate_mutex_);
          if (hold_disk_) {
            (i ? healthy_arrived_ : slow_arrived_) = true;
            gate_.notify_all();
            if (!i && !gate_.wait_for(lock, std::chrono::seconds(2), [&] { return !hold_disk_; })) return;
          }
        }
        body = data_.substr(at, len);
        // Corrupt the first selected replica regardless of the SDK's affinity seed.
        int unset = -1;
        if (fault_ == Fault::ReadCrc) bad_disk_.compare_exchange_strong(unset, static_cast<int>(i));
        int no_short = -1;
        if (short_end_ && at + len == short_end_) short_disk_.compare_exchange_strong(no_short, static_cast<int>(i));
        if (short_end_ && (short_all_ || short_disk_ == static_cast<int>(i))) {
          Codec::Encode(reply, Slot::OperationOrStatus, KYTESTORE_READ_PAST_END);
          body.clear();
        } else if (fault_ == Fault::MultiReadCrc && at <= 4096 && 4096 < at + len) {
          ++hits_;
          if (at == 4080 && len == 48) ++merged_crc_;
          corrupt = true;
        } else if (fault_ == Fault::MultiReadNewMap && replaced) {
          for (auto& byte : body) byte ^= 0x55;
        } else if (fault_ == Fault::MultiReadNewMap && at <= 4096 && 4096 < at + len) {
          ++hits_;
          Codec::Encode(reply, Slot::OperationOrStatus, KYTESTORE_CONFLICT);
          body.clear();
        } else if (fault_ == Fault::CrcAndBusy && i == 1) {
          ++hits_;
          Codec::Encode(reply, Slot::OperationOrStatus, static_cast<uint64_t>(client::Code::kBusy));
          body.clear();
        } else if (enabled_ &&
                   (fault_ == Fault::AllReadCrc || fault_ == Fault::CrcAndBusy || bad_disk_ == static_cast<int>(i))) {
          ++hits_;
          corrupt = true;
        }
      } else
        return;
      Codec::Encode(reply, Slot::Length, body.size());
      Codec::Encode(reply, Slot::Crc, kyte::v2::local::ExtendCrc32c(Codec::HeaderCrc(reply), body));
      if (corrupt && !body.empty()) body.front() ^= 1;
      if (!Socket::Transfer(fd, bytes(reply), true, deadline) || !Socket::Transfer(fd, body, true, deadline)) return;
    }
  }

  std::mutex gate_mutex_;
  std::condition_variable gate_;
  bool hold_disk_ = false, slow_arrived_ = false, healthy_arrived_ = false;
  Fault fault_;
  const std::string data_;
  std::atomic<bool> enabled_{true}, operation_changed_{false};
  std::atomic<unsigned> hits_{0};
  std::atomic<unsigned> map_reads_{0};
  std::atomic<bool> reject_stat_{false};
  std::atomic<unsigned> disk_probes_{0}, check_hints_{0};
  std::atomic<unsigned> replacements_{0}, notified_{0};
  std::atomic<unsigned> merged_crc_{0};
  std::atomic<bool> publish_last_byte_{false};
  std::atomic<int> bad_disk_{-1}, short_disk_{-1};
  std::atomic<uint64_t> short_end_{0};
  std::atomic<bool> short_all_{false};
  std::atomic<unsigned> short_reports_{0};
  std::array<std::atomic<unsigned>, 2> append_calls_{};
  // Catalog requests are serialized by the single mock MS listener worker.
  bool created_ = false;
  kyte::protocol::MetaIoWire::Op removal_op_ = kyte::protocol::MetaIoWire::Op::DeleteBlob;
  kyte::meta::OperationId removal_id_{}, sync_operation_{}, resize_operation_{};
  std::atomic<unsigned> removals_{0};
  std::pair<uint64_t, uint64_t> operation_{};
  std::array<kyte::protocol::ControlListener, 2> disks_;
  kyte::protocol::ControlListener meta_, root_;
};

int Run(uint64_t seed, unsigned trials) {
  std::mt19937_64 random(seed);
  std::array<unsigned, kFaultNames.size()> order{}, hits{};
  std::iota(order.begin(), order.end(), 0);
  for (unsigned i = 0; i < trials; ++i) {
    if (i % order.size() == 0) std::shuffle(order.begin(), order.end(), random);
    auto index = order[i % order.size()];
    auto trial_seed = random();
    std::cerr << "trial=" << i << " seed=" << trial_seed << " fault=" << kFaultNames[index] << '\n';
    Peers peers(static_cast<Fault>(index), trial_seed);
    peers.Trial(trial_seed);
    hits[index] += peers.Hits();
  }
  std::cout << "{\"trials\":" << trials << ",\"sites\":{";
  for (size_t i = 0; i < hits.size(); ++i)
    std::cout << (i ? "," : "") << '"' << kFaultNames[i] << "\":{\"hits\":" << hits[i] << '}';
  std::cout << "}}\n";
  return 0;
}
}  // namespace kytestore::chaos

int main(int argc, char** argv) {
  if (argc != 3) return 2;
  try {
    return kytestore::chaos::Run(std::stoull(argv[1]), std::stoul(argv[2]));
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
