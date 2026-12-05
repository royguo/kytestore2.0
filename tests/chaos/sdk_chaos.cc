#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <iostream>
#include <mutex>
#include <numeric>

#include "../ut/common/blob_peer_fixture.h"
#include "blob_chaos.h"

namespace kytestore::chaos {
using tests::blob_peer::BlobPeers;
using tests::blob_peer::Fault;
constexpr std::array kFaultNames{
    "drop_discovery",           "drop_create_ack",         "drop_read_map",         "bad_replica_crc",
    "all_replica_crc",          "handle_budget",           "drop_append_ack",       "crc_and_busy",
    "slow_disk_isolation",      "pending_removal",         "invalid_name_page",     "drop_sync_ack",
    "multipread_range_crc",     "multipread_new_map",      "late_write_receipt",    "partial_write_receipt",
    "definite_write_rejection", "single_disk_retry_storm", "corrupt_write_receipt", "partial_write_rejection",
    "drop_resize_ack"};

class Peers final : public BlobPeers {
 public:
  Peers(Fault fault, uint64_t seed) : BlobPeers(fault, Payload(seed, 8192)) {}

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

 private:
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
