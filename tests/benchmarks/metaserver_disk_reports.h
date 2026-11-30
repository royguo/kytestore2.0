#pragma once

#include <algorithm>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <iostream>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "../../src/sdk/blob_directory.h"
#include "kytestore/protocol/disk_seal.h"

namespace kytestore::benchmarks::ms_node {
// Simulate immediate physical I/O on registered disks. Each disk has one outstanding report and the same
// bounded pending buffer as the CS maintainer. Both RS lookups and the MS receipt RPC use the live services.
class DiskReports {
 public:
  using Decision = kytestore::protocol::DiskSeal;
  DiskReports(memory::InstanceBudget& memory, const std::vector<ChunkServerEndpoint>& seeds, uint64_t scope)
      : memory_(memory), seeds_(seeds), scope_(scope) {}
  ~DiskReports() { Join(); }
  void Start(std::vector<kyte::root::LiveDisk> live) {
    for (auto& item : live) {
      auto [it, inserted] = disks_.try_emplace(item.disk_id, memory_, seeds_);
      if (!inserted || !item.session) throw std::runtime_error("invalid simulated disk registration");
      auto& disk = it->second;
      disk.identity = std::move(item);
      disk.pending.reserve(protocol::kDiskSealReport);
      disk.sender = std::thread([this, &disk] {
        try {
          Send(disk);
        } catch (...) {
          disk.error = std::current_exception();
        }
      });
    }
  }
  void Submit(std::vector<kyte::meta::WriterSeal>& seals) {
    std::ranges::sort(seals, {}, [](const auto& item) -> const std::string& { return item.target.disk_id; });
    for (size_t first = 0; first < seals.size();) {
      const auto& target = seals[first].target;
      auto& disk = disks_.at(target.disk_id);
      if (disk.identity.node_id != target.node_id) throw std::runtime_error("Seal bound to a different node");
      {
        std::lock_guard lock(disk.mutex);
        do {
          if (disk.pending.size() < protocol::kDiskSealReport)
            disk.pending.push_back(seals[first].seal);
          else
            ++disk.overflow;
          ++first;
        } while (first < seals.size() && seals[first].target == target);
      }
      disk.ready.notify_one();
    }
  }
  void Finish(size_t expected_slots) {
    Join();
    uint64_t frames = 0, slots = 0, rejected = 0, dropped = 0;
    for (const auto& [_, disk] : disks_) {
      if (disk.error) std::rethrow_exception(disk.error);
      frames += disk.frames;
      slots += disk.sent;
      rejected += disk.failed;
      dropped += disk.overflow;
    }
    if (slots + dropped != expected_slots) throw std::runtime_error("Close replies omitted physical Seal decisions");
    std::cout << "disk_frames," << frames << ",,,,\n"
              << "disk_offered_slots," << slots << ",,,,\n"
              << "disk_failed_frames," << rejected << ",,,,\n"
              << "disk_buffer_drops," << dropped << ",,,,\n";
  }

 private:
  struct Disk {
    Disk(memory::InstanceBudget& memory, const std::vector<ChunkServerEndpoint>& seeds)
        : roots(seeds), ms(memory, seeds, 3000) {}
    kyte::root::LiveDisk identity;       // Stable registered node, disk and session for the trial.
    kyte::root::RootServerClient roots;  // Independent RS discovery client for this simulated CS.
    blob::BlobDirectory ms;              // Per-disk MS connection policy using the native benchmark transport.
    std::mutex mutex;                    // Protects the pending buffer, stop flag and overflow count.
    std::condition_variable ready;       // Wakes the sender as soon as a decision is available.
    std::vector<Decision> pending;       // Waiting physical confirmations, capped at the CS report limit.
    bool stop = false;                   // Drain the last buffer before terminating the sender.
    std::thread sender;                  // Executes at most one receipt RPC at a time for this disk.
    std::exception_ptr error;            // Unexpected fixture failure, propagated after join.
    uint64_t frames = 0;                 // Number of reports attempted by the sender.
    uint64_t sent = 0;                   // Number of physical decisions submitted in those reports.
    uint64_t failed = 0;                 // Reports rejected or lost. MS retains the corresponding tickets.
    uint64_t overflow = 0;               // Decisions delivered while the pending buffer was already full.
  };
  void Send(Disk& disk) {
    std::vector<Decision> batch;
    batch.reserve(protocol::kDiskSealReport);
    for (;;) {
      {
        std::unique_lock lock(disk.mutex);
        disk.ready.wait(lock, [&] { return disk.stop || !disk.pending.empty(); });
        if (disk.pending.empty()) return;
        batch.swap(disk.pending);
      }
      ++disk.frames;
      disk.sent += batch.size();
      kyte::root::ServiceDirectory view;
      std::monostate ack;
      // Discovery precedes each report just as in NetworkMetaServerClient. MS independently verifies the disk session.
      if (!disk.roots.Discover(view).ok() || view.namespace_id != scope_ || view.metaservers.empty() ||
          !disk.ms
               .Request(kyte::protocol::MetaIoWire::Op::DiskSeals, {scope_, batch.front().task}, ack,
                        ChunkServerTarget{disk.identity.node_id, disk.identity.disk_id}, disk.identity.session, batch)
               .ok())
        ++disk.failed;
      batch.clear();
    }
  }
  void Join() {
    for (auto& [_, disk] : disks_) {
      {
        std::lock_guard lock(disk.mutex);
        disk.stop = true;
      }
      disk.ready.notify_one();
    }
    for (auto& [_, disk] : disks_) {
      if (disk.sender.joinable()) disk.sender.join();
    }
  }
  memory::InstanceBudget& memory_;
  const std::vector<ChunkServerEndpoint>& seeds_;
  uint64_t scope_;
  std::map<std::string, Disk, std::less<>> disks_;
};
}  // namespace kytestore::benchmarks::ms_node
