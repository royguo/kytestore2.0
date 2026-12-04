#pragma once

#include <algorithm>
#include <atomic>
#include <functional>
#include <mutex>
#include <string_view>
#include <vector>

#include "kyte/meta/types.h"
#include "kyte/protocol/read_sources.h"
#include "kytestore/memory/instance_budget.h"

namespace kytestore::blob {
// Advisory only. A newer physical UID never inherits another instance's data errors.
class BlobReadHealth {
 public:
  using Unit = kyte::meta::ReadSlice::Unit;
  using Scope = kyte::protocol::ReadSources::FaultScope;
  struct Probe {
    uint64_t id = 0;                         // Identity of the cooldown entry being probed.
    kytestore_status_t skip = KYTESTORE_OK;  // Cached failure when skipping this source. OK admits the read.
  };
  explicit BlobReadHealth(uint64_t cooldown_us, memory::InstanceBudget::Lease charge = {})
      : cooldown_(cooldown_us), charge_(std::move(charge)) {}

  Probe Begin(const Unit& unit, uint64_t at, uint64_t length, bool last_resort, uint64_t now = 0) {
    const auto disks = affected_disks_.load(std::memory_order_acquire);
    if (!disks || !(disks & kyte::protocol::ReadSources::DiskBit(unit.target.disk_id))) return {};
    std::lock_guard lock(mutex_);
    if (!now) now = SystemUtil::MonotonicMicros();
    Entry* candidate = nullptr;
    for (auto& e : entries_) {
      if (!e.Matches(unit, at, length)) continue;
      if (e.probing || (now < e.until && !last_resort)) return {0, e.code};
      candidate = &e;
    }
    if (!candidate) return {};
    candidate->probing = true;
    return {candidate->id, KYTESTORE_OK};
  }

  // True admits one inspection hint for a newly observed or still-failing range per cooldown interval.
  bool Finish(Probe probe, const Unit& unit, uint64_t at, uint64_t length, kytestore_status_t code, uint64_t now = 0) {
    const bool remember = code != KYTESTORE_DEADLINE_EXCEEDED && kyte::protocol::ReadSources::SourceFailure(code);
    if (!probe.id && !remember) return false;
    std::lock_guard lock(mutex_);
    if (probe.id) {
      auto it = std::find_if(entries_.begin(), entries_.end(), [&](const auto& e) { return e.id == probe.id; });
      if (it != entries_.end()) {
        it->probing = false;
        // A successful probe into one byte cannot clear a larger suspect range.
        if (code == KYTESTORE_OK &&
            (it->scope != Scope::Range || (at <= it->offset && at + length >= it->offset + it->length) ||
             (now ? now : SystemUtil::MonotonicMicros()) >= it->until)) {
          entries_.erase(it);
          RefreshDisks();
        }
      }
    }
    if (!remember) return false;
    if (!now) now = SystemUtil::MonotonicMicros();
    const auto scope = kyte::protocol::ReadSources::Scope(code);
    for (auto& e : entries_) {
      if (e.scope == scope && e.Matches(unit, at, length)) {
        if (scope == Scope::Range) {
          const auto end = std::max(e.offset + e.length, at + length);
          e.offset = std::min(e.offset, at);
          e.length = end - e.offset;
        }
        const bool report = now >= e.next_report || code != e.code;
        if (report) e.next_report = now + cooldown_;
        e.until = now + cooldown_;
        e.code = code;
        return report;
      }
    }
    // Evict the earliest non-probing entry when the optional cache is full.
    try {
      constexpr size_t capacity = 256;
      Entry fresh{unit.target, unit.id, unit.uid, at, length, scope, code, ++serial_, now + cooldown_, now + cooldown_};
      if (entries_.size() < capacity) {
        if (entries_.size() == entries_.capacity()) {
          const auto next = entries_.empty() ? 1 : 2 * entries_.size();
          if (!charge_.TryGrow((next - entries_.size()) * (2 * sizeof(Entry) + 320))) return false;
          entries_.reserve(next);
        }
        entries_.push_back(std::move(fresh));
        affected_disks_.fetch_or(kyte::protocol::ReadSources::DiskBit(unit.target.disk_id), std::memory_order_release);
      } else {
        auto oldest = std::min_element(entries_.begin(), entries_.end(), [](const auto& a, const auto& b) {
          return a.probing != b.probing ? !a.probing : a.until < b.until;
        });
        if (oldest->probing) return false;
        *oldest = std::move(fresh);
        RefreshDisks();
      }
      return true;
    } catch (const std::bad_alloc&) {
      // Failure to remember a route must preserve the underlying read result.
      return false;
    }
  }

 private:
  struct Entry {
    ChunkServerTarget target;  // Disk binding of the failed source.
    uint64_t chunk;            // Physical Chunk affected.
    uint64_t uid;              // Local incarnation affected.
    uint64_t offset;           // Start of the affected byte range.
    uint64_t length;           // Size of the affected byte range.
    Scope scope;               // Granularity at which to avoid this source.
    kytestore_status_t code;   // Failure that triggered cooldown.
    uint64_t id;               // Identity guarding concurrent probes.
    uint64_t until;            // Cooldown expiry time.
    uint64_t next_report;      // Earliest monotonic time in microseconds for another inspection hint.
    bool probing = false;      // One caller is currently testing recovery.
    bool Matches(const Unit& unit, uint64_t at, uint64_t bytes) const {
      return target == unit.target &&
             (scope == Scope::Disk || (chunk == unit.id && uid == unit.uid &&
                                       (scope == Scope::Instance || (at < offset + length && offset < at + bytes))));
    }
  };
  // False positives only take the slow path. Full identities are checked under the mutex.
  void RefreshDisks() {
    uint64_t bits = 0;
    for (const auto& e : entries_) bits |= kyte::protocol::ReadSources::DiskBit(e.target.disk_id);
    affected_disks_.store(bits, std::memory_order_release);
  }
  const uint64_t cooldown_;
  memory::InstanceBudget::Lease charge_;
  std::atomic<uint64_t> affected_disks_{0};
  std::mutex mutex_;
  std::vector<Entry> entries_;
  uint64_t serial_ = 0;
};
}  // namespace kytestore::blob
