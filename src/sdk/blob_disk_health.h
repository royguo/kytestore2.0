#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <list>
#include <mutex>

#include "kyte/protocol/read_sources.h"
#include "kytestore/chunk_options.h"
#include "kytestore/memory/instance_budget.h"

namespace kytestore::blob {
// Shared by every handle in one SDK. Callers supply time and only record evidence from actual disk attempts.
// The healthy path reads one atomic. A probe owns its entry until it finishes, including during shutdown.
class BlobDiskHealth {
 public:
  enum class Admission { Allow, Cooling, Probe };
  static constexpr size_t kThreshold = 3, kCapacity = 256;
  static constexpr uint64_t kWindowUs = 30'000'000;
  BlobDiskHealth(uint64_t cooldown_us, memory::InstanceBudget& memory) : cooldown_us_(cooldown_us), memory_(memory) {}
  bool Cooling() const noexcept { return cooling_.load(std::memory_order_acquire) != 0; }

  Admission Begin(const ChunkServerTarget& target, uint64_t now, bool last_read_source = false) {
    const auto mask = cooling_.load(std::memory_order_acquire);
    if (!mask || !(mask & kyte::protocol::ReadSources::DiskBit(target.disk_id))) return Admission::Allow;
    std::lock_guard lock(mutex_);
    auto it = Find(target);
    if (it == entries_.end() || !it->until) return Admission::Allow;
    // An exhausted read quorum can inspect the disk once before expiry. Writes and subsequent failed
    // reads must observe the normal cooldown, including when many readers arrive concurrently.
    if (it->probing || (now < it->until && (!last_read_source || it->attempted))) return Admission::Cooling;
    it->attempted = true;
    it->probing = true;
    return Admission::Probe;
  }

  // A transition grants its caller the only inspection hint for this outage. Old in-flight failures and
  // application retries that hit an open circuit cannot extend its cooldown or create duplicate MS work.
  bool Failed(const ChunkServerTarget& target, uint64_t now) {
    std::lock_guard lock(mutex_);
    auto it = Find(target);
    if (it == entries_.end()) {
      if (entries_.size() == kCapacity) {
        auto oldest = entries_.end();
        auto expired = entries_.end();
        for (auto i = entries_.begin(); i != entries_.end(); ++i) {
          if (!i->until && (oldest == entries_.end() || i->times.back() < oldest->times.back())) oldest = i;
          if (i->until && i->until <= now && !i->probing && (expired == entries_.end() || i->until < expired->until))
            expired = i;
        }
        if (oldest != entries_.end())
          entries_.erase(oldest);
        else if (expired != entries_.end())
          RemoveCooling(expired);
        else
          return false;
      }
      memory::InstanceBudget::Lease charge(memory_);
      if (!charge.TryGrow(sizeof(Entry) + target.node_id.size() + target.disk_id.size() + 96)) return false;
      try {
        it = entries_.emplace(entries_.end(), Entry{std::move(charge), target});
      } catch (const std::bad_alloc&) {
        return false;
      }
    }
    if (it->until) return false;
    // Observations may arrive on different threads with timestamps taken before acquiring the mutex.
    now = std::max(now, it->times.back());
    std::rotate(it->times.begin(), it->times.begin() + 1, it->times.end());
    it->times.back() = now;
    if (it->count < kThreshold) ++it->count;
    if (it->count < kThreshold || now - it->times.front() > kWindowUs) return false;
    it->until = now + cooldown_us_;
    cooling_.fetch_or(kyte::protocol::ReadSources::DiskBit(target.disk_id), std::memory_order_release);
    return true;
  }
  void FinishProbe(const ChunkServerTarget& target, bool reachable, uint64_t now) {
    std::lock_guard lock(mutex_);
    const auto it = Find(target);
    if (it == entries_.end() || !it->probing) return;
    if (reachable)
      RemoveCooling(it);
    else {
      it->until = now + cooldown_us_;
      it->probing = false;
    }
  }

 private:
  struct Entry {
    memory::InstanceBudget::Lease charge;      // Reservation held while recent evidence is retained.
    ChunkServerTarget target;                  // Stable pair of node and disk IDs across address changes.
    std::array<uint64_t, kThreshold> times{};  // Last real transport failures in monotonic microseconds.
    size_t count = 0;                          // Number of initialized timestamps, capped at the threshold.
    uint64_t until = 0;                        // Earliest probe time in microseconds, zero while tracking.
    bool probing = false;                      // Exactly one caller owns the non-mutating probe.
    bool attempted = false;                    // A probe has started since this disk entered cooldown.
  };
  using Entries = std::list<Entry>;
  // Called under the mutex. Different identities can share a fast-path bit.
  void RemoveCooling(Entries::iterator it) {
    entries_.erase(it);
    uint64_t mask = 0;
    for (const auto& e : entries_)
      if (e.until) mask |= kyte::protocol::ReadSources::DiskBit(e.target.disk_id);
    cooling_.store(mask, std::memory_order_release);
  }
  Entries::iterator Find(const ChunkServerTarget& target) {
    return std::find_if(entries_.begin(), entries_.end(), [&](const Entry& e) { return e.target == target; });
  }
  const uint64_t cooldown_us_;
  memory::InstanceBudget& memory_;
  std::atomic<uint64_t> cooling_{0};
  std::mutex mutex_;
  Entries entries_;
};
}  // namespace kytestore::blob
