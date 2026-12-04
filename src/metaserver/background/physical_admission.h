#pragma once

#include <chrono>
#include <map>
#include <mutex>
#include <optional>
#include <tuple>
#include <utility>

#include "kytestore/chunk_options.h"

namespace kyte::meta {
// Shared only by the claim coordinators in one MS. A permit covers the time from packet planning
// through network completion. Undoing a transaction or dropping a queued packet also releases it.
class PhysicalAdmission {
  using Target = kytestore::ChunkServerTarget;
  struct TargetLess {
    bool operator()(const Target& a, const Target& b) const {
      return std::tie(a.node_id, a.disk_id) < std::tie(b.node_id, b.disk_id);
    }
  };
  using Counts = std::map<Target, unsigned, TargetLess>;

 public:
  class Permit {
   public:
    Permit() = default;
    Permit(Permit&& other) noexcept : owner_(std::exchange(other.owner_, nullptr)), disk_(other.disk_) {}
    Permit& operator=(Permit&& other) noexcept {
      if (this != &other) {
        Release();
        owner_ = std::exchange(other.owner_, nullptr);
        disk_ = other.disk_;
      }
      return *this;
    }
    ~Permit() { Release(); }
    explicit operator bool() const { return owner_ != nullptr; }

   private:
    friend class PhysicalAdmission;
    Permit(PhysicalAdmission* owner, Counts::iterator disk) : owner_(owner), disk_(disk) {}
    void Release();
    PhysicalAdmission* owner_ = nullptr;
    Counts::iterator disk_{};
  };

  using Clock = std::chrono::steady_clock;
  explicit PhysicalAdmission(unsigned workers) : workers_(workers) {}
  Permit TryReserve(const Target&);
  static uint32_t TicketLimit(size_t free_lanes, bool foreground_pressure, bool wave_due);
  // All coordinators share one bounded claim wave per interval when foreground checkouts are under pressure.
  uint32_t ClaimLimit(unsigned worker, size_t free, bool pressure, Clock::time_point now);

 private:
  const unsigned workers_;
  std::mutex mutex_;
  std::optional<unsigned> preferred_;
  Counts active_;
  Clock::time_point pressure_until_ = Clock::time_point::min();
  Clock::time_point next_wave_ = Clock::time_point::min();
};
}  // namespace kyte::meta
