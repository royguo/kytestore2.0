#include "physical_admission.h"

#include "metaserver/service_options.h"

namespace kyte::meta {
PhysicalAdmission::Permit PhysicalAdmission::TryReserve(const Target& target) {
  std::lock_guard lock(mutex_);
  auto it = active_.try_emplace(target, 0).first;
  if (it->second >= ServiceOptions::kPhysicalPerDisk) return {};
  ++it->second;
  return {this, it};
}
void PhysicalAdmission::Permit::Release() {
  if (!owner_) return;
  std::lock_guard lock(owner_->mutex_);
  if (--disk_->second == 0) owner_->active_.erase(disk_);
  owner_ = nullptr;
}

uint32_t PhysicalAdmission::TicketLimit(size_t free_lanes, bool foreground_pressure, bool pressure_turn_due) {
  if (!free_lanes || (foreground_pressure && !pressure_turn_due)) return 0;
  if (!foreground_pressure) return ServiceOptions::kMaxWorkClaim;
  return std::min<size_t>(ServiceOptions::kPressureClaimTickets, free_lanes * ServiceOptions::kPhysicalPerDisk);
}

uint32_t PhysicalAdmission::ClaimLimit(unsigned worker, size_t free, bool pressure, Clock::time_point now) {
  constexpr auto interval = std::chrono::milliseconds(ServiceOptions::kPressureClaimIntervalMs);
  std::lock_guard lock(mutex_);
  if (pressure) pressure_until_ = std::max(pressure_until_, now + interval);
  const bool yielding = now < pressure_until_;
  const auto limit = TicketLimit(free, yielding, now >= next_wave_);
  if (!limit) return 0;
  // Give the next coordinator first chance at the next scarce wave. A busy or stalled coordinator
  // cannot hold the process budget beyond this grace period.
  if (yielding && preferred_ && *preferred_ != worker && now < next_wave_ + interval / 2) return 0;
  if (yielding && workers_ > 1)
    preferred_ = (worker + 1) % workers_;
  else
    preferred_.reset();
  next_wave_ = std::max(next_wave_, now + interval);
  return limit;
}
}  // namespace kyte::meta
