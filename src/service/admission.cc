#include "service/admission.h"

#include <algorithm>
#include <bit>
#include <limits>
#include <stdexcept>

namespace kyte {
void AdmissionController::RateBucket::Refill(const AdmissionRate& limit, uint64_t now) {
  const double elapsed = double(now - updated) / 1000000.0;
  updated = now;
  if (limit.max_qps) {
    const double burst = std::max(1.0, double(limit.max_qps) / 1000);
    const double refill = limit.max_qps > 1000 ? limit.max_qps - burst : limit.max_qps;
    requests = std::min(burst, requests + elapsed * refill);
  }
  if (limit.mib_per_second) {
    const double rate = double(limit.mib_per_second << 20);
    bytes = std::min(ByteBurst(limit), bytes + elapsed * rate);
  }
}

void AdmissionController::RateBucket::Configure(const AdmissionRate& old, const AdmissionRate& next, uint64_t now) {
  Refill(old, now);
  if (next.max_qps != old.max_qps) {
    const double burst = std::max(1.0, double(next.max_qps) / 1000);
    requests = old.max_qps ? std::min(requests, burst) : burst;
    next_request = now;
    if (next.max_qps && old.max_qps > next.max_qps) {
      requests = 0;
      next_request += 1000000;  // Allow the old rolling QPS window to drain.
    }
  }
  if (next.mib_per_second != old.mib_per_second) {
    const double burst = ByteBurst(next);
    bytes = old.mib_per_second && next.mib_per_second ? std::min(bytes, burst) : burst;
  }
}

AdmissionDecision AdmissionController::RateBucket::Admit(const AdmissionRate& limit, uint64_t now, uint64_t payload) {
  Refill(limit, now);
  if (limit.max_qps && (now < next_request || requests < 1)) return AdmissionDecision::RateLimited;
  if (limit.mib_per_second && payload) {
    const double burst = ByteBurst(limit);
    // An indivisible IO can exceed the burst or even one second of credit.
    // Admit it from a full bucket and repay its entire cost before the next burst.
    if (bytes < std::min(double(payload), burst)) return AdmissionDecision::BandwidthLimited;
    bytes -= double(payload);
  }
  if (limit.max_qps) {
    --requests;
    if (limit.max_qps <= 1000) next_request = now + (1000000 + limit.max_qps - 1) / limit.max_qps;
  }
  return AdmissionDecision::Accepted;
}

bool AdmissionController::ValidateConfig(const AdmissionConfig& c, std::string* reason) {
  const char* error = nullptr;
  if (c.sample_window_us < 10000 || c.sample_window_us > 3600000000ULL)
    error = "sample_window_us must be 10000..3600000000";
  else if (c.read.max_qps > 1000000000 || c.write.max_qps > 1000000000 || c.control.max_qps > 1000000000)
    error = "QPS limit exceeds 1000000000";
  else if (c.read.mib_per_second > UINT32_MAX || c.write.mib_per_second > UINT32_MAX || c.control.mib_per_second)
    error = "invalid foreground bandwidth limit";
  else if (c.max_inflight == 0 || c.max_inflight > 10000000)
    error = "max_inflight must be 1..10000000";
  else if (c.max_inflight_bytes == 0)
    error = "max_inflight_bytes must be positive";
  if (reason) *reason = error ? error : "";
  return error == nullptr;
}

AdmissionController::AdmissionController(const AdmissionConfig& config, uint64_t now_us) {
  if (!ValidateConfig(config)) throw std::invalid_argument("invalid admission configuration");
  config_ = config;
  slice_us_ = config.sample_window_us / windows_.size();
  next_tick_us_ = now_us + slice_us_;
  last_now_us_ = now_us;
  for (size_t i = 0; i < rates_.size(); ++i)
    rates_[i].Configure({0, 0}, config.Rate(static_cast<AdmissionTraffic>(i)), now_us);
}

bool AdmissionController::UpdateConfig(const AdmissionConfig& config, uint64_t now_us) {
  if (!ValidateConfig(config) || now_us < last_now_us_) return false;
  Tick(now_us);
  const bool reset_window = config.sample_window_us != config_.sample_window_us;
  for (size_t i = 0; i < rates_.size(); ++i) {
    const auto traffic = static_cast<AdmissionTraffic>(i);
    rates_[i].Configure(config_.Rate(traffic), config.Rate(traffic), now_us);
  }
  config_ = config;
  if (reset_window) {
    windows_ = {};
    current_ = 0;
    slice_us_ = config_.sample_window_us / windows_.size();
    next_tick_us_ = now_us + slice_us_;
    RefreshStats();
  }
  return true;
}

size_t AdmissionController::Bucket(uint64_t latency) {
  if (latency < 8) return latency;
  unsigned exponent = std::bit_width(latency) - 1;
  return exponent * 8 + ((latency >> (exponent - 3)) - 8);
}
uint64_t AdmissionController::BucketUpper(size_t bucket) {
  if (bucket < 8) return bucket;
  unsigned exponent = bucket / 8;
  if (exponent < 3) return 7;
  if (exponent == 63 && bucket % 8 == 7) return std::numeric_limits<uint64_t>::max();
  return ((9ULL + bucket % 8) << (exponent - 3)) - 1;
}
uint64_t AdmissionController::Percentile99(const Window& window) {
  if (!window.count) return 0;
  if (window.min_latency == window.max_latency) return window.min_latency;
  uint64_t wanted = window.count - window.count / 100;
  uint64_t count = 0;
  for (size_t i = 0; i < window.histogram.size(); ++i) {
    count += window.histogram[i];
    if (count >= wanted) return BucketUpper(i);
  }
  return 0;
}
void AdmissionController::AddSample(uint64_t latency) {
  auto& w = windows_[current_];
  ++w.count;
  w.min_latency = std::min(w.min_latency, latency);
  w.max_latency = std::max(w.max_latency, latency);
  w.sum += static_cast<double>(latency);
  w.sum_squares += static_cast<double>(latency) * static_cast<double>(latency);
  ++w.histogram[Bucket(latency)];
}
void AdmissionController::RefreshStats() {
  Window all;
  for (const auto& w : windows_) {
    all.count += w.count;
    all.min_latency = std::min(all.min_latency, w.min_latency);
    all.max_latency = std::max(all.max_latency, w.max_latency);
    all.sum += w.sum;
    all.sum_squares += w.sum_squares;
    for (size_t i = 0; i < all.histogram.size(); ++i) all.histogram[i] += w.histogram[i];
  }
  snapshot_.samples = all.count;
  snapshot_.avg_us = all.count ? all.sum / all.count : 0;
  snapshot_.variance_us2 =
      all.count ? std::max(0.0, all.sum_squares / all.count - snapshot_.avg_us * snapshot_.avg_us) : 0;
  snapshot_.p99_us = Percentile99(all);
  snapshot_.jitter_ratio = snapshot_.avg_us > 0 ? snapshot_.p99_us / snapshot_.avg_us : 0;
}
void AdmissionController::Tick(uint64_t now_us) {
  if (now_us < last_now_us_) return;
  last_now_us_ = now_us;
  snapshot_.oldest_age_us = head_ ? now_us - head_->started_us : 0;
  if (now_us < next_tick_us_) return;
  const uint64_t steps = (now_us - next_tick_us_) / slice_us_ + 1;
  if (steps >= windows_.size()) {
    windows_ = {};
    current_ = 0;
    RefreshStats();
  } else {
    // Include the just-completed slice before reusing the oldest bucket.
    for (uint64_t i = 1; i < steps; ++i) windows_[(current_ + i) % windows_.size()] = {};
    RefreshStats();
    current_ = (current_ + steps) % windows_.size();
    windows_[current_] = {};
  }
  next_tick_us_ = now_us + slice_us_ - ((now_us - next_tick_us_) % slice_us_);
}
AdmissionDecision AdmissionController::Reject(AdmissionDecision decision) {
  ++snapshot_.rejected;
  return decision;
}
AdmissionDecision AdmissionController::TryAcquire(uint64_t now_us, uint64_t bytes, AdmissionTicket* ticket,
                                                  AdmissionTraffic traffic, uint64_t payload) {
  if (!ticket || ticket->owner || now_us < last_now_us_ || size_t(traffic) >= rates_.size())
    return Reject(AdmissionDecision::Invalid);
  Tick(now_us);
  if (snapshot_.inflight >= config_.max_inflight) return Reject(AdmissionDecision::InflightLimited);
  if (bytes > config_.max_inflight_bytes || snapshot_.inflight_bytes > config_.max_inflight_bytes - bytes)
    return Reject(AdmissionDecision::MemoryLimited);
  const auto decision = rates_[size_t(traffic)].Admit(config_.Rate(traffic), now_us, payload);
  if (decision != AdmissionDecision::Accepted) {
    auto& rejected = snapshot_.throttled[size_t(traffic)];
    if (decision == AdmissionDecision::RateLimited)
      ++rejected.qps;
    else
      ++rejected.bandwidth;
    return Reject(decision);
  }
  ticket->owner = this;
  ticket->started_us = now_us;
  ticket->bytes = bytes;
  ticket->previous = tail_;
  ticket->next = nullptr;
  if (tail_)
    tail_->next = ticket;
  else
    head_ = ticket;
  tail_ = ticket;
  ++snapshot_.accepted;
  ++snapshot_.inflight;
  snapshot_.inflight_bytes += bytes;
  return AdmissionDecision::Accepted;
}
bool AdmissionController::Complete(AdmissionTicket* ticket, uint64_t now_us, bool success) {
  return Complete(ticket, now_us, success ? AdmissionOutcome::Success : AdmissionOutcome::Failure);
}
bool AdmissionController::Complete(AdmissionTicket* ticket, uint64_t now_us, AdmissionOutcome outcome) {
  if (!ticket || ticket->owner != this || now_us < last_now_us_ || now_us < ticket->started_us) return false;
  Tick(now_us);
  if (ticket->previous)
    ticket->previous->next = ticket->next;
  else
    head_ = ticket->next;
  if (ticket->next)
    ticket->next->previous = ticket->previous;
  else
    tail_ = ticket->previous;
  --snapshot_.inflight;
  snapshot_.inflight_bytes -= ticket->bytes;
  ++snapshot_.completed;
  snapshot_.failed += outcome == AdmissionOutcome::Failure;
  snapshot_.neutral += outcome == AdmissionOutcome::Neutral;
  if (outcome == AdmissionOutcome::Success) AddSample(now_us - ticket->started_us);
  ticket->owner = nullptr;
  ticket->previous = ticket->next = nullptr;
  snapshot_.oldest_age_us = head_ ? now_us - head_->started_us : 0;
  return true;
}
}  // namespace kyte
