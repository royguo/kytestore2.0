#include "kyte/admission.h"

#include <algorithm>
#include <bit>
#include <limits>
#include <stdexcept>

namespace kyte {
double AdmissionController::Burst(const AdmissionConfig& config) {
  // At most 1 ms of rate credit. Refill subtracts this credit from the
  // one-second budget, so burst + refill <= max_qps in any rolling second.
  return std::max(1.0, static_cast<double>(config.max_qps) / 1000.0);
}

bool AdmissionController::ValidateConfig(const AdmissionConfig& c, std::string* reason) {
  const char* error = nullptr;
  if (c.sample_window_us < 10000 || c.sample_window_us > 3600000000ULL) error = "sample_window_us must be 10000..3600000000";
  else if (c.max_qps == 0 || c.max_qps > 1000000000) error = "max_qps must be 1..1000000000";
  else if (c.max_inflight == 0 || c.max_inflight > 10000000) error = "max_inflight must be 1..10000000";
  else if (c.max_inflight_bytes == 0) error = "max_inflight_bytes must be positive";
  if (reason) *reason = error ? error : "";
  return error == nullptr;
}

AdmissionController::AdmissionController(const AdmissionConfig& config, uint64_t now_us) {
  if (!ValidateConfig(config)) throw std::invalid_argument("invalid admission configuration");
  config_ = config;
  slice_us_ = config.sample_window_us / windows_.size();
  next_tick_us_ = now_us + slice_us_;
  last_now_us_ = last_refill_us_ = now_us;
  tokens_ = Burst(config);
}

bool AdmissionController::UpdateConfig(const AdmissionConfig& config, uint64_t now_us) {
  if (!ValidateConfig(config) || now_us < last_now_us_) return false;
  Tick(now_us);
  Refill(now_us);
  bool reset_window = config.sample_window_us != config_.sample_window_us;
  bool lower_rate = config.max_qps < config_.max_qps;
  config_ = config;
  tokens_ = std::min(tokens_, Burst(config_));
  if (lower_rate) {
    // Cannot retract already admitted requests. Drain the historical rate
    // budget before allowing requests under a lower online limit.
    tokens_ = 0;
    rate_blocked_until_us_ = now_us + 1000000;
  }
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
  snapshot_.variance_us2 = all.count ? std::max(0.0, all.sum_squares / all.count - snapshot_.avg_us * snapshot_.avg_us) : 0;
  snapshot_.p99_us = Percentile99(all);
  snapshot_.jitter_ratio = snapshot_.avg_us > 0 ? snapshot_.p99_us / snapshot_.avg_us : 0;
}
void AdmissionController::Refill(uint64_t now_us) {
  tokens_ = std::min(Burst(config_), tokens_ + static_cast<double>(now_us - last_refill_us_) *
      (config_.max_qps > 1000 ? config_.max_qps - Burst(config_) : config_.max_qps) / 1000000.0);
  last_refill_us_ = now_us;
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
AdmissionDecision AdmissionController::TryAcquire(uint64_t now_us, uint64_t bytes, AdmissionTicket* ticket) {
  if (!ticket || ticket->owner || now_us < last_now_us_) return Reject(AdmissionDecision::Invalid);
  Tick(now_us);
  if (snapshot_.inflight >= config_.max_inflight) return Reject(AdmissionDecision::InflightLimited);
  if (bytes > config_.max_inflight_bytes || snapshot_.inflight_bytes > config_.max_inflight_bytes - bytes)
    return Reject(AdmissionDecision::MemoryLimited);
  if (now_us < rate_blocked_until_us_ ||
      (config_.max_qps <= 1000 && now_us < next_admit_us_))
    return Reject(AdmissionDecision::RateLimited);
  Refill(now_us);
  if (tokens_ < 1) return Reject(AdmissionDecision::RateLimited);
  tokens_ -= 1;
  if (config_.max_qps <= 1000)
    next_admit_us_ = now_us + (1000000 + config_.max_qps - 1) / config_.max_qps;
  ticket->owner = this;
  ticket->started_us = now_us;
  ticket->bytes = bytes;
  ticket->previous = tail_;
  ticket->next = nullptr;
  if (tail_) tail_->next = ticket;
  else head_ = ticket;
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
  if (ticket->previous) ticket->previous->next = ticket->next;
  else head_ = ticket->next;
  if (ticket->next) ticket->next->previous = ticket->previous;
  else tail_ = ticket->previous;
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
