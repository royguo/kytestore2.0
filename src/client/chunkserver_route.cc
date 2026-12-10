#include "chunkserver_route.h"

#include <arpa/inet.h>

#include <algorithm>
#include <cstring>

#include "common/log.h"
#include "common/text.h"

namespace kytestore::client {
bool ChunkServerRoute::ValidEndpoint(const ChunkServerEndpoint& endpoint) {
  in_addr address{};
  return endpoint.HasPort() && endpoint.ip.find('\0') == endpoint.ip.npos &&
         ::inet_pton(AF_INET, endpoint.ip.c_str(), &address) == 1 && address.s_addr != INADDR_ANY;
}
void ChunkServerRoute::Invalidate() {
  if (!refresh_due_) {
    ++generation_;
    refresh_due_ = true;
  }
}
bool ChunkServerRoute::Observe(uint64_t generation, const Result& result) {
  if (generation != generation_ || refresh_due_) return false;
  const auto cause = result.code == Code::kOutcomeUnknown ? result.cause : result.code;
  if (!result.transport_failure && cause != Code::kUnavailable && cause != Code::kIoTimeout &&
      cause != Code::kIoError) {
    if (result.code != Code::kDeadlineExceeded) failures_ = 0;
    return false;
  }
  if (++failures_ < limit_) return false;
  LOG_EVERY_N_SECONDS(WARNING, 5, (logging::Fields{std::nullopt, target_.node_id, target_.disk_id}),
                      "chunk_target_refresh node=%s disk=%s failures=%u last_code=%s", target_.node_id.c_str(),
                      target_.disk_id.c_str(), failures_, CodeName(result.code));
  Invalidate();
  return true;
}
Result ChunkServerRoute::Refresh(Deadline deadline) {
  if (!refresh_due_) return {};
  if (refresh_lock_.lock(deadline.Remaining()) != 0) return Deadline::Rejected();
  struct Unlock {
    photon::mutex& mutex;  // Photon mutex released when this guard exits.
    ~Unlock() { mutex.unlock(); }
  } unlock{refresh_lock_};
  if (!refresh_due_) return {};
  const auto now = SystemUtil::MonotonicMicros();
  if (now < next_lookup_us_) return {Code::kUnavailable, "target lookup is backing off"};
  if (resolve_) {
    const auto left = deadline.Remaining();
    if (!left) return Deadline::Rejected();
    kytestore_target_endpoint_t found{};
    kytestore_error_t error{};
    const auto code = resolve_(context_, target_.node_id.c_str(), target_.disk_id.c_str(), left, &found, &error);
    if (code || !std::memchr(found.ip, 0, sizeof(found.ip)) ||
        !ValidEndpoint({found.ip, found.port, found.rdma_port})) {
      next_lookup_us_ = SystemUtil::MonotonicMicros() + ClientOptions::kTargetRetryBackoffUs;
      return {code && IsValidCode(code) ? static_cast<Code>(code) : Code::kUnavailable,
              code ? std::string(text::CStringView(error.message)) : "invalid resolved endpoint"};
    }
    endpoint_ = {found.ip, found.port, found.rdma_port};
    LOG_EVERY_N_SECONDS(INFO, 5, (logging::Fields{std::nullopt, target_.node_id, target_.disk_id}),
                        "chunk_target_resolved node=%s disk=%s endpoint=%s:%u rdma_port=%u", target_.node_id.c_str(),
                        target_.disk_id.c_str(), endpoint_.ip.c_str(), unsigned(endpoint_.port),
                        unsigned(endpoint_.rdma_port));
  }
  failures_ = 0;
  refresh_due_ = false;
  return {};
}
Result ChunkServerRoute::Connect(ChunkServerClient& rpc, uint64_t& bound, Deadline deadline) {
  bound = 0;
  rpc.Close();
  bool retried_lookup = false;
  for (uint32_t attempt = 0; attempt <= limit_ + 1; ++attempt) {
    auto result = Refresh(deadline);
    if (!result.ok()) return result;
    const auto left = deadline.Remaining();
    if (!left) return Deadline::Rejected();
    // Dial and handshake can yield. Another lane can refresh the address meanwhile.
    const auto generation = generation_;
    const auto endpoint = endpoint_;
    const auto expected = target_;
    ChunkServerTarget actual;
    // Reserve time for a fresh lookup and dial even when a stale endpoint accepts TCP but never replies.
    const uint32_t slots = resolve_ && !retried_lookup ? limit_ - failures_ + 1 : 1;
    const auto timeout = std::clamp(left / slots, uint64_t{1}, ClientOptions::kMaxTimeoutUs);
    result = rpc.Connect(endpoint, transport_protocol_, timeout, expected, &actual, rdma_);
    if (generation != generation_) {
      rpc.Close();
      continue;
    }
    if (result.ok()) {
      if (target_.Empty())
        target_ = std::move(actual);
      else if (!(target_ == actual)) {
        rpc.Close();
        result = {Code::kConflict, "concurrent target discovery disagreed"};
      }
      if (result.ok()) {
        bound = generation;
        return {};
      }
    }
    if (result.code == Code::kConflict) {
      LOG_EVERY_N_SECONDS(
          WARNING, 5, (logging::Fields{std::nullopt, expected.node_id, expected.disk_id}),
          "chunk_target_mismatch endpoint=%s:%u expected_node=%s expected_disk=%s actual_node=%s actual_disk=%s",
          endpoint.ip.c_str(), unsigned(endpoint.port), expected.node_id.c_str(), expected.disk_id.c_str(),
          actual.node_id.c_str(), actual.disk_id.c_str());
      Invalidate();
    } else if (result.transport_failure || result.code == Code::kUnavailable)
      Observe(generation, result);
    else
      return result;
    if (retried_lookup || (!resolve_ && result.code == Code::kConflict)) {
      if (refresh_due_) next_lookup_us_ = SystemUtil::MonotonicMicros() + ClientOptions::kTargetRetryBackoffUs;
      return result;
    }
    if (refresh_due_) {
      retried_lookup = true;
      continue;
    }
    const auto pause = std::min(ClientOptions::kTargetRetryBackoffUs, deadline.Remaining() / slots);
    if (!pause) return result;
    photon::thread_usleep(pause);
  }
  return {Code::kUnavailable, "target changed repeatedly during connection setup"};
}
}  // namespace kytestore::client
