#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

#include "kyte/io_deadline.h"
#include "kytestore/chunk_options.h"

namespace kyte::control {
using Endpoint = kytestore::ChunkServerEndpoint;
using Deadline = v2::local::IoDeadline;
using kytestore::client::Code;
using kytestore::client::Result;

struct RetryOptions {
  static constexpr uint64_t kMinTimeoutSampleUs = 50'000;
  unsigned retries_per_endpoint = 1, max_extra_attempts = 5, failures_to_open = 3;
  uint64_t initial_cooldown_us = 5'000'000, max_cooldown_us = 30'000'000;
};
struct RetryBudget {
  Deadline deadline;
  unsigned extra_attempts_left;
  explicit RetryBudget(uint64_t timeout_us, RetryOptions options = {})
      : deadline(timeout_us), extra_attempts_left(options.max_extra_attempts) {}
};
enum class Service { Root, Meta };
enum class AttemptSource { Reply, Transport, Local };
enum class Replay { ConfirmedNoEffectOnly, ReadOnly, IdempotentMutation };
struct AttemptResult {
  Result status;
  AttemptSource source = AttemptSource::Reply;
  static AttemptResult Transport(Result, bool submitted);
};
struct EndpointPreference {
  size_t affinity = 0;
  std::optional<Endpoint> observer;
};
struct RetryStats {
  uint64_t retries = 0, switches = 0, opened = 0, probes = 0, recovered = 0, exhausted = 0;
};

class ControlEndpointPool {
 public:
  using Clock = uint64_t (*)();
  explicit ControlEndpointPool(Service service, RetryOptions options = {},
                               Clock clock = kytestore::SystemUtil::MonotonicMicros);
  void ReplaceEndpoints(std::span<const Endpoint>);
  // Borrow the adapters for this synchronous call, including cooperative Photon waits.
  template <class SendOnce, class RefreshOnce = std::nullptr_t>
  Result Call(RetryBudget& budget, Replay replay, SendOnce&& send, const EndpointPreference* preferred = nullptr,
              RefreshOnce&& refresh = nullptr) {
    if constexpr (std::is_same_v<std::remove_cvref_t<RefreshOnce>, std::nullptr_t>)
      return Run(budget, replay, std::ref(send), preferred, {});
    else
      return Run(budget, replay, std::ref(send), preferred, std::ref(refresh));
  }
  RetryStats Stats() const;
  RetryBudget Budget(uint64_t timeout_us) const { return RetryBudget(timeout_us, options_); }

 private:
  using Send = std::function<AttemptResult(const Endpoint&, const Deadline&)>;
  using Refresh = std::function<Result(RetryBudget&)>;
  Result Run(RetryBudget&, Replay, const Send&, const EndpointPreference*, const Refresh&);
  struct Peer {
    Endpoint address;
    unsigned failures = 0;
    uint64_t generation = 0, until = 0, backoff = 0;
    bool probing = false, foreign = false;
  };
  using PeerPtr = std::shared_ptr<Peer>;
  struct Ticket {
    PeerPtr peer;
    uint64_t generation = 0;
    size_t slots = 1;
    bool foreign = false;
  };
  Ticket Acquire(const std::vector<PeerPtr>& visited, const PeerPtr& same, const EndpointPreference*);
  void Complete(const Ticket&, const AttemptResult&, bool local_timeout);
  void Cool(Peer&, uint64_t delay, uint64_t now);
  const Service service_;
  const RetryOptions options_;
  const Clock clock_;
  mutable std::mutex mutex_;
  std::vector<PeerPtr> peers_;
  size_t next_ = 0;
  uint64_t jitter_;
  RetryStats stats_;
};
}  // namespace kyte::control
