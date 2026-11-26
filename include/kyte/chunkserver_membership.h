#pragma once
#include <array>
#include <map>

#include "kyte/chunk_result.h"
#include "kyte/chunkserver_options.h"
#include "kyte/control/endpoint_pool.h"
#include "kytestore/system_util.h"

namespace kyte::v2::local {
using kytestore::ChunkServerEndpoint;
using root::ChunkServerReport;
using root::RootHeartbeatReply;
class MetaServerClient {
 public:
  virtual ~MetaServerClient() = default;
  virtual Result Heartbeat(std::string_view node, std::string_view disk, uint64_t session) = 0;
};
class NetworkMetaServerClient final : public MetaServerClient {
 public:
  explicit NetworkMetaServerClient(root::RootService& roots, control::RetryOptions retries = {})
      : roots_(roots), peers_(control::Service::Meta, retries) {}
  control::RetryStats Stats() const { return peers_.Stats(); }
  Result Heartbeat(std::string_view node, std::string_view disk, uint64_t session) override;

 private:
  root::RootService& roots_;
  control::ControlEndpointPool peers_;
};
struct MembershipClients {
  root::Membership& root;
  MetaServerClient& meta;
};

// Owner-local mock of the RootServer endpoint. Share one instance across reporters in a test.
class MockRootServerClient final : public root::Membership {
 public:
  using Clock = uint64_t (*)();
  explicit MockRootServerClient(Clock clock = kytestore::SystemUtil::MonotonicMicros) : clock_(clock) {}
  RootHeartbeatReply Report(const ChunkServerReport&, uint64_t session) override;
  Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& endpoint,
                 uint64_t timeout_us = UINT64_MAX, uint64_t* session = nullptr) const override;
  Result ListDisks(const root::DiskPage&, std::vector<root::LiveDisk>&,
                   uint64_t timeout_us = UINT64_MAX) const override;
  bool NodeAlive(std::string_view node) const;
  std::vector<std::string> LiveDisks(std::string_view node) const;

 private:
  struct Registration {
    std::string node;
    ChunkServerEndpoint endpoint;
    uint64_t session = 0, expires_us = 0, heartbeat_sn = 0, period = 0;
    bool accepts_new_groups = false;
  };
  struct Receipt {
    std::string disk;
    uint64_t session;
  };
  std::map<std::string, Receipt, std::less<>> receipts_;
  Clock clock_;
  uint64_t generation_ = 0;
  std::map<std::string, Registration, std::less<>> disks_;
};
class MockMetaServerClient final : public MetaServerClient {
 public:
  Result Heartbeat(std::string_view node, std::string_view disk, uint64_t session) override;
  uint64_t reports = 0, last_session = 0;
  std::string last_node, last_disk;
};
class ChunkServerMembership {
 public:
  ChunkServerMembership(MembershipClients clients, ChunkServerReport report)
      : clients_(clients), report_(std::move(report)) {}
  static kytestore_status_t ResolveTarget(void* context, const char* node, const char* disk, uint64_t timeout_us,
                                          kytestore_target_endpoint_t* endpoint, kytestore_error_t* error);
  Result RootHeartbeat(bool accepts_new_groups = true);
  Result MetaHeartbeat();
  void SetBoundPort(uint16_t port) { report_.endpoint.port = port; }
  void SetInterval(uint64_t seconds) { report_.interval_seconds = seconds; }
  bool MayServe(uint64_t now_us) const noexcept { return expires_us_ && now_us <= expires_us_; }
  uint64_t IntervalUs() const noexcept { return report_.interval_seconds * 1000000; }
  uint64_t NextRootDelayUs() const noexcept { return next_root_us_; }

 private:
  MembershipClients clients_;
  ChunkServerReport report_;
  uint64_t session_ = 0, expires_us_ = 0, last_heartbeat_sn_ = 0;
  uint64_t confirmed_interval_us_ = 0, next_root_us_ = 0;
};
}  // namespace kyte::v2::local
