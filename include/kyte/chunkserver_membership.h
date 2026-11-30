#pragma once
#include <array>
#include <functional>
#include <map>
#include <span>

#include "kyte/chunk_result.h"
#include "kyte/chunkserver_options.h"
#include "kyte/control/endpoint_pool.h"
#include "kytestore/protocol/disk_seal.h"
#include "kytestore/system_util.h"

namespace kyte::v2::local {
using kytestore::ChunkServerEndpoint;
using root::ChunkServerReport;
using root::RootHeartbeatReply;
class MetaServerClient {
 public:
  virtual ~MetaServerClient() = default;
  virtual Result ReportSeals(uint64_t, const kytestore::ChunkServerTarget&, uint64_t,
                             std::span<const kytestore::protocol::DiskSeal>) {
    return {Code::kUnsupported, "disk Seal reports unavailable"};
  }
  virtual Result Heartbeat(std::string_view node, std::string_view disk, uint64_t session) = 0;
};
class NetworkMetaServerClient final : public MetaServerClient {
 public:
  explicit NetworkMetaServerClient(root::RootService& roots, control::RetryOptions retries = {})
      : roots_(roots), peers_(control::Service::Meta, retries) {}
  Result ReportSeals(uint64_t, const kytestore::ChunkServerTarget&, uint64_t,
                     std::span<const kytestore::protocol::DiskSeal>) override;
  control::RetryStats Stats() const { return peers_.Stats(); }
  Result Heartbeat(std::string_view node, std::string_view disk, uint64_t session) override;

 private:
  root::RootService& roots_;
  control::ControlEndpointPool peers_;
};
struct MembershipClients {
  root::Membership& root;  // RootServer membership interface.
  MetaServerClient& meta;  // MetaServer heartbeat interface.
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
    std::string node;                 // Stable identity of the reporting node.
    ChunkServerEndpoint endpoint;     // Current advertised service address.
    uint64_t session = 0;             // RootServer-issued registration session.
    uint64_t expires_us = 0;          // Lease expiry in microseconds.
    uint64_t heartbeat_sn = 0;        // Monotonic heartbeat number.
    uint64_t period = 0;              // Advertised heartbeat interval in seconds.
    bool accepts_new_groups = false;  // Placement may allocate new groups on this registration.
  };
  struct Receipt {
    std::string disk;  // Disk identity accepted by MetaServer.
    uint64_t session;  // Registration session acknowledged for this disk.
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
  void OnSealReport(std::function<void()> wake) { wake_seals_ = std::move(wake); }
  void Sealed(uint64_t scope, kytestore::protocol::DiskSeal receipt);
  Result FlushSeals();
  void SetBoundPort(uint16_t port) { report_.endpoint.port = port; }
  void SetInterval(uint64_t seconds) { report_.interval_seconds = seconds; }
  bool MayServe(uint64_t now_us) const noexcept { return expires_us_ && now_us <= expires_us_; }
  uint64_t IntervalUs() const noexcept { return report_.interval_seconds * 1000000; }
  uint64_t NextRootDelayUs() const noexcept { return next_root_us_; }

 private:
  std::array<kytestore::protocol::DiskSeal, kytestore::protocol::kDiskSealReport>
      seals_{};                       // Owner-local pending receipts.
  size_t seal_count_ = 0;             // Occupied slots. MS can recover receipts dropped when full.
  uint64_t seal_scope_ = 0;           // MS namespace shared by the pending batch.
  std::function<void()> wake_seals_;  // Wake the maintainer on the empty-to-nonempty transition.
  MembershipClients clients_;
  ChunkServerReport report_;
  uint64_t session_ = 0, expires_us_ = 0, last_heartbeat_sn_ = 0;
  uint64_t confirmed_interval_us_ = 0, next_root_us_ = 0;
};
}  // namespace kyte::v2::local
