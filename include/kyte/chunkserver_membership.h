#pragma once
#include "kyte/chunk_result.h"
#include "kyte/chunkserver_options.h"
#include "kytestore/system_util.h"
#include <array>
#include <map>

namespace kyte::v2::local {
using kytestore::ChunkServerEndpoint;
struct ChunkServerReport {
  std::string node_id;
  ChunkServerEndpoint endpoint;
  // A process owns one disk. This is a partial report, never a full host inventory.
  std::array<std::string,1> disk_ids;
  uint64_t interval_seconds=MembershipOptions::kDefaultIntervalSeconds;
};
struct RootHeartbeatReply {
  Result status;
  uint64_t session=0,retry_after_us=0;
};

class RootServerClient {
 public:
  virtual ~RootServerClient()=default;
  // Zero registers. Nonzero renews an existing session and cannot acquire another.
  virtual RootHeartbeatReply Report(const ChunkServerReport&,uint64_t session)=0;
  virtual Result Resolve(std::string_view node,std::string_view disk,ChunkServerEndpoint& endpoint,uint64_t timeout_us=UINT64_MAX) const=0;
  static kytestore_status_t ResolveTarget(void* context,const char* node,const char* disk,uint64_t timeout_us,
                                          kytestore_target_endpoint_t* endpoint,kytestore_error_t* error);
};
class MetaServerClient {
 public:
  virtual ~MetaServerClient()=default;
  virtual Result Heartbeat(std::string_view node,std::string_view disk,uint64_t session)=0;
};
struct MembershipClients {
  RootServerClient& root;
  MetaServerClient& meta;
};

// Owner-local mock of the RootServer endpoint. Share one instance across reporters in a test.
class MockRootServerClient final : public RootServerClient {
 public:
  using Clock=uint64_t (*)();
  explicit MockRootServerClient(Clock clock=kytestore::SystemUtil::MonotonicMicros):clock_(clock) {}
  RootHeartbeatReply Report(const ChunkServerReport&,uint64_t session) override;
  Result Resolve(std::string_view node,std::string_view disk,ChunkServerEndpoint& endpoint,uint64_t timeout_us=UINT64_MAX) const override;
  bool NodeAlive(std::string_view node) const;
  std::vector<std::string> LiveDisks(std::string_view node) const;
 private:
  struct Registration {
    std::string node;
    ChunkServerEndpoint endpoint;
    uint64_t session=0,expires_us=0;
  };
  Clock clock_;
  uint64_t generation_=0;
  std::map<std::string,Registration,std::less<>> disks_;
};
class MockMetaServerClient final : public MetaServerClient {
 public:
  Result Heartbeat(std::string_view node,std::string_view disk,uint64_t session) override;
  uint64_t reports=0,last_session=0;
  std::string last_node,last_disk;
};
class ChunkServerMembership {
 public:
  ChunkServerMembership(MembershipClients clients,ChunkServerReport report)
      : clients_(clients),report_(std::move(report)) {}
  Result RootHeartbeat();
  Result MetaHeartbeat();
  void SetBoundPort(uint16_t port) { report_.endpoint.port=port; }
  void SetInterval(uint64_t seconds) { report_.interval_seconds=seconds; }
  bool MayServe(uint64_t now_us) const noexcept { return expires_us_ && now_us<=expires_us_; }
  uint64_t NextRootDelayUs() const noexcept { return next_root_us_; }
 private:
  MembershipClients clients_;
  ChunkServerReport report_;
  uint64_t session_=0,expires_us_=0;
  uint64_t confirmed_interval_us_=0,next_root_us_=0;
};
}
