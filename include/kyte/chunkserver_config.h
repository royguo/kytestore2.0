#pragma once
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "kyte/chunk_result.h"
#include "kyte/chunkserver_options.h"
#include "kyte/metrics_types.h"

namespace kyte::v2::local {
enum class ConfigOrigin { Default, Environment, CommandLine, Derived };
struct ServerMemoryPlan {
  uint64_t external_bytes = 0, control_stack_bytes = 0, connection_stack_bytes = 0;
  uint64_t planned_bytes = 0, required_deployment_bytes = 0;
};
struct ChunkServerConfig {
  static constexpr char kAioImageName[] = "device.img";
  static constexpr char kFileChunkDirectory[] = "chunks";
  std::string disk_data_dir, disk_meta_dir, mock_repair_topology;
  uint16_t port = 0, admin_port = 0;
  PhotonChunkServerOptions rpc;
  ChunkServerAdminOptions admin;
  MetricsOptions metrics;
  MembershipOptions membership;
  ChunkStoreOptions store;
  ChunkRepairOptions repair;
  HandleCacheOptions handles;
  MetadataOptions metadata;
  ChunkMetaCheckpointOptions chunk_meta_checkpoint;
  JournalOptions journal;
  ChunkIoEngine io_engine = ChunkIoEngine::Automatic;
  SpdkChunkOptions spdk{.device = SpdkChunkOptions::Device::Aio};
  ServerMemoryOptions memory;
  ServerPlacementOptions placement;
  uint64_t fiber_stack_bytes = RuntimeDefaults::kFiberStackBytes;
  uint64_t fd_reserve = 64;
  uint64_t recovery_io_timeout_us = RuntimeDefaults::kRecoveryIoTimeoutUs;
  bool check_only = false;
  std::map<std::string, ConfigOrigin, std::less<>> origins;
  ServerMemoryPlan memory_plan;
  bool StoresChunksInFiles() const { return io_engine == ChunkIoEngine::PhotonUring; }
  MaintenanceSchedule Maintenance() const {
    return MaintenanceSchedule::Host(chunk_meta_checkpoint.interval_us, metrics.interval_seconds,
                                     !StoresChunksInFiles(), repair.scrub_interval_us, membership.interval_seconds);
  }
};
struct ProcessResourceReport {
  int owner_cpu = -1, numa_node = -1;
  std::vector<unsigned> allowed_cpus, helper_cpus;
  uint64_t fd_limit = 0, open_fds = 0, required_fds = 0, cgroup_memory_limit = 0;
  bool shared_cpu = false;
};
class ChunkServerConfigLoader {
 public:
  using Environment = std::function<std::optional<std::string>(std::string_view)>;
  static Result Parse(std::span<const std::string_view> arguments, ChunkServerConfig& output,
                      const Environment& environment = ReadEnvironment);
  static Result Validate(ChunkServerConfig& config);
  static Result AssignOnline(ChunkServerConfig&, std::string_view key, std::string_view value, bool host, bool metrics);
  static std::string OnlineText(const ChunkServerConfig&, bool host, bool metrics);
  static Result ValidateOnline(const ChunkServerConfig&);
  static std::string Describe(const ChunkServerConfig& config);
  static std::string Usage();
  static std::string_view BackendName(const ChunkServerConfig& config);
  static std::optional<std::string> ReadEnvironment(std::string_view name);

 private:
  static constexpr std::pair<ChunkIoEngine, std::string_view> kIoEngines[] = {
      {ChunkIoEngine::Automatic, "auto"},
      {ChunkIoEngine::SpdkAio, "spdk-aio"},
      {ChunkIoEngine::SpdkUring, "spdk-uring"},
      {ChunkIoEngine::PhotonUring, "photon-uring"}};
  static std::string_view IoEngineName(ChunkIoEngine engine);
  enum class Key;
  struct Option;
  static std::span<const Option> Options();
  static Result Assign(ChunkServerConfig&, Key, std::string_view);
  static Result ResolveStorage(ChunkServerConfig&);
  static bool IsOnline(Key, bool host, bool metrics);
  static std::string Value(const ChunkServerConfig&, Key);
};
// Backend entry validation is shared by the host and direct ChunkFS users.
class SpdkOptionsValidator {
 public:
  static Result Validate(const SpdkChunkOptions&, bool require_disk_identity = true);
  static uint64_t ReservationBytes(const SpdkChunkOptions&);
  static uint64_t LogicalCapacity(const SpdkChunkOptions&);
};
}  // namespace kyte::v2::local
