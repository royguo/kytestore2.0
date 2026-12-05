#pragma once
#include <sched.h>

#include <array>
#include <filesystem>
#include <optional>

#include "service/chunkserver_config.h"
namespace kyte::v2::local {
class ProcessResources {
 public:
  ProcessResources() = default;
  ~ProcessResources();
  ProcessResources(const ProcessResources&) = delete;
  ProcessResources& operator=(const ProcessResources&) = delete;
  // Read-only: no disk formatting, directory creation or affinity changes.
  static Result Inspect(ChunkServerConfig&, ProcessResourceReport&);
  // Smallest visible cgroup v2 memory.max in bytes, or empty when no finite limit is available.
  static std::optional<uint64_t> CgroupMemoryLimit(const std::filesystem::path& root = "/sys/fs/cgroup",
                                                   const std::filesystem::path& membership = "/proc/self/cgroup");
  static std::string Describe(const ProcessResourceReport&);
  Result Apply(const ChunkServerConfig&, const ProcessResourceReport&);

 private:
  static int CpuNode(unsigned cpu);
  static Result InspectStorage(ChunkServerConfig&);
  cpu_set_t original_cpus_{};
  bool affinity_changed_ = false, numa_changed_ = false, helpers_configured_ = false;
  int original_policy_ = 0;
  std::array<unsigned long, 1024 / (8 * sizeof(unsigned long))> original_nodes_{};
};
}  // namespace kyte::v2::local
