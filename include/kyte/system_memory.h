#pragma once
#include <cstdint>
#include <filesystem>
#include <optional>

namespace kyte {
class SystemMemory {
 public:
  enum class Cgroup { Legacy, Unified };
  // Smallest finite limit from the process's memory cgroup and its parents. Empty means none was readable.
  static std::optional<uint64_t> CgroupLimitBytes(Cgroup hierarchy,
                                                  const std::filesystem::path& root = "/sys/fs/cgroup",
                                                  const std::filesystem::path& membership = "/proc/self/cgroup");
  // Startup snapshot of the smaller of physical RAM and the cgroup ceiling. Empty means both were unavailable.
  static std::optional<uint64_t> DeploymentLimitBytes();
};
}  // namespace kyte
