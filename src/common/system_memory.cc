#include "kyte/system_memory.h"

#include <unistd.h>

#include <algorithm>
#include <climits>
#include <fstream>

#include "kytestore/system_util.h"

namespace kyte {
std::optional<uint64_t> SystemMemory::CgroupLimitBytes(Cgroup hierarchy, const std::filesystem::path& root,
                                                       const std::filesystem::path& membership) {
  const bool unified = hierarchy == Cgroup::Unified;
  const auto mount = unified ? root : root / "memory";
  std::filesystem::path relative;
  std::ifstream groups(membership);
  std::string line;
  while (std::getline(groups, line)) {
    const auto first = line.find(':');
    if (first == line.npos) continue;
    const auto last = line.find(':', first + 1);
    if (last == line.npos || last + 1 == line.size() || line[last + 1] != '/') continue;
    if (unified ? !line.starts_with("0::")
                : ("," + line.substr(first + 1, last - first - 1) + ",").find(",memory,") == line.npos)
      continue;
    relative = std::filesystem::path(line.substr(last + 1)).lexically_normal().relative_path();
    break;
  }
  // A container can see its own cgroup at the mount root. Always visit the root, including when a child is missing.
  const long page = ::sysconf(_SC_PAGESIZE);
  // A v1 hierarchy represents an unlimited budget as LONG_MAX rounded down to a whole page.
  const uint64_t unlimited = !unified && page > 0 ? uint64_t(LONG_MAX / page) * page : UINT64_MAX;
  uint64_t limit = unlimited;
  for (;;) {
    std::ifstream file(mount / relative / (unified ? "memory.max" : "memory.limit_in_bytes"));
    std::string value;
    uint64_t bytes;
    if (file >> value && kytestore::SystemUtil::ParseUnsigned(value, bytes)) limit = std::min(limit, bytes);
    if (relative.empty()) break;
    relative = relative.parent_path();
  }
  return limit == unlimited ? std::nullopt : std::optional(limit);
}

std::optional<uint64_t> SystemMemory::DeploymentLimitBytes() {
  static const auto bytes = [] {
    auto limit = std::min(CgroupLimitBytes(Cgroup::Unified).value_or(UINT64_MAX),
                          CgroupLimitBytes(Cgroup::Legacy).value_or(UINT64_MAX));
    const long pages = ::sysconf(_SC_PHYS_PAGES), page = ::sysconf(_SC_PAGESIZE);
    if (pages > 0 && page > 0 && uint64_t(pages) <= UINT64_MAX / uint64_t(page))
      limit = std::min(limit, uint64_t(pages) * uint64_t(page));
    return limit == UINT64_MAX ? std::nullopt : std::optional(limit);
  }();
  return bytes;
}
}  // namespace kyte
