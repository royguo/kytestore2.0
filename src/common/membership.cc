#include "kyte/root/membership.h"
#include "kytestore/system_util.h"
#include <arpa/inet.h>

namespace kyte::root {
Result MembershipPolicy::CheckHeartbeat(const ChunkServerReport& report, uint64_t previous_sn, uint64_t previous_period) {
  if (report.heartbeat_sn < previous_sn || (report.heartbeat_sn == previous_sn && report.interval_seconds != previous_period))
    return {Code::kConflict, "stale heartbeat or changed period in a retry"};
  return {};
}
Result MembershipPolicy::Validate(const ChunkServerReport& r) {
  in_addr addr{};
  if (!kytestore::SystemUtil::ValidStorageId(r.node_id) || !kytestore::SystemUtil::ValidStorageId(r.disk_ids.front()) || (!r.attempt_id.empty() && !kytestore::SystemUtil::ValidStorageId(r.attempt_id)) ||
      !r.endpoint.port || r.endpoint.ip.find('\0') != std::string::npos ||
      inet_pton(AF_INET, r.endpoint.ip.c_str(), &addr) != 1 || addr.s_addr == INADDR_ANY ||
      !r.heartbeat_sn || !r.interval_seconds || r.interval_seconds > LeasePolicy::kMaxIntervalSeconds)
    return {Code::kInvalidArgument, "invalid membership report"};
  return {};
}
bool MembershipPolicy::Conflicts(const ChunkServerReport& r, std::string_view disk, const ChunkServerEndpoint& old) {
  return old.ip != r.endpoint.ip || (disk == r.disk_ids.front() && old.port != r.endpoint.port);
}
Result MembershipPolicy::CheckSession(uint64_t requested, uint64_t current, bool same_endpoint) {
  if (!current || requested != current || !same_endpoint) return {Code::kConflict, "membership session superseded"};
  return {};
}
Result MembershipPolicy::ParseEndpoints(std::string_view list, std::vector<ChunkServerEndpoint>& out) {
  std::vector<ChunkServerEndpoint> parsed;
  while (!list.empty()) {
    auto comma = list.find(',');
    auto entry = list.substr(0, comma);
    auto colon = entry.find(':');
    uint64_t port = 0;
    auto host = entry.substr(0, colon);
    if (colon == entry.npos || host.empty() || host.size() > 253 ||
        host.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-") != host.npos ||
        !kytestore::SystemUtil::ParseUnsigned(entry.substr(colon + 1), port) || !port || port > UINT16_MAX ||
        (comma != list.npos && comma + 1 == list.size()) || parsed.size() >= 32)
      return {Code::kInvalidArgument, "rootserver-endpoints requires up to 32 comma-separated host:port entries"};
    parsed.push_back({std::string(host), static_cast<uint16_t>(port)});
    if (comma == list.npos) break;
    list.remove_prefix(comma + 1);
  }
  out = std::move(parsed);
  return {};
}
}  // namespace kyte::root
