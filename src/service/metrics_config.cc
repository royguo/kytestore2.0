#include <arpa/inet.h>

#include <algorithm>

#include "common/system_util.h"
#include "service/metrics_types.h"

namespace kyte::v2::local {
Result MetricsConfig::Validate(const MetricsOptions& o) {
  if (!ValidInterval(o.interval_seconds) || !o.timeout_ms || o.timeout_ms > 5000)
    return {Code::kInvalidArgument, "metrics interval must be 1..86400 seconds; timeout must be 1..5000 ms"};
  const auto label = [](const std::string& value) {
    return value.size() <= 128 &&
           std::all_of(value.begin(), value.end(), [](unsigned char c) { return c >= 32 && c < 127; });
  };
  if (o.cluster.empty() || !label(o.cluster) || !label(o.node))
    return {Code::kInvalidArgument,
            "metrics labels require at most 128 printable ASCII characters; cluster cannot be empty"};
  const auto escaped_bytes = [](const std::string& value) {
    size_t bytes = value.size();
    for (char c : value)
      if (c == '"' || c == '\\') ++bytes;
    return bytes;
  };
  if (escaped_bytes(o.cluster) + (o.node.empty() ? 128 : escaped_bytes(o.node)) > 256)
    return {Code::kInvalidArgument, "escaped metrics cluster/node labels exceed 256-byte budget"};
  if (o.bearer_token_file.size() > 4096 || o.ca_file.size() > 4096)
    return {Code::kInvalidArgument, "metrics credential path too long"};
  if (o.remote_write_url.empty()) {
    if (!o.bearer_token_file.empty() || !o.ca_file.empty())
      return {Code::kInvalidArgument, "metrics credentials require a remote-write URL"};
    return {};
  }
  std::string_view url = o.remote_write_url;
  if (url.size() > 2048 || url.find_first_of("\r\n\t @#") != url.npos ||
      std::any_of(url.begin(), url.end(), [](unsigned char c) { return c < 33 || c > 126; }))
    return {Code::kInvalidArgument, "invalid metrics URL; use separate authentication configuration"};
  if (url.starts_with("https://"))
    url.remove_prefix(8);
  else if (url.starts_with("http://"))
    url.remove_prefix(7);
  else
    return {Code::kInvalidArgument, "metrics URL requires http:// or https://"};
  const auto slash = url.find('/');
  if (slash == url.npos || !slash) return {Code::kInvalidArgument, "metrics URL requires a host and receiver path"};
  auto host = url.substr(0, slash);
  size_t colon = host.npos;
  if (host.front() == '[') {
    const auto end = host.find(']');
    in6_addr parsed{};
    if (end == host.npos || ::inet_pton(AF_INET6, std::string(host.substr(1, end - 1)).c_str(), &parsed) != 1 ||
        (end + 1 < host.size() && host[end + 1] != ':'))
      return {Code::kInvalidArgument, "invalid metrics IPv6 address"};
    if (end + 1 < host.size()) colon = end + 1;
  } else {
    colon = host.find(':');
    const auto name = host.substr(0, colon);
    if (name.empty() || name.size() > 253 || !std::all_of(name.begin(), name.end(), [](unsigned char c) {
          return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' ||
                 c == '_';
        }))
      return {Code::kInvalidArgument, "invalid metrics hostname"};
  }
  if (colon != host.npos) {
    uint64_t port = 0;
    if (!kytestore::SystemUtil::ParseUnsigned(host.substr(colon + 1), port) || !port || port > 65535)
      return {Code::kInvalidArgument, "invalid metrics URL port"};
  }
  if (!o.ca_file.empty() && !o.remote_write_url.starts_with("https://"))
    return {Code::kInvalidArgument, "metrics CA requires https://"};
  return {};
}
}  // namespace kyte::v2::local
