#include "kyte/metastore/options.h"

#include <charconv>
#include <cstdlib>

namespace kyte::metastore {
Result MetaStoreOptions::Validate() const {
  if (backend != "mysql") return {Code::kUnsupported, "unsupported metastore backend"};
  for (const auto* value : {&host, &database, &user, &password, &tls_ca})
    if (value->find('\0') != std::string::npos) return {Code::kInvalidArgument, "NUL in MySQL connection option"};
  if (host.empty() || database.empty() || user.empty() || !port || !pool_size || pool_wait.count() <= 0 ||
      !io_timeout_seconds)
    return {Code::kInvalidArgument, "MySQL requires an endpoint, database, user, positive pool size and timeouts"};
  return {};
}
Result MetaStoreOptions::FromEnvironment(MetaStoreOptions& out) {
  MetaStoreOptions value;
  const auto string_option = [](const char* name, std::string& option) {
    if (auto* text = std::getenv(name)) option = text;
  };
  string_option("KYTE_METASTORE_BACKEND", value.backend);
  string_option("KYTE_MYSQL_HOST", value.host);
  string_option("KYTE_MYSQL_DATABASE", value.database);
  string_option("KYTE_MYSQL_USER", value.user);
  string_option("KYTE_MYSQL_PASSWORD", value.password);
  string_option("KYTE_MYSQL_TLS_CA", value.tls_ca);
  const auto number = [](const char* name, auto& option) {
    const char* text = std::getenv(name);
    if (!text) return true;
    const auto end = text + std::char_traits<char>::length(text);
    auto result = std::from_chars(text, end, option);
    return result.ec == std::errc{} && result.ptr == end;
  };
  uint32_t wait = static_cast<uint32_t>(value.pool_wait.count());
  if (!number("KYTE_MYSQL_PORT", value.port) || !number("KYTE_MYSQL_POOL_SIZE", value.pool_size) ||
      !number("KYTE_MYSQL_POOL_WAIT_MS", wait) || !number("KYTE_MYSQL_IO_TIMEOUT_SECONDS", value.io_timeout_seconds))
    return {Code::kInvalidArgument, "invalid numeric MySQL connection option"};
  value.pool_wait = std::chrono::milliseconds(wait);
  auto result = value.Validate();
  if (result.ok()) out = std::move(value);
  return result;
}
}  // namespace kyte::metastore
