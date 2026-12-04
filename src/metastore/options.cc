#include "kyte/metastore/options.h"

#include <charconv>
#include <cstdlib>

namespace kyte::metastore {
Result MetaStoreOptions::Validate() const {
  if (backend != "postgres" && backend != "mysql") return {Code::kUnsupported, "unsupported metastore backend"};
  for (const auto* value : {&host, &database, &user, &password, &tls_ca})
    if (value->find('\0') != std::string::npos) return {Code::kInvalidArgument, "NUL in metastore connection option"};
  if (host.empty() || database.empty() || user.empty() || !Port() || !pool_size || pool_wait.count() <= 0 ||
      !io_timeout_seconds)
    return {Code::kInvalidArgument, "metastore requires an endpoint, database, user, positive pool size and timeouts"};
  return {};
}
Result MetaStoreOptions::FromEnvironment(MetaStoreOptions& out) {
  MetaStoreOptions value;
  const auto string_option = [](const char* name, std::string& option) {
    if (auto* text = std::getenv(name)) option = text;
  };
  string_option("KYTE_METASTORE_BACKEND", value.backend);
  const bool postgres = value.backend == "postgres";
  string_option(postgres ? "KYTE_PG_HOST" : "KYTE_MYSQL_HOST", value.host);
  string_option(postgres ? "KYTE_PG_DATABASE" : "KYTE_MYSQL_DATABASE", value.database);
  string_option(postgres ? "KYTE_PG_USER" : "KYTE_MYSQL_USER", value.user);
  string_option(postgres ? "KYTE_PG_PASSWORD" : "KYTE_MYSQL_PASSWORD", value.password);
  string_option(postgres ? "KYTE_PG_TLS_CA" : "KYTE_MYSQL_TLS_CA", value.tls_ca);
  const auto number = [](const char* name, auto& option) {
    const char* text = std::getenv(name);
    if (!text) return true;
    const auto end = text + std::char_traits<char>::length(text);
    auto result = std::from_chars(text, end, option);
    return result.ec == std::errc{} && result.ptr == end;
  };
  uint32_t wait = static_cast<uint32_t>(value.pool_wait.count());
  const char* port_key = postgres ? "KYTE_PG_PORT" : "KYTE_MYSQL_PORT";
  if (std::getenv(port_key) && !number(port_key, value.port.emplace()))
    return {Code::kInvalidArgument, "invalid metastore port"};
  if (!number(postgres ? "KYTE_PG_POOL_SIZE" : "KYTE_MYSQL_POOL_SIZE", value.pool_size) ||
      !number(postgres ? "KYTE_PG_POOL_WAIT_MS" : "KYTE_MYSQL_POOL_WAIT_MS", wait) ||
      !number(postgres ? "KYTE_PG_IO_TIMEOUT_SECONDS" : "KYTE_MYSQL_IO_TIMEOUT_SECONDS", value.io_timeout_seconds))
    return {Code::kInvalidArgument, "invalid numeric metastore connection option"};
  value.pool_wait = std::chrono::milliseconds(wait);
  auto result = value.Validate();
  if (result.ok()) out = std::move(value);
  return result;
}
}  // namespace kyte::metastore
