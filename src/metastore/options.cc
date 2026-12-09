#include "metastore/options.h"

#include <charconv>

#include "common/settings.h"
#include "common/system_util.h"

namespace kyte::metastore {
bool MetaStoreOptions::DriverAvailable() const noexcept {
#ifdef KYTE_WITH_FDB
  if (backend == "fdb") return true;
#endif
#ifdef KYTE_WITH_POSTGRES
  if (backend == "postgres") return true;
#endif
#ifdef KYTE_WITH_MYSQL
  if (backend == "mysql") return true;
#endif
  return false;
}
std::string_view MetaStoreOptions::EnvironmentPrefix() const noexcept {
  if (backend == "fdb") return "KYTE_FDB_";
  return backend == "mysql" ? "KYTE_MYSQL_" : "KYTE_PG_";
}
Result MetaStoreOptions::Validate() const {
  if (backend == "fdb") {
    if (cluster_file.empty() || cluster_file.find('\0') != std::string::npos || !io_timeout_seconds)
      return {Code::kInvalidArgument, "FDB requires metastore-cluster-file and a positive I/O timeout"};
    return {};
  }
  if (backend != "postgres" && backend != "mysql") return {Code::kUnsupported, "unsupported metastore backend"};
  for (const auto* value : {&host, &database, &user, &password, &tls_ca})
    if (value->find('\0') != std::string::npos) return {Code::kInvalidArgument, "NUL in metastore connection option"};
  if (host.empty() || database.empty() || user.empty() || !Port() || !pool_size || pool_wait.count() <= 0 ||
      !io_timeout_seconds)
    return {Code::kInvalidArgument, "metastore requires an endpoint, database, user, positive pool size and timeouts"};
  return {};
}
Result MetaStoreOptions::FromEnvironment(MetaStoreOptions& out) { return FromSettings({}, out); }
Result MetaStoreOptions::FromSettings(const config::Settings& settings, MetaStoreOptions& out) {
  MetaStoreOptions value;
  if (auto backend = settings.Find("metastore-backend", "KYTE_METASTORE_BACKEND")) value.backend = *backend;
  const std::string env(value.EnvironmentPrefix());
  config::Settings::Values remaining;
  for (const auto* source : {&settings.file, &settings.flags})
    for (const auto& [key, _] : *source)
      if (key.starts_with("metastore-") && key != "metastore-backend") remaining.try_emplace(key);
  auto find = [&](const char* key, const char* suffix) {
    remaining.erase(key);
    return settings.Find(key, (env + suffix).c_str());
  };
  auto string_option = [&](const char* key, const char* suffix, std::string& member) {
    if (auto text = find(key, suffix)) member = *text;
  };
  auto number = [&](const char* key, const char* suffix, auto& member) {
    const auto text = find(key, suffix);
    if (!text) return true;
    auto parsed = std::from_chars(text->data(), text->data() + text->size(), member);
    return parsed.ec == std::errc{} && parsed.ptr == text->data() + text->size();
  };
  if (value.backend == "fdb") {
    string_option("metastore-cluster-file", "CLUSTER_FILE", value.cluster_file);
    if (!number("metastore-io-timeout-seconds", "IO_TIMEOUT_SECONDS", value.io_timeout_seconds))
      return {Code::kInvalidArgument, "invalid FDB timeout"};
  } else {
    string_option("metastore-host", "HOST", value.host);
    string_option("metastore-database", "DATABASE", value.database);
    string_option("metastore-user", "USER", value.user);
    string_option("metastore-password", "PASSWORD", value.password);
    string_option("metastore-tls-ca", "TLS_CA", value.tls_ca);
    if (auto port = find("metastore-port", "PORT")) {
      uint64_t n = 0;
      if (!kytestore::SystemUtil::ParseUnsigned(*port, n) || !n || n > UINT16_MAX)
        return {Code::kInvalidArgument, "invalid metastore port"};
      value.port = n;
    }
    uint32_t wait = value.pool_wait.count();
    if (!number("metastore-pool-size", "POOL_SIZE", value.pool_size) ||
        !number("metastore-pool-wait-ms", "POOL_WAIT_MS", wait) ||
        !number("metastore-io-timeout-seconds", "IO_TIMEOUT_SECONDS", value.io_timeout_seconds))
      return {Code::kInvalidArgument, "invalid numeric metastore connection option"};
    value.pool_wait = std::chrono::milliseconds(wait);
  }
  if (!remaining.empty()) return {Code::kInvalidArgument, "unknown option: " + remaining.begin()->first};
  auto result = value.Validate();
  if (result.ok()) out = std::move(value);
  return result;
}
}  // namespace kyte::metastore
