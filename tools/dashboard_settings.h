#pragma once
#include <concepts>

#include "common/dashboard.h"
#include "common/settings.h"
#include "metastore/options.h"
namespace kytestore::tools {
// Read only resolved option values. Secret material must never enter a diagnostic snapshot.
class DashboardSettings {
 public:
  DashboardSettings(const kyte::config::Settings& settings, const kyte::metastore::MetaStoreOptions& db,
                    const kyte::dashboard::Options& dashboard, uint16_t bound)
      : settings_(settings) {
    Add("metastore-backend", db.backend, "KYTE_METASTORE_BACKEND");
    const std::string env(db.EnvironmentPrefix());
    if (!db.cluster_file.empty())
      Add("metastore-cluster-file", db.cluster_file, env + "CLUSTER_FILE");
    else {
      Add("metastore-host", db.host, env + "HOST");
      Add("metastore-user", db.user, env + "USER");
      Add("metastore-database", db.database, env + "DATABASE");
      Add("metastore-password", Secret(db.password), env + "PASSWORD");
      Add("metastore-port", db.Port(), env + "PORT");
      Add("metastore-tls-ca", Secret(db.tls_ca), env + "TLS_CA");
      Add("metastore-pool-size", db.pool_size, env + "POOL_SIZE");
      Add("metastore-pool-wait-ms", db.pool_wait.count(), env + "POOL_WAIT_MS");
    }
    Add("metastore-io-timeout-seconds", db.io_timeout_seconds, env + "IO_TIMEOUT_SECONDS");
    Add(kyte::dashboard::Options::kAddress, dashboard.address);
    Add(kyte::dashboard::Options::kPort, dashboard.port ? std::to_string(*dashboard.port) : "disabled");
    Add(kyte::dashboard::Options::kLog, dashboard.log_file.empty() ? "auto" : dashboard.log_file);
    rows_.push_back({"rpc-bound-port", std::to_string(bound), "runtime"});
  }
  void Add(std::string_view name, std::string_view value, std::string env = {}) {
    auto source = settings_.flags.contains(name)             ? "command-line"
                  : !env.empty() && std::getenv(env.c_str()) ? "environment"
                  : settings_.file.contains(name)            ? "file"
                                                             : "default";
    rows_.push_back({std::string(name), std::string(value), source});
  }
  template <std::integral T>
  void Add(std::string_view name, T value, std::string env = {}) {
    Add(name, std::to_string(value), std::move(env));
  }
  static const char* Secret(std::string_view value) { return value.empty() ? "unset" : "configured (redacted)"; }
  std::vector<kyte::dashboard::Setting> Take() { return std::move(rows_); }

 private:
  const kyte::config::Settings& settings_;
  std::vector<kyte::dashboard::Setting> rows_;
};
}  // namespace kytestore::tools
