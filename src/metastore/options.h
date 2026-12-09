#pragma once

#include <chrono>
#include <optional>
#include <string>

#include "metastore/schema.h"

namespace kyte::config {
class Settings;
}

namespace kyte::metastore {
// Each pool connects to one writable endpoint and one database namespace.
struct MetaStoreOptions {
  static constexpr uint16_t kPostgresPort = 5432, kMysqlPort = 3306;
  std::string backend = "fdb";  // Default provider for both control services. SQL providers require an explicit choice.
  std::string host = "127.0.0.1";             // Database server address.
  std::string database;                       // Schema containing this component's tables.
  std::string user;                           // Database account name.
  std::string password;                       // Database account credential.
  std::string tls_ca;                         // CA file for validating the server certificate.
  std::optional<uint16_t> port;               // Explicit TCP port. An omitted port selects the driver default.
  unsigned pool_size = 8;                     // Maximum pooled connections.
  std::chrono::milliseconds pool_wait{2000};  // Maximum time to wait for a pool slot.
  unsigned io_timeout_seconds = 3;            // Socket I/O timeout in seconds.
  uint16_t Port() const noexcept { return port.value_or(backend == "mysql" ? kMysqlPort : kPostgresPort); }
  std::string cluster_file;  // FDB cluster connection file. Required for the FDB driver.
  bool DriverAvailable() const noexcept;
  std::string_view EnvironmentPrefix() const noexcept;
  Result Validate() const;
  static Result FromEnvironment(MetaStoreOptions&);
  static Result FromSettings(const config::Settings&, MetaStoreOptions&);
};
}  // namespace kyte::metastore
