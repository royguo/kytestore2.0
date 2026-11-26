#pragma once

#include <chrono>
#include <string>

#include "kyte/metastore/schema.h"

namespace kyte::metastore {
// Each pool connects to one writable endpoint and one database namespace.
struct MetaStoreOptions {
  std::string backend = "mysql";              // Selected storage backend.
  std::string host = "127.0.0.1";             // Database server address.
  std::string database;                       // Schema containing this component's tables.
  std::string user;                           // Database account name.
  std::string password;                       // Database account credential.
  std::string tls_ca;                         // CA file for validating the server certificate.
  uint16_t port = 3306;                       // Database TCP port.
  unsigned pool_size = 8;                     // Maximum pooled connections.
  std::chrono::milliseconds pool_wait{2000};  // Maximum time to wait for a pool slot.
  unsigned io_timeout_seconds = 3;            // Socket I/O timeout in seconds.
  Result Validate() const;
  static Result FromEnvironment(MetaStoreOptions&);
};
}  // namespace kyte::metastore
