#pragma once

#include <chrono>
#include <string>

#include "kyte/metastore/schema.h"

namespace kyte::metastore {
// Each pool connects to one writable endpoint and one database namespace.
struct MetaStoreOptions {
  std::string backend = "mysql";
  std::string host = "127.0.0.1", database, user, password, tls_ca;
  uint16_t port = 3306;
  unsigned pool_size = 8;
  std::chrono::milliseconds pool_wait{2000};
  unsigned io_timeout_seconds = 3;
  Result Validate() const;
  static Result FromEnvironment(MetaStoreOptions&);
};
}  // namespace kyte::metastore
