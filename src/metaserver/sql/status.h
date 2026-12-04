#pragma once

#include "kyte/meta/store.h"
#include "kyte/metastore/sql.h"

namespace kyte::meta::sql {
inline Status StorageStatus(metastore::Result result) {
  // A missing database object indicates an unavailable schema. Only a successful lookup can prove absence.
  if (result.code == metastore::Code::kNotFound) {
    result.cause = result.code;
    result.code = metastore::Code::kUnavailable;
  }
  return {static_cast<kytestore_status_t>(result.code), std::move(result.message),
          static_cast<kytestore_status_t>(result.cause)};
}

inline void Require(metastore::Result result) {
  if (!result.ok()) throw StoreFailure{StorageStatus(std::move(result))};
}
}  // namespace kyte::meta::sql
