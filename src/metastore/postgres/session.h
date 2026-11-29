#pragma once

#include "kyte/metastore/sql.h"

namespace kyte::metastore {
std::unique_ptr<SqlPool::Driver> OpenPostgresPool(const MetaStoreOptions&, PoolIsolation);
}  // namespace kyte::metastore
