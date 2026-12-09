#pragma once
#include <rocksdb/file_system.h>

#include "catalog.h"

namespace kytestore_rocksdb {
std::shared_ptr<rocksdb::FileSystem> NewFileSystem(std::shared_ptr<Catalog> catalog, Mode mode);
}  // namespace kytestore_rocksdb
