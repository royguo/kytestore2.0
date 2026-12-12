#pragma once
#include <rocksdb/file_system.h>

#include "catalog.h"
#include "secondary_wal.h"

namespace kytestore_rocksdb {
std::shared_ptr<rocksdb::FileSystem> NewFileSystem(std::shared_ptr<Catalog> catalog, Mode mode,
                                                   std::shared_ptr<SecondaryWal> wal = {});
}  // namespace kytestore_rocksdb
