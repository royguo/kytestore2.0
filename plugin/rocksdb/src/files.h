#pragma once
#include <rocksdb/file_system.h>

#include "catalog.h"
#include "secondary_wal.h"

namespace kytestore_rocksdb {
IOStatus OpenSequential(Catalog& catalog, kytestore::BlobId id, std::unique_ptr<rocksdb::FSSequentialFile>* out,
                        std::shared_ptr<SecondaryWal> wal = {});
IOStatus OpenRandom(Catalog& catalog, kytestore::BlobId id, std::unique_ptr<rocksdb::FSRandomAccessFile>* out);
IOStatus OpenWriter(Catalog& catalog, kytestore::BlobId id, const rocksdb::FileOptions& options,
                    std::unique_ptr<rocksdb::FSWritableFile>* out);
}  // namespace kytestore_rocksdb
