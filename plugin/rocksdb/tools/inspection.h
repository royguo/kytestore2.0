#pragma once

#include "kytestore_rocksdb/database.h"

namespace kytestore_rocksdb {
inline constexpr char kInspectionFs[] = "kyte-inspection";
inline constexpr char kInspectionLog[] = "/kyte-inspection-log";
inline constexpr char kInspectionSeeds[] = "KYTE_ROCKSDB_INSPECTION_SEEDS";
inline constexpr char kInspectionDirectory[] = "KYTE_ROCKSDB_INSPECTION_DIRECTORY";
inline constexpr char kInspectionNamespaceId[] = "KYTE_ROCKSDB_INSPECTION_NAMESPACE_ID";
inline constexpr char kInspectionOwner[] = "KYTE_ROCKSDB_INSPECTION_OWNER";

// Run the packaged upstream tool while a Secondary registration protects its files.
int Inspect(const Connection& connection, int argc, char** argv);
}  // namespace kytestore_rocksdb
