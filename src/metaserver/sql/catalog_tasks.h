#pragma once

#include "metaserver/store.h"
#include "metastore/sql.h"

namespace kyte::meta::sql {
// PostgreSQL catalog and GC tasks use natural object keys. The scheduling time can change while an
// object is being processed. Exact point operations must therefore also match the observed due time.
class CatalogTasks {
 public:
  static bool Owns(Table table);
  static std::span<const metastore::SqlTable> Tables();
  static metastore::Result Find(metastore::SqlSession&, uint64_t cluster_id, const StoreKey&, std::string_view lock,
                                std::optional<StoreRow>&);
  static metastore::Result Range(metastore::SqlSession&, uint64_t cluster_id, const StoreKey&, const StoreKey&,
                                 size_t limit, bool reverse, std::string_view lock, StorePage&);
  static metastore::Result Write(metastore::SqlSession&, uint64_t cluster_id, const StoreKey&, const StoreRow&,
                                 bool replace, uint64_t& affected);
  static metastore::Result InsertNew(metastore::SqlSession&, uint64_t cluster_id,
                                     std::span<const StorePage::value_type>, uint64_t& affected);
  static metastore::Result Remove(metastore::SqlSession&, uint64_t cluster_id, const StoreKey&, uint64_t& affected);
  static metastore::Result Reschedule(metastore::SqlSession&, uint64_t cluster_id, const StoreKey& old_key,
                                      const StoreKey& new_key, uint64_t progress, uint64_t& affected);
  static bool CloseIdleSession(metastore::SqlSession&, uint64_t cluster_id, uint64_t id, const SessionRecord& closed);
  static std::vector<uint64_t> CollectIdleSessions(metastore::SqlSession&, uint64_t cluster_id, uint64_t now,
                                                   const StorePage& due);
};
}  // namespace kyte::meta::sql
