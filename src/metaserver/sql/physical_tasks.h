#pragma once

#include <map>

#include "metaserver/store.h"
#include "metastore/sql.h"

namespace kyte::meta::sql {
// The PostgreSQL ticket owns its due time and Group membership. Project those indexes through
// the logical catalog API so the scheduler and GC see one transactional view of the same row.
class PhysicalTasks {
 public:
  using Cache = std::map<StoreKey, std::optional<StoreRow>>;

  PhysicalTasks(metastore::SqlSession& db, uint64_t cluster_id, MetadataStore::Access access, Cache& cache,
                size_t& read_bytes)
      : db_(db), cluster_id_(cluster_id), access_(access), cache_(cache), read_bytes_(read_bytes) {}
  std::vector<uint64_t> DiskGroups(std::span<const std::string_view>, uint64_t after, uint64_t ceiling,
                                   size_t limit) const;
  static const metastore::SqlTable& Schema();
  static bool IsProjection(const StoreKey&);
  static bool Owns(const StoreKey& key) { return key.table == Table::Work || IsProjection(key); }

  const StoreRow* Find(const StoreKey&) const;
  StorePage Range(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse, bool keys_only = false,
                  std::optional<unsigned> bucket = std::nullopt) const;
  void WriteRows(StorePage rows, bool replace);
  bool InsertIfAbsent(const StoreKey&, const StoreRow&);
  bool Remove(const StoreKey&);
  std::vector<StoreKey> Prefetch(std::span<const StoreKey> keys, bool skip_busy) const;

 private:
  enum class WriteMode { Insert, Replace, IfAbsent };
  uint64_t Write(std::span<const std::pair<StoreKey, StoreRow>>, WriteMode);
  bool Grant(std::span<const std::pair<StoreKey, StoreRow>>);
  void Complete(std::span<const std::pair<StoreKey, StoreRow>>);
  static uint64_t MemberId(const StoreKey&);
  std::string_view Lock(bool skip_busy = false) const;
  TaskRecord Read(const std::vector<std::optional<std::string>>&) const;

  metastore::SqlSession& db_;
  const uint64_t cluster_id_;
  const MetadataStore::Access access_;
  Cache& cache_;
  size_t& read_bytes_;
};
}  // namespace kyte::meta::sql
