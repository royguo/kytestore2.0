#include "rootserver/store.h"
#ifdef KYTE_ROOT_SQL
#include "sql/store.h"
#endif

namespace kyte::root {
Result RootStore::Open(const metastore::MetaStoreOptions& options, uint64_t cluster_id,
                       std::unique_ptr<RootStore>& out) {
  if (!cluster_id) return {Code::kInvalidArgument, "RootServer requires a nonzero cluster ID"};
  auto status = options.Validate();
  if (!status.ok()) return status;
#ifdef KYTE_ROOT_SQL
  out = std::make_unique<SqlRootStore>(options, cluster_id);
  return {};
#else
  (void)out;
  return {Code::kUnsupported, "RootServer requires a SQL backend (KYTE_ENABLE_POSTGRES or KYTE_ENABLE_MYSQL)"};
#endif
}
}  // namespace kyte::root
