#include "metastore/provider.h"
#include "rootserver/store.h"
#ifdef KYTE_ROOT_SQL
#include "rootserver/sql/store.h"
#endif
#ifdef KYTE_WITH_FDB
#include "metastore/fdb/provider.h"
#endif

namespace kyte::metastore {
Result Provider::Open(const MetaStoreOptions& options, uint64_t cluster, std::unique_ptr<root::RootStore>& out) {
  if (!cluster) return {Code::kInvalidArgument, "RootServer requires a nonzero cluster ID"};
  if (auto s = options.Validate(); !s.ok()) return s;
#ifdef KYTE_WITH_FDB
  if (options.backend == "fdb") return fdb::OpenRoot(options, cluster, out);
#endif
#ifdef KYTE_ROOT_SQL
  if (options.DriverAvailable()) {
    out = std::make_unique<root::SqlRootStore>(options, cluster);
    return {};
  }
#endif
  return {Code::kUnsupported, "metastore driver is not built: " + options.backend};
}
}  // namespace kyte::metastore
