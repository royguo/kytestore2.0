#include "metaserver/store.h"
#include "metastore/provider.h"
#ifdef KYTE_META_SQL
#include "metaserver/sql_store.h"
#endif
#ifdef KYTE_WITH_FDB
#include "metastore/fdb/provider.h"
#endif

namespace kyte::metastore {
Result Provider::Open(const MetaStoreOptions& options, uint64_t cluster_id, unsigned workers,
                      std::unique_ptr<meta::MetadataStore>& out) {
  if (!cluster_id) return {Code::kInvalidArgument, "MetaServer requires a nonzero cluster ID"};
  if (auto s = options.Validate(); !s.ok()) return s;
#ifdef KYTE_WITH_FDB
  if (options.backend == "fdb") return fdb::OpenCatalog(options, cluster_id, out);
#endif
#ifdef KYTE_META_SQL
  if (options.DriverAvailable()) {
    out = std::make_unique<meta::SqlMetadataStore>(options, cluster_id, workers);
    return {};
  }
#endif
  return {Code::kUnsupported, "metastore driver is not built: " + options.backend};
}
}  // namespace kyte::metastore
