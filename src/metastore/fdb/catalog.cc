#include "metastore/fdb/catalog.h"

#include "metastore/fdb/provider.h"
namespace kyte::metastore::fdb {
Result OpenCatalog(const MetaStoreOptions& options, uint64_t cluster_id,
                   std::unique_ptr<meta::MetadataStore>& out) try {
  out = std::make_unique<Catalog>(cluster_id, Database::Scope(cluster_id), options.cluster_file,
                                  options.io_timeout_seconds, true);
  return {};
} catch (const Failure& error) {
  return error.status;
}
}  // namespace kyte::metastore::fdb
