#pragma once
#include "metastore/provider.h"

namespace kyte::metastore::fdb {
Result OpenRoot(const MetaStoreOptions&, uint64_t, std::unique_ptr<root::RootStore>&);
Result OpenCatalog(const MetaStoreOptions&, uint64_t, std::unique_ptr<meta::MetadataStore>&);
}  // namespace kyte::metastore::fdb
