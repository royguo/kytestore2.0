#pragma once
#include <memory>

#include "metastore/options.h"

namespace kyte::root {
class RootStore;
}
namespace kyte::meta {
class MetadataStore;
}
namespace kyte::metastore {
// Both control services resolve their configured driver at this boundary. The owning service
// supplies its scope and works exclusively against its catalog contract after startup.
class Provider {
 public:
  static Result Open(const MetaStoreOptions&, uint64_t cluster, std::unique_ptr<root::RootStore>&);
  static Result Open(const MetaStoreOptions&, uint64_t cluster_id, unsigned claim_workers,
                     std::unique_ptr<meta::MetadataStore>&);
};
}  // namespace kyte::metastore
