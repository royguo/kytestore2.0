#pragma once

#include "kyte/metastore/options.h"
#include "kyte/root/membership.h"
#include <memory>

namespace kyte::root {
// The service owns the membership contract. Each adapter owns its physical schema.
class RootStore : public Membership {
 public:
  enum class SchemaAction { Check, Apply };
  virtual Result Schema(SchemaAction) = 0;
  static Result Open(const metastore::MetaStoreOptions&, std::unique_ptr<RootStore>&);
};
}  // namespace kyte::root
