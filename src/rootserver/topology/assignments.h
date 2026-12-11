#pragma once
#include "protocol/topology/resources.h"
#include "rootserver/topology/directory.h"

namespace kyte::root::resources {
class Directory {
 public:
  // The provider commits the revision, owner changes and request receipt in one serializable transaction.
  static std::string Prefix(const Request&);
  static Result Apply(topology::Rows&, const Request&, Reply&);
};
}  // namespace kyte::root::resources
