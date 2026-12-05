#pragma once

#include <cassert>
#include <iostream>

#include "metaserver/sql_store.h"

namespace kytestore::tests {
inline void Ok(const auto& status) {
  if (!status.ok()) std::cerr << status.message << '\n';
  assert(status.ok());
}
void TransactionContract(kyte::meta::SqlMetadataStore&, kyte::meta::SqlMetadataStore&, const kyte::meta::Call&);
}  // namespace kytestore::tests
