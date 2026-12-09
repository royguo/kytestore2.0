#pragma once

#include "../../tests/ut/common/metaserver_open_fixture.h"

namespace kytestore::benchmarks::metaserver {
// Emit one actual FDB writer-transaction size per supported layout and sampled mapping cardinality.
void MeasureOpenSizes(tests::meta_fixture::Fixture&, kyte::meta::MetadataStore&, size_t page_size);
}  // namespace kytestore::benchmarks::metaserver
