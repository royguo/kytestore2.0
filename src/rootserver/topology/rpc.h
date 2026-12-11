#pragma once
#include "common/io_deadline.h"
#include "rootserver/store.h"
#include "rootserver/topology/wire.h"
namespace kyte::root::topology {
void Serve(int fd, const Wire::Frame&, RootStore*, uint64_t cluster, const v2::local::IoDeadline&);
}  // namespace kyte::root::topology
