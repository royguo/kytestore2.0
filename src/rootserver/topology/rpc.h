#pragma once
#include "common/io_deadline.h"
#include "protocol/topology/resource_wire.h"
#include "protocol/topology/wire.h"
#include "rootserver/store.h"
namespace kyte::root::topology {
void Serve(int fd, const Wire::Frame&, RootStore*, uint64_t cluster, const v2::local::IoDeadline&);
}  // namespace kyte::root::topology
namespace kyte::root::resources {
void Serve(int fd, const Wire::Frame&, RootStore*, uint64_t cluster, const v2::local::IoDeadline&);
}  // namespace kyte::root::resources
