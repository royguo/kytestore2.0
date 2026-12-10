#pragma once
#include "chunkserver/chunk_types.h"
#include "transport/chunk_socket.h"
#include "transport/rdma/direct.h"

namespace kytestore::wire::rdma {
// Transfer only the logical bytes. The caller retains the physical storage loans until every WQE has completed.
Placement TransferPages(ChunkStream socket, const Descriptor& descriptor, const kyte::v2::local::ChunkBuffer& pages,
                        bool pull, const kyte::v2::local::IoDeadline& deadline);
}  // namespace kytestore::wire::rdma
