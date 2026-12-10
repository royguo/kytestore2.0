#include "transport/rdma/chunk_payload.h"

#include <photon/thread/thread.h>

#include "transport/chunk_wire_trace.h"
#include "transport/rdma/connection.h"

namespace kytestore::wire::rdma {
Placement TransferPages(ChunkStream socket, const Descriptor& descriptor, const kyte::v2::local::ChunkBuffer& pages,
                        bool pull, const Deadline& deadline) {
  using kyte::v2::local::Page;
  const auto started = socket.wire ? SystemUtil::MonotonicNanos() : 0;
  auto& conn = *static_cast<Connection*>(socket.stream);
  auto result = Placement::Complete;
  RemoteCursor remote{descriptor};
  const size_t owned = pages.page_count - size_t(bool(pages.read_tail));
  for (size_t first = 0; first < pages.page_count;) {
    std::array<iovec, kPlacementPages> parts;
    size_t count = 1;
    iovec backing{const_cast<Page*>(&pages.At(first)), sizeof(Page)};
    memory::DmaMappingSlot* slot = nullptr;
    if (first < owned) {
      const auto& block = pages.blocks[first / pages.block_pages];
      count = std::min({parts.size(), owned - first, block.count - first % pages.block_pages});
      backing.iov_len = count * sizeof(Page);
      if (block.mapping && block.allocation_bytes <= parts.size() * sizeof(Page)) {
        slot = block.mapping;
        backing = {block.data, block.allocation_bytes};
      }
    }
    for (size_t i = 0; i < count; ++i) {
      const auto slice = pages.Payload(first + i);
      parts[i] = {const_cast<char*>(slice.data()), slice.size()};
    }
    result = conn.Transfer(remote, backing, slot, std::span(parts).first(count), pull, deadline);
    if (result != Placement::Complete) break;
    first += count;
    if (first < pages.page_count) photon::thread_yield();
  }
  ChunkWireTrace::PlacementFinished(socket, started, result == Placement::Failed ? errno : 0);
  return result;
}
}  // namespace kytestore::wire::rdma
