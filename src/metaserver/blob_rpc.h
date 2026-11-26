#pragma once

#include "kyte/meta/service.h"
#include "kyte/protocol/meta_io.h"

namespace kyte::meta {
class BlobRpc {
 public:
  static Status ReadWorkMetrics(uint64_t namespace_id, const root::ChunkServerEndpoint&, std::string&);
  static void Serve(int fd, const protocol::ControlFrame::Frame&, Service*, uint64_t scope,
                    const v2::local::IoDeadline&);
};
}  // namespace kyte::meta
