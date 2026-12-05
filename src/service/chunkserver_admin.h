#pragma once
#include <memory>
#include <string>
#include <string_view>

#include "service/chunkserver_config.h"
#include "transport/photon_chunk.h"
namespace kyte::v2::local {
class ChunkServerMetricsReporter;
// Owner-thread-only online parameter endpoint. IPv4 loopback only, no auth.
// One bounded HTTP request per connection. Port is startup-only (0 = ephemeral).
class ChunkServerAdminEndpoint {
 public:
  explicit ChunkServerAdminEndpoint(PhotonChunkServer& service, ChunkServerAdminOptions options = {},
                                    ChunkServerMetricsReporter* metrics = nullptr);
  using HostUpdate = std::function<Result(const ChunkServerConfig& before, const ChunkServerConfig& after)>;
  void BindHost(const ChunkServerConfig&, HostUpdate, std::function<void(const ChunkServerConfig&)> committed = {});
  ~ChunkServerAdminEndpoint();
  Result Start(uint16_t port = 0);
  void Stop();
  uint16_t port() const;
  // Internal configuration command parser shared by HTTP and focused tests.
  // Not a network protocol. SET applies atomically.
  std::string Execute(std::string_view command);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
}  // namespace kyte::v2::local
