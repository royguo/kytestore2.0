#pragma once
#include "common/config.h"
#include "common/lifecycle.h"
namespace kyte::v2 {
// Phase 1 module skeleton; Start does not launch a service.
class ChunkServer {
 public:
  ChunkServer() = default;
  ~ChunkServer();
  ChunkServer(const ChunkServer&) = delete;
  ChunkServer& operator=(const ChunkServer&) = delete;
  Status Initialize(const ChunkServerOptions& options);
  Status Start();
  void Stop() noexcept;
  void Close() noexcept;
  ModuleState state() const noexcept;

 private:
  Lifecycle lifecycle_;
  ChunkServerOptions options_;
};
}  // namespace kyte::v2
