#include "chunkserver/chunkserver.h"
namespace kyte::v2 {
ChunkServer::~ChunkServer() { Close(); }
Status ChunkServer::Initialize(const ChunkServerOptions& options) {
  auto status = lifecycle_.CheckCanInitialize();
  if (!status.ok()) return status;
  status = Validate(options);
  if (!status.ok()) return status;
  options_ = options;
  lifecycle_.MarkInitialized();
  return {};
}
Status ChunkServer::Start() { return lifecycle_.Start(); }
void ChunkServer::Stop() noexcept { lifecycle_.Stop(); }
void ChunkServer::Close() noexcept { lifecycle_.Close(); }
ModuleState ChunkServer::state() const noexcept { return lifecycle_.state(); }
}  // namespace kyte::v2
