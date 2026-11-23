#include "kyte/metaserver.h"
namespace kyte::v2 {
MetaServer::~MetaServer() { Close(); }
Status MetaServer::Initialize(const ControlPlaneOptions& options) {
  auto status = lifecycle_.CheckCanInitialize();
  if (!status.ok()) return status;
  status = Validate(options);
  if (!status.ok()) return status;
  options_ = options;
  lifecycle_.MarkInitialized();
  return {};
}
Status MetaServer::Start() { return lifecycle_.Start(); }
void MetaServer::Stop() noexcept { lifecycle_.Stop(); }
void MetaServer::Close() noexcept { lifecycle_.Close(); }
ModuleState MetaServer::state() const noexcept { return lifecycle_.state(); }
}
