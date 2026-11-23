#include "kyte/rootserver.h"
namespace kyte::v2 {
RootServer::~RootServer() { Close(); }
Status RootServer::Initialize(const ControlPlaneOptions& options) {
  auto status = lifecycle_.CheckCanInitialize();
  if (!status.ok()) return status;
  status = Validate(options);
  if (!status.ok()) return status;
  options_ = options;
  lifecycle_.MarkInitialized();
  return {};
}
Status RootServer::Start() { return lifecycle_.Start(); }
void RootServer::Stop() noexcept { lifecycle_.Stop(); }
void RootServer::Close() noexcept { lifecycle_.Close(); }
ModuleState RootServer::state() const noexcept { return lifecycle_.state(); }
}
