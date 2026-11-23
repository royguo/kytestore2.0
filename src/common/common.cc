#include "kyte/config.h"
#include "kyte/lifecycle.h"
#include <filesystem>
#include <utility>
namespace kyte::v2 {
Status Status::InvalidConfig(std::string message) { return {ErrorCode::kInvalidConfig, std::move(message)}; }
Status Status::InvalidState(std::string message) { return {ErrorCode::kInvalidState, std::move(message)}; }
Status Lifecycle::CheckCanInitialize() const {
  if (state_ != ModuleState::kCreated) return Status::InvalidState("initialize requires a newly created module");
  return {};
}
void Lifecycle::MarkInitialized() noexcept { state_ = ModuleState::kInitialized; }
Status Lifecycle::Start() {
  if (state_ != ModuleState::kInitialized) return Status::InvalidState("start requires successful initialization");
  state_ = ModuleState::kRunning;
  return {};
}
void Lifecycle::Stop() noexcept {
  if (state_ == ModuleState::kRunning || state_ == ModuleState::kInitialized) state_ = ModuleState::kStopped;
}
void Lifecycle::Close() noexcept { Stop(); state_ = ModuleState::kClosed; }
Status Validate(const ControlPlaneOptions& options) {
  if (options.foundationdb_cluster_file.empty() || !std::filesystem::path(options.foundationdb_cluster_file).is_absolute()) return Status::InvalidConfig("FoundationDB cluster file must be an absolute path");
  if (options.key_prefix.empty() || options.key_prefix.front() != '/' || options.key_prefix == "/") return Status::InvalidConfig("control-plane key prefix must be a non-root absolute prefix");
  return {};
}
Status Validate(const ChunkServerOptions& options) {
  if (options.node_id.empty()) return Status::InvalidConfig("ChunkServer node_id is required");
  if (options.minimum_io_bytes != 4096) return Status::InvalidConfig("minimum IO must be 4096 bytes");
  if (options.disks.size() != 1) return Status::InvalidConfig("exactly one disk must be configured per ChunkServer");
  const auto& disk = options.disks.front();
  if (disk.id.empty()) return Status::InvalidConfig("disk ID must be nonempty");
  if (!std::filesystem::path(disk.directory).is_absolute()) return Status::InvalidConfig("disk directory must be absolute");
  return {};
}
}
