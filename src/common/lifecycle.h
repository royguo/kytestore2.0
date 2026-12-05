#pragma once
#include "common/status.h"
namespace kyte::v2 {
enum class ModuleState { kCreated, kInitialized, kRunning, kStopped, kClosed };
// The owning module serializes lifecycle transitions around its resource operations.
class Lifecycle {
 public:
  Status CheckCanInitialize() const;
  void MarkInitialized() noexcept;
  Status Start();
  void Stop() noexcept;
  void Close() noexcept;
  ModuleState state() const noexcept { return state_; }

 private:
  ModuleState state_ = ModuleState::kCreated;
};
}  // namespace kyte::v2
