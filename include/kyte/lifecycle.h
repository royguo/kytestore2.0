#pragma once
#include "kyte/status.h"
namespace kyte::v2 {
enum class ModuleState { kCreated, kInitialized, kRunning, kStopped, kClosed };
// Configuration/lifecycle skeleton only. No threads, network or IO are started.
// Owners serialize calls; concurrency model is deliberately reserved for phase 2.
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
}
