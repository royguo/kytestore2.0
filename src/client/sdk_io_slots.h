#pragma once
#include <photon/thread/thread.h>

#include <atomic>
#include <memory>
#include <vector>

#include "sdk_runtime.h"

namespace kytestore::client {
class IoWorker;
}
struct kytestore_io_pool {
  explicit kytestore_io_pool(uint32_t depth);
  ~kytestore_io_pool();
  std::vector<std::unique_ptr<kytestore::client::IoWorker>> workers;  // Owned network event-loop workers.
  std::atomic<uint32_t> next{};                                       // Round-robin worker selector.
  std::atomic<uint32_t> active{};                                     // Current physical RPC count.
  std::atomic<uint32_t> peak{};                                       // Maximum simultaneous physical RPCs seen.
  photon::semaphore slots;                                            // SDK-wide physical request semaphore.
};
