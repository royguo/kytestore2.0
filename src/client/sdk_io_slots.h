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
  std::vector<std::unique_ptr<kytestore::client::IoWorker>> workers;
  std::atomic<uint32_t> next{}, active{}, peak{};
  photon::semaphore slots;
};
