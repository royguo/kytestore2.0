#pragma once

#include "kytestore/chunk_sdk.h"
#include "sdk_runtime.h"

namespace kytestore::client {
// A bound Chunk client whose dispatch coroutine shares the owner's Photon runtime.
class PooledChunkClient : public ChunkSdk {
 public:
  Status OpenBound(const ChunkSdkOptions& options, kytestore_io_pool* pool) {
    return OpenWith(options, [pool](auto... args) { return kytestore_client_open_pooled(pool, args...); });
  }
};
}  // namespace kytestore::client
