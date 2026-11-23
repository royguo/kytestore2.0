#pragma once

#include "kytestore/blob_sdk.h"
#include "kytestore/chunk_sdk.h"

namespace kytestore {
// The Chunk session is opened against an explicit ChunkServer endpoint.
class Sdk {
 public:
  ChunkSdk& Chunks() & noexcept { return chunks_; }

 private:
  ChunkSdk chunks_;
};
}  // namespace kytestore
