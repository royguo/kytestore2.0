#pragma once
#include <memory>

#include "kytestore/c/blob.h"

namespace kytestore::blob {
struct BlobRuntime;
}
struct kytestore_blob_client {
  std::shared_ptr<kytestore::blob::BlobRuntime> runtime;  // Lifetime of this client's service connections.
};
