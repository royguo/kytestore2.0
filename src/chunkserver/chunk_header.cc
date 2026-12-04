#include "kyte/protocol/chunk_header.h"

#include <sys/random.h>

#include <cerrno>

#include "kyte/io_util.h"
#include "kytestore/system_util.h"

namespace kyte::v2::local {

Result ChunkHeader::NewUniqueId(uint64_t& value) {
  do {
    ssize_t bytes;
    do {
      bytes = ::getrandom(&value, sizeof(value), 0);
    } while (bytes < 0 && errno == EINTR);
    if (bytes < 0) return IoUtil::Error("getrandom chunk unique ID");
    if (bytes != sizeof(value)) return {Code::kIoError, "short getrandom for chunk unique ID"};
  } while (!value);
  return {};
}

Result ChunkHeader::Initialize(uint64_t chunk_id, uint64_t instance, ChunkCreateProfile create_options) {
  if (!create_options.ValidProfile() || !ChunkFormat::ValidExtent(create_options.capacity, 0))
    return {Code::kInvalidArgument, "invalid chunk capacity or replica profile"};
  id = chunk_id;
  unique_id = instance;
  options = create_options;
  create_time_us = kytestore::SystemUtil::UnixMicros();
  return unique_id ? Result{} : NewUniqueId(unique_id);
}

}  // namespace kyte::v2::local
