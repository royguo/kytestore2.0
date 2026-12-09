#pragma once
#include "chunkserver/spdk_chunk.h"
struct spdk_blob;
namespace kyte::v2::local::detail {
// Internal benchmark access; not installed or exposed through RPC/Client.
// Loaned handles/buffers must remain live on the owner until completion.
struct SpdkBenchAccess {
  using Pin = HandleCache<spdk_blob*, nullptr, ChunkObjectKey>::Pin;
  static Result PinBlob(PhotonSpdkChunkFS& fs, uint64_t id, Pin& pin);
  static Result Transfer(PhotonSpdkChunkFS& fs, const Pin& blob, uint64_t index, std::span<Page> pages, bool write);
};
}  // namespace kyte::v2::local::detail
