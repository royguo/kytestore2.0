#pragma once
#include "kyte/local_fragment_store.h"
#include "kyte/reference_ec.h"
namespace kyte::v2 {
struct LocalShardReceipt {
  uint16_t index;        // Shard ordinal within this write.
  FragmentRef fragment;  // Disk-local object containing the shard.
  uint64_t checksum;     // Expected checksum of its stored bytes.
};
struct LocalWriteReceipt {
  Protection protection;                  // Protection policy applied to the write.
  uint64_t logical_bytes;                 // Payload size before redundancy in bytes.
  std::string codec;                      // Codec used to build these shards.
  uint32_t codec_version;                 // Version needed to decode the receipt.
  std::vector<LocalShardReceipt> shards;  // Locations and checksums indexed by shard.
};
// Local multi-directory integration harness. Not a distributed SDK/ChunkServer.
// Receipts are caller-owned, not a durable logical extent map. No random overwrite.
class LocalProtectedIo {
 public:
  explicit LocalProtectedIo(std::vector<Disk> disks);
  LocalWriteReceipt Write(const std::string& write_id, const std::vector<uint8_t>& bytes, const Protection& protection);
  std::vector<uint8_t> Read(const LocalWriteReceipt& receipt);

 private:
  std::vector<Disk> disks_;
  LocalFragmentStore store_;
};
}  // namespace kyte::v2
