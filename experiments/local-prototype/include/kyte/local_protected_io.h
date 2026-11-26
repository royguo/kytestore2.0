#pragma once
#include "kyte/local_fragment_store.h"
#include "kyte/reference_ec.h"
namespace kyte::v2 {
struct LocalShardReceipt {
  uint16_t index;
  FragmentRef fragment;
  uint64_t checksum;
};
struct LocalWriteReceipt {
  Protection protection;
  uint64_t logical_bytes;
  std::string codec;
  uint32_t codec_version;
  std::vector<LocalShardReceipt> shards;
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
