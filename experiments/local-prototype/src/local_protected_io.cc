#include "kyte/local_protected_io.h"

#include <stdexcept>
#include <unordered_set>
namespace kyte::v2 {
namespace {
uint64_t Checksum(const std::vector<uint8_t>& data) {
  uint64_t h = 14695981039346656037ULL;
  for (uint8_t byte : data) {
    h ^= byte;
    h *= 1099511628211ULL;
  }
  return h;
}
}  // namespace
LocalProtectedIo::LocalProtectedIo(std::vector<Disk> disks) : disks_(std::move(disks)), store_(disks_) {}
LocalWriteReceipt LocalProtectedIo::Write(const std::string& id, const std::vector<uint8_t>& bytes,
                                          const Protection& protection) {
  protection.Validate();
  protection.PhysicalBytes(bytes.size());
  const size_t count = protection.data + protection.parity;
  if (disks_.size() < count) throw std::invalid_argument("insufficient local shard directories");
  if (id.empty() || id.size() > 90) throw std::invalid_argument("invalid write id length");
  // Validate before any side effects. Files carry IDs containing the shard index.
  for (unsigned char c : id)
    if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_'))
      throw std::invalid_argument("invalid write id");
  std::vector<EcShard> shards;
  const bool ec = protection.kind == ProtectionKind::kReedSolomon;
  if (ec)
    shards = EncodeReferenceEc(protection, bytes);
  else
    for (size_t i = 0; i < count; ++i) shards.push_back({static_cast<uint16_t>(i), bytes});
  LocalWriteReceipt receipt{protection, bytes.size(), ec ? "cauchy-gf256-11d" : "replica", 1, {}};
  for (const auto& shard : shards) {
    auto ref = store_.Put(disks_[shard.index].id, id + "-" + std::to_string(shard.index), shard.bytes);
    receipt.shards.push_back({shard.index, ref, Checksum(shard.bytes)});
  }
  // No receipt escapes unless every requested fragment has completed Put.
  // Failure may leave orphan fragments, deliberately not unsafe automatic GC.
  return receipt;
}
std::vector<uint8_t> LocalProtectedIo::Read(const LocalWriteReceipt& receipt) {
  receipt.protection.Validate();
  const bool ec = receipt.protection.kind == ProtectionKind::kReedSolomon;
  if (receipt.codec_version != 1 || receipt.codec != (ec ? "cauchy-gf256-11d" : "replica"))
    throw std::invalid_argument("unsupported codec");
  const size_t count = receipt.protection.data + receipt.protection.parity;
  const uint64_t expected = receipt.protection.PhysicalBytes(receipt.logical_bytes) / count;
  if (receipt.shards.size() != count) throw std::invalid_argument("incomplete receipt");
  std::vector<bool> indices(count, false);
  std::unordered_set<std::string> disks;
  for (const auto& shard : receipt.shards) {
    if (shard.index >= count || indices[shard.index] || shard.fragment.bytes != expected ||
        !disks.insert(shard.fragment.disk_id).second)
      throw std::invalid_argument("invalid receipt");
    const std::string suffix = "-" + std::to_string(shard.index);
    if (shard.fragment.id.size() <= suffix.size() ||
        shard.fragment.id.compare(shard.fragment.id.size() - suffix.size(), suffix.size(), suffix) != 0)
      throw std::invalid_argument("shard index/identity mismatch");
    indices[shard.index] = true;
  }
  std::vector<EcShard> available;
  for (const auto& shard : receipt.shards) {
    bool configured = false;
    for (const auto& disk : disks_)
      if (disk.id == shard.fragment.disk_id) configured = true;
    if (!configured) continue;  // Removed disk is a controlled erasure, not a logic error.
    try {
      auto bytes = store_.Read(shard.fragment);
      if (Checksum(bytes) != shard.checksum) continue;
      if (!ec) return bytes;
      available.push_back({shard.index, std::move(bytes)});
    } catch (const std::runtime_error&) {
      continue;
    }
  }
  if (!ec) throw std::runtime_error("no intact replica");
  if (available.size() < receipt.protection.data) throw std::runtime_error("insufficient intact shards");
  return DecodeReferenceEc(receipt.protection, receipt.logical_bytes, available);
}
}  // namespace kyte::v2
