#pragma once

#include "metaserver/record_format.h"

namespace kyte::metastore::fdb {
// Physical keys start with the provider root, a layout version and a fixed-width physical cluster ID.
// Receipt parts live outside the ordered catalog. Normal point and range scans see one row per decision.
class ReceiptLayout {
 public:
  static constexpr size_t kValueBytes = 100'000;           // FDB single-value limit and bytes in each full part.
  static constexpr size_t kTransactionBytes = 10'000'000;  // Native limit including keys and conflict ranges.
  static constexpr size_t kMaxParts = kTransactionBytes / kValueBytes;
  static_assert(kMaxParts < 255);

  static std::string ClusterPrefix(std::string root, uint64_t id) {
    if (!id) throw meta::StoreFailure{{KYTESTORE_INVALID_ARGUMENT, "empty FDB catalog cluster"}};
    root.append("F\x02", 2);
    meta::RecordFormat::Ordered(root, id);
    return root;
  }

  static std::string PartPrefix(std::string_view prefix, std::string_view row_key) {
    // Length-delimit the entire binary parent key. Clearing one parent's suffix must preserve its neighbors.
    if (row_key.size() > UINT16_MAX) meta::RecordFormat::Invalid();
    std::string out(prefix);
    out.push_back(4);
    out.push_back(static_cast<char>(row_key.size() >> 8));
    out.push_back(static_cast<char>(row_key.size()));
    out.append(row_key);
    return out;
  }

  static size_t Parts(size_t bytes) {
    if (bytes > kTransactionBytes)
      throw meta::StoreFailure{{KYTESTORE_METADATA_LIMIT_EXCEEDED, "receipt exceeds the FDB transaction limit"}};
    return bytes <= kValueBytes ? 0 : 1 + (bytes - 1) / kValueBytes;
  }

  // Inline rows retain the catalog version as their first byte and the keyed checksum as their trailer.
  static bool IsManifest(std::string_view value) { return !value.empty() && value.front() == kMarker; }

  static std::string Manifest(uint64_t cluster_id, std::string_view key, size_t bytes) {
    if (!Parts(bytes)) meta::RecordFormat::Invalid();
    meta::RowWriter out;
    out(kMarker, kVersion, static_cast<uint32_t>(bytes));
    out(meta::RecordFormat::Checksum(cluster_id, key, out.data));
    return std::move(out.data);
  }

  static size_t Size(uint64_t cluster_id, std::string_view key, std::string_view manifest) {
    meta::RowReader in(manifest);
    uint8_t marker, version;
    uint32_t size, checksum;
    in(marker, version, size, checksum);
    if (!in.bytes.empty() || marker != kMarker || version != kVersion || size <= kValueBytes ||
        size > kTransactionBytes ||
        checksum !=
            meta::RecordFormat::Checksum(cluster_id, key, manifest.substr(0, manifest.size() - sizeof(checksum))))
      throw meta::StoreFailure{{KYTESTORE_CORRUPTION, "invalid FDB receipt manifest"}};
    return size;
  }

  static void AppendPart(std::string& out, size_t total, std::optional<std::string_view> part) {
    if (!part || out.size() >= total || part->size() != std::min(kValueBytes, total - out.size()))
      throw meta::StoreFailure{{KYTESTORE_CORRUPTION, "missing or truncated FDB receipt part"}};
    out.append(*part);
  }

 private:
  static constexpr uint8_t kMarker = 0;   // Reserved first byte, distinct from every inline catalog record.
  static constexpr uint8_t kVersion = 1;  // Manifest envelope and part geometry.
  static_assert(meta::RecordFormat::kVersion != kMarker);
};
}  // namespace kyte::metastore::fdb
