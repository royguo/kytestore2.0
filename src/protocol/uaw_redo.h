#pragma once
#include <algorithm>

#include "metaserver/blob_validation.h"
#include "metaserver/record_format.h"

namespace kyte::protocol {
// A redo unit is an append-only stream. Starting at its proved end, a reader
// checks this trailer and its payload before following the previous record.
struct UawRedo {
  enum class Kind : uint8_t { Delta = 1, Snapshot = 2 };
  static constexpr size_t kBytes = 119;
  Kind kind{};                   // Redo record encoding variant.
  kytestore::EcLayout layout{};  // EC counts and logical stripe geometry.
  uint16_t ordinal = 0;          // Redo equation ordinal.
  uint64_t group = 0;            // Owning logical group.
  uint64_t placement = 0;        // Placement revision bound by the record.
  uint64_t epoch = 0;            // Writer epoch that produced the record.
  uint64_t version = 0;          // Version of the protected UAW tail.
  uint64_t stripe_begin = 0;     // Group-relative stripe start in bytes.
  uint32_t from = 0;             // First changed byte within the stripe.
  uint32_t visible = 0;          // Visible logical byte count in the stripe.
  uint32_t payload_size = 0;     // Encoded payload length in bytes.
  uint64_t previous_end = 0;     // Previous record end in the physical redo stream.
  uint64_t window_start = 0;     // Start of the live redo window in bytes.
  meta::Digest digest{};         // Digest identifying the expected logical tail.

  // Maximum live bytes per redo stream, including trailers. Allow one delta per 4 KiB of a stripe while bounding
  // the extra bytes that one recovery pass can fetch across all redo ordinals above the two-fragment baseline.
  static constexpr uint64_t WindowLimit(kytestore::EcLayout ec) noexcept {
    if (!meta::BlobValidation::ValidEc(ec)) return 0;
    constexpr uint64_t kAppendBytes = 4096;
    constexpr uint64_t kExtraRecoveryBytes = 2ULL << 20;
    const uint64_t stripe = ec.stripe_size_bytes;
    const uint64_t baseline = 2 * (stripe / ec.data_units) + kBytes;
    const uint64_t target = stripe + ((stripe + kAppendBytes - 1) / kAppendBytes) * kBytes;
    return std::min(target, baseline + kExtraRecoveryBytes / ec.parity_units);
  }
  // A published partial-stripe window is a nonempty physical range on a single redo stream.
  static constexpr bool ValidWindow(kytestore::EcLayout ec, uint64_t begin, uint64_t end) noexcept {
    return begin < end && end - begin <= WindowLimit(ec);
  }

  template <class Archive, class Self>
  static void Fields(Archive& io, Self& r, uint8_t& tag) {
    io(tag, r.layout.data_units, r.layout.parity_units, r.ordinal, r.layout.stripe_size_bytes, r.group, r.placement,
       r.epoch, r.version, r.stripe_begin, r.from, r.visible, r.payload_size, r.previous_end, r.window_start, r.digest);
  }
  void AppendTo(std::string& payload) const {
    meta::RowWriter trailer;
    trailer.data = "KUR1";
    auto tag = static_cast<uint8_t>(kind);
    Fields(trailer, *this, tag);
    trailer(v2::local::ExtendCrc32c(v2::local::Crc32c(payload), trailer.data));
    payload.append(trailer.data);
  }
  static bool Decode(std::string_view record, UawRedo& result) {
    if (record.size() < kBytes) return false;
    const auto data = record.substr(0, record.size() - kBytes);
    const auto trailer = record.substr(data.size());
    if (!trailer.starts_with("KUR1")) return false;
    meta::RowReader r(trailer.substr(4));
    UawRedo v;
    uint8_t tag;
    uint32_t crc;
    Fields(r, v, tag);
    r(crc);
    v.kind = static_cast<Kind>(tag);
    if (!r.bytes.empty() || crc != v2::local::Crc32c(record.substr(0, record.size() - 4)) || !v.group || !v.epoch ||
        !v.placement || !v.version || v.ordinal >= v.layout.parity_units || !v.layout.data_units ||
        !v.layout.stripe_size_bytes || v.layout.stripe_size_bytes % v.layout.data_units ||
        v.stripe_begin % v.layout.stripe_size_bytes || v.from >= v.visible || v.visible >= v.layout.stripe_size_bytes ||
        v.payload_size != data.size() || v.window_start > v.previous_end)
      return false;
    const auto packet = v.layout.stripe_size_bytes / v.layout.data_units;
    if (v.kind == Kind::Delta) {
      if (data.size() != v.visible - v.from || v.from / packet != (v.visible - 1) / packet) return false;
    } else if (v.kind != Kind::Snapshot || v.from || data.size() != std::min(packet, v.visible) ||
               v.window_start != v.previous_end)
      return false;
    result = v;
    return true;
  }
  // Validate a bounded suffix ending at the common cut. Every delta must lead
  // back to a snapshot or the first delta of this stripe and ordinal.
  static bool DecodeWindow(std::string_view bytes, uint64_t end, const meta::ChunkKey& group, uint64_t epoch,
                           kytestore::EcLayout layout, uint16_t ordinal, UawRedo& last) {
    uint32_t preceding_visible = 0;
    uint64_t preceding_version = 0;
    bool first = true;
    while (bytes.size() >= kBytes) {
      auto trailer = bytes.substr(bytes.size() - kBytes);
      if (!trailer.starts_with("KUR1")) return false;
      meta::RowReader header(trailer.substr(4));
      UawRedo record;
      uint8_t tag = 0;
      Fields(header, record, tag);
      const uint64_t size = uint64_t(record.payload_size) + kBytes;
      if (size > bytes.size() || size > end || !Decode(bytes.substr(bytes.size() - size), record) ||
          record.previous_end != end - size || record.group != group.chunk_id ||
          record.placement != group.placement_revision || record.epoch != epoch ||
          !meta::BlobValidation::SameLayout(record.layout, layout) || record.ordinal != ordinal)
        return false;
      if (first) {
        // A freeze probe may also contain bytes before the live window. Bound only the suffix this record claims.
        if (!ValidWindow(layout, record.window_start, end)) return false;
        last = record;
        first = false;
      } else if (record.stripe_begin != last.stripe_begin || record.window_start != last.window_start ||
                 record.visible != preceding_visible || record.version != preceding_version - 1)
        return false;
      if (record.previous_end == last.window_start) return record.from == 0;
      if (record.kind != Kind::Delta || !record.from || record.previous_end < last.window_start) return false;
      preceding_visible = record.from;
      preceding_version = record.version;
      bytes.remove_suffix(size);
      end = record.previous_end;
    }
    return false;
  }
};
}  // namespace kyte::protocol
