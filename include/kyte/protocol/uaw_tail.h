#pragma once
#include "kyte/io_deadline.h"
#include "kyte/protocol/uaw_redo.h"
#include "kyte/protocol/rs_codec.h"

namespace kyte::protocol {
// Turn one versioned redo window into an ordinary parity equation over the padded tail.
class UawTail {
 public:
  static meta::Status Restore(const meta::ReadTail&, kytestore::EcLayout, std::span<const std::string> pieces,
                              std::span<const uint8_t> available, std::string& verified);
  // The prefix contains implied zero rows. Each new reply adds exactly the
  // previously untried subsets containing that reply to the search.
  static meta::Status RestoreWithNewest(const meta::ReadTail&, kytestore::EcLayout, std::span<const std::string> pieces,
                                        std::span<const uint16_t> rows, size_t zero_rows,
                                        const v2::local::IoDeadline&, std::string& verified);
  static bool Parity(std::string_view window, const meta::ReadTail& cut, uint64_t group, kytestore::EcLayout ec,
                     uint16_t ordinal, std::string& parity) {
    UawRedo last;
    if (window.size() != cut.redo_end - cut.redo_start ||
        !UawRedo::DecodeWindow(window, cut.redo_end, {group, 0, cut.placement}, cut.epoch, ec, ordinal, last) ||
        last.window_start != cut.redo_start || last.version != cut.version || last.digest != cut.digest ||
        last.stripe_begin != cut.parity_prefix || last.visible != cut.protected_end - cut.parity_prefix)
      return false;
    const size_t packet = ec.stripe_size_bytes / ec.data_units;
    parity.assign(packet, 0);
    while (!window.empty()) {
      meta::RowReader trailer(window.substr(window.size() - UawRedo::kBytes + 4));
      UawRedo r;
      uint8_t tag;
      UawRedo::Fields(trailer, r, tag);
      const auto start = window.size() - UawRedo::kBytes - r.payload_size;
      const auto payload = window.substr(start, r.payload_size);
      if (tag == uint8_t(UawRedo::Kind::Snapshot)) {
        for (size_t i = 0; i < payload.size(); ++i) parity[i] ^= payload[i];
      } else {
        const auto& table =
            RsField::Products(RsField::Coefficient(ec.data_units, ec.data_units + ordinal, r.from / packet));
        for (size_t i = 0; i < payload.size(); ++i) parity[r.from % packet + i] ^= table[uint8_t(payload[i])];
      }
      window = window.substr(0, start);
    }
    return true;
  }
};
}  // namespace kyte::protocol
