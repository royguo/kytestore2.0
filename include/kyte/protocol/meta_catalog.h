#pragma once

#include "kyte/protocol/control_frame.h"
#include "kyte/root/membership.h"
#include "kytestore/blob_types.h"

namespace kyte::protocol {
// Catalog names are byte strings, so only the reply uses delimited text fields.
class MetaCatalogWire : public ControlFrame {
 public:
  enum class Op : uint64_t { Create = 1, Lookup = 2 };
  struct Request {
    Op op{};
    uint64_t namespace_id = 0, timeout_us = 0, operation_high = 0, operation_low = 0;
    kytestore::BlobCreateOptions blob;
  };
  struct Reply {
    uint64_t namespace_id = 0;
    root::Result status;
    kytestore::BlobId id{};
  };
  static bool Matches(const Frame&);
  static root::Result Encode(const Request&, Frame&);
  static root::Result Decode(const Frame&, Request&);
  static void Encode(const Reply&, Frame&);
  static root::Result Decode(const Frame&, Reply&);
 private:
  struct Header {
    char magic[8];
    uint64_t op, scope, timeout, operation_high, operation_low, capacity, name_bytes;
    uint16_t replica_type, replica_count;
    uint32_t reserved;
    uint16_t data_units, parity_units;
    uint32_t stripe_size_bytes;
  };
  static constexpr std::string_view kMagic = "KMC4";
};
}
