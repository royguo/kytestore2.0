#pragma once
#include "protocol/control_frame.h"
#include "protocol/topology/types.h"
namespace kyte::root::topology {
class Wire : public protocol::ControlFrame {
 public:
  static bool Matches(const Frame& f) { return std::string_view(f.data(), 4) == "KPT1"; }
  static void Encode(const Request&, Frame&);
  static bool Decode(const Frame&, Request&);
  static void Encode(const Result&, uint64_t cluster, const Reply&, Frame&);
  static bool Decode(const Frame&, uint64_t cluster, Result&, Reply&, size_t& count);
  static void EncodeMember(const Member&, Frame&);
  static bool DecodeMember(const Frame&, Member&);
};
}  // namespace kyte::root::topology
