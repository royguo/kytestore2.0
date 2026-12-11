#pragma once
#include "protocol/control_frame.h"
#include "rootserver/topology/directory.h"
namespace kyte::root::topology {
class RecordCodec : private protocol::ControlFrame {
 public:
  static std::string Store(const Record&);
  static bool Load(std::string_view, Record&);
};
}  // namespace kyte::root::topology
