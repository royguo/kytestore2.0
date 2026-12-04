#pragma once
#include <functional>

#include "kyte/io_deadline.h"
#include "kyte/protocol/control_frame.h"
#include "kyte/root/membership.h"

namespace kyte::protocol {
class NativeControl {
 public:
  static root::Result Send(const root::ChunkServerEndpoint&, const ControlFrame::Frame&, const v2::local::IoDeadline&,
                           bool& submitted, const std::function<root::Result(int)>& receive);
};
}  // namespace kyte::protocol
