#pragma once
#include <functional>

#include "common/io_deadline.h"
#include "protocol/control_frame.h"
#include "rootserver/membership.h"

namespace kyte::protocol {
class NativeControl {
 public:
  static root::Result Send(const root::ChunkServerEndpoint&, const ControlFrame::Frame&, const v2::local::IoDeadline&,
                           bool& submitted, const std::function<root::Result(int)>& receive);
};
}  // namespace kyte::protocol
