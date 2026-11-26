#pragma once
#include <span>

#include "kyte/io_deadline.h"
#include "kyte/protocol/control_frame.h"

namespace kyte::protocol {
class ControlSocket {
 public:
  static bool Transfer(int fd, std::span<char>, bool send_frame, const v2::local::IoDeadline&);
};
}  // namespace kyte::protocol
