#include "kyte/protocol/control_socket.h"

#include <poll.h>
#include <sys/socket.h>

#include <cerrno>

namespace kyte::protocol {
bool ControlSocket::Transfer(int fd, std::span<char> frame, bool send_frame, const v2::local::IoDeadline& deadline) {
  size_t done = 0;
  while (done < frame.size()) {
    auto remaining = deadline.Remaining();
    if (!remaining) return false;
    pollfd event{fd, static_cast<short>(send_frame ? POLLOUT : POLLIN), 0};
    int ready = ::poll(&event, 1, static_cast<int>((remaining + 999) / 1000));
    if (ready < 0 && errno == EINTR) continue;
    if (ready <= 0) return false;
    auto n = send_frame ? ::send(fd, frame.data() + done, frame.size() - done, MSG_NOSIGNAL)
                        : ::recv(fd, frame.data() + done, frame.size() - done, 0);
    if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
    if (n <= 0) return false;
    done += static_cast<size_t>(n);
  }
  return true;
}
}  // namespace kyte::protocol
