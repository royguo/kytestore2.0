#include "protocol/control_listener.h"

#include <arpa/inet.h>
#include <unistd.h>

#include <cassert>
#include <future>
#include <thread>

namespace kytestore::tests::control_listener {
int Entry(int, char**) {
  using kyte::protocol::ControlListener;
  ControlListener listener;
  std::promise<void> entered, release;
  auto unblocked = release.get_future();
  bool first = true;
  auto serve = [&](int, unsigned worker) {
    assert(worker == 0);
    if (first) {
      first = false;
      entered.set_value();
      unblocked.wait();
    }
  };
  assert(listener.Start("127.0.0.1", 0, 1, serve, ControlListener::Mode::ObservedRpc).ok());
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(listener.port());
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  auto connect = [&] {
    const int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    assert(fd >= 0);
    assert(::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0);
    return fd;
  };
  auto active = connect();
  assert(entered.get_future().wait_for(std::chrono::seconds(3)) == std::future_status::ready);
  auto queued = connect();
  const auto s = listener.Stats();
  assert(s.accepted == 1 && s.busy == 1 && s.workers == 1 && s.pending == 1 && s.backlog && *s.backlog >= 1);
  release.set_value();
  close(active);
  close(queued);
  const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (std::chrono::steady_clock::now() < end) {
    auto drained = listener.Stats();
    if (drained.accepted == 2 && drained.busy == 0 && drained.pending == 0) {
      listener.Stop();
      return 0;
    }
    std::this_thread::yield();
  }
  return 1;
}
}  // namespace kytestore::tests::control_listener
