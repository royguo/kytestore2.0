#include "protocol/control_listener.h"

#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

#include "common/log.h"
#include "common/thread_placement.h"

namespace kyte::protocol {
v2::Status ControlListener::Start(const std::string& address, uint16_t port, unsigned workers, Handler handler,
                                  Mode mode) {
  sockaddr_in bind_address{};
  bind_address.sin_family = AF_INET;
  bind_address.sin_port = htons(port);
  if (fd_ >= 0 || !workers || address.find('\0') != address.npos ||
      inet_pton(AF_INET, address.c_str(), &bind_address.sin_addr) != 1)
    return v2::Status::InvalidConfig("invalid control listener");
  int reuse = 1;
  socklen_t size = sizeof(bind_address);
  fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (fd_ < 0 || setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0 ||
      ::bind(fd_, reinterpret_cast<sockaddr*>(&bind_address), size) < 0 || ::listen(fd_, 128) < 0 ||
      getsockname(fd_, reinterpret_cast<sockaddr*>(&bind_address), &size) < 0) {
    auto message = std::string("control listener: ") + strerror(errno);
    Stop();
    return {v2::ErrorCode::kStartupFailed, std::move(message)};
  }
  port_ = ntohs(bind_address.sin_port);
  handler_ = std::move(handler);
  try {
    if (mode == Mode::ObservedRpc) lanes_ = std::make_unique<Lane[]>(workers);
    for (unsigned i = 0; i < workers; ++i)
      workers_.emplace_back(&ControlListener::Serve, this, i, mode == Mode::Management);
  } catch (const std::exception& error) {
    Stop();
    return {v2::ErrorCode::kStartupFailed, error.what()};
  }
  return {};
}
ListenerStats ControlListener::Stats() const noexcept {
  ListenerStats out;
  out.workers = workers_.size();
  if (lanes_)
    for (size_t i = 0; i < workers_.size(); ++i) {
      auto n = lanes_[i].sequence.load(std::memory_order_relaxed);
      out.busy += n & 1;
      out.accepted += n / 2 + (n & 1);
    }
  tcp_info info{};
  socklen_t length = sizeof(info);
  if (fd_ >= 0 && getsockopt(fd_, IPPROTO_TCP, TCP_INFO, &info, &length) == 0 && info.tcpi_state == TCP_LISTEN) {
    out.pending = info.tcpi_unacked;
    out.backlog = info.tcpi_sacked;
  }
  return out;
}
void ControlListener::Serve(unsigned index, bool helper) {
  if (helper) kytestore::ThreadPlacement::BindHelper("kyte-dash-http");
  auto* lane = lanes_ ? &lanes_[index] : nullptr;
  uint64_t sequence = 0;
  for (;;) {
    int client = ::accept4(fd_, nullptr, nullptr, SOCK_CLOEXEC | SOCK_NONBLOCK);
    if (client < 0) {
      if (errno == EINTR || errno == ECONNABORTED) continue;
      if (errno == EINVAL || errno == EBADF) return;
      LOG_EVERY_N_SECONDS(WARNING, 5, "control listener accept failed errno=%d", errno);
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      continue;
    }
    if (lane) lane->sequence.store(++sequence, std::memory_order_relaxed);
    try {
      handler_(client, index);
    } catch (const std::exception& e) {
      LOG_EVERY_N_SECONDS(ERROR, 5, "control request failed detail=%s", e.what());
    }
    ::close(client);
    if (lane) lane->sequence.store(++sequence, std::memory_order_relaxed);
  }
}
void ControlListener::Stop() noexcept {
  if (fd_ >= 0) ::shutdown(fd_, SHUT_RDWR);
  for (auto& worker : workers_) worker.join();
  workers_.clear();
  lanes_.reset();
  if (fd_ >= 0) ::close(fd_);
  fd_ = -1;
  port_ = 0;
}
}  // namespace kyte::protocol
