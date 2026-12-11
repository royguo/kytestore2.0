#include "sdk/peer/wire.h"

#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <unistd.h>

#include "protocol/frame_number.h"

namespace kytestore::blob::peer {
void Wire::EncodeRequest(Frame& frame, const Message& m) {
  EncodeFields(frame, "KPP1", {m.cluster, uint64_t(m.ns), m.group, m.source, m.destination, m.id, uint64_t(m.size)});
}
bool Wire::DecodeRequest(const Frame& frame, Message& m) {
  Fields f;
  if (Split(frame, f) != 8 || f[0] != "KPP1" || !kyte::protocol::ParseFrameNumber(f[1], m.cluster) ||
      !kyte::protocol::ParseFrameNumber(f[2], m.ns) || f[3].empty() ||
      !kyte::protocol::ParseFrameNumber(f[4], m.source) || !m.source ||
      !kyte::protocol::ParseFrameNumber(f[5], m.destination) || !m.destination ||
      !kyte::protocol::ParseFrameNumber(f[6], m.id) || !m.id || !kyte::protocol::ParseFrameNumber(f[7], m.size))
    return false;
  m.group = f[3];
  return true;
}
void Wire::EncodeResponse(Frame& f, uint64_t id, Status s, size_t bytes) {
  EncodeFields(f, "KPA1", {id, uint64_t(s.code), uint64_t(s.cause_code), uint64_t(bytes)});
}
bool Wire::DecodeResponse(const Frame& f, uint64_t expected, Status& s, uint32_t& bytes) {
  Fields fields;
  uint64_t id;
  return Split(f, fields) == 5 && fields[0] == "KPA1" && kyte::protocol::ParseFrameNumber(fields[1], id) &&
         id == expected && kyte::protocol::ParseFrameNumber(fields[2], s.code) && client::IsValidCode(s.code) &&
         kyte::protocol::ParseFrameNumber(fields[3], s.cause_code) && client::IsValidCode(s.cause_code) &&
         kyte::protocol::ParseFrameNumber(fields[4], bytes) && (!s.code || !bytes);
}
Socket::~Socket() {
  if (fd >= 0) ::close(fd);
}
void Socket::LowLatency(int fd) {
  int on = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
}
Status Socket::Connect(const Member& m, const Deadline& deadline, Socket& s) {
  s.fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
  if (s.fd < 0) return {KYTESTORE_UNAVAILABLE, 0};
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(m.port);
  addr.sin_addr.s_addr = htonl(m.ipv4);
  LowLatency(s.fd);
  if (::connect(s.fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0) return {};
  if (errno != EINPROGRESS) return {KYTESTORE_UNAVAILABLE, 0};
  for (;;) {
    auto left = deadline.Remaining();
    if (!left) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
    pollfd event{s.fd, POLLOUT, 0};
    timespec wait{static_cast<time_t>(left / 1000000), static_cast<long>(left % 1000000 * 1000)};
    int ready = ::ppoll(&event, 1, &wait, nullptr);
    if (ready < 0 && errno == EINTR) continue;
    if (!ready) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
    int error = 0;
    socklen_t n = sizeof(error);
    if (ready < 0 || getsockopt(s.fd, SOL_SOCKET, SO_ERROR, &error, &n) || error) return {KYTESTORE_UNAVAILABLE, 0};
    return {};
  }
}
}  // namespace kytestore::blob::peer
