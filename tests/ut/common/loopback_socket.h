#pragma once
#include <arpa/inet.h>
#include <sys/socket.h>

#include <cassert>

#include "chunkserver/io_util.h"

namespace kytestore::tests {
inline kyte::v2::local::IoUtil::Fd LoopbackSocket(uint16_t port) {
  const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  assert(fd >= 0);
  timeval timeout{5, 0};
  assert(::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  assert(::connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == 0);
  return kyte::v2::local::IoUtil::Fd(fd);
}
}  // namespace kytestore::tests
