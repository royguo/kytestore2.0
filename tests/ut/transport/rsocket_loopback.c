// CTest interposes only the rdma-core boundary. Photon RSocket, framing, bind and the disk are real.
// Handles deliberately cannot be used as kernel descriptors. This fixture does not measure RDMA performance.
#include <errno.h>
#include <fcntl.h>
#include <rdma/rsocket.h>
#include <stdarg.h>
#include <unistd.h>

enum { handle_base = 1 << 26 };
static int handle(int fd) { return fd < 0 ? fd : fd + handle_base; }
static int kernel_fd(int rs) { return rs - handle_base; }

int rsocket(int domain, int type, int protocol) { return handle(socket(domain, type, protocol)); }
int rbind(int rs, const struct sockaddr* addr, socklen_t size) { return bind(kernel_fd(rs), addr, size); }
int rlisten(int rs, int backlog) { return listen(kernel_fd(rs), backlog); }
int raccept(int rs, struct sockaddr* addr, socklen_t* size) { return handle(accept(kernel_fd(rs), addr, size)); }
int rconnect(int rs, const struct sockaddr* addr, socklen_t size) { return connect(kernel_fd(rs), addr, size); }
int rshutdown(int rs, int how) { return shutdown(kernel_fd(rs), how); }
int rclose(int rs) { return close(kernel_fd(rs)); }
int rgetsockname(int rs, struct sockaddr* addr, socklen_t* size) { return getsockname(kernel_fd(rs), addr, size); }
int rgetpeername(int rs, struct sockaddr* addr, socklen_t* size) { return getpeername(kernel_fd(rs), addr, size); }
int rsetsockopt(int rs, int level, int name, const void* value, socklen_t size) {
  return level == SOL_RDMA ? 0 : setsockopt(kernel_fd(rs), level, name, value, size);
}
int rgetsockopt(int rs, int level, int name, void* value, socklen_t* size) {
  return getsockopt(kernel_fd(rs), level, name, value, size);
}
int rfcntl(int rs, int cmd, ...) {
  if (cmd != F_SETFL) {
    errno = EINVAL;
    return -1;
  }
  va_list args;
  va_start(args, cmd);
  int flags = va_arg(args, int);
  va_end(args);
  return fcntl(kernel_fd(rs), cmd, flags);
}
int rpoll(struct pollfd* sockets, nfds_t count, int timeout) {
  if (count != 1) {
    errno = EINVAL;
    return -1;
  }
  struct pollfd fd = {kernel_fd(sockets[0].fd), sockets[0].events, 0};
  int ready = poll(&fd, 1, timeout);
  sockets[0].revents = fd.revents;
  return ready;
}
ssize_t rrecv(int rs, void* buf, size_t count, int flags) { return recv(kernel_fd(rs), buf, count, flags); }
ssize_t rsend(int rs, const void* buf, size_t count, int flags) {
  return send(kernel_fd(rs), buf, count, flags | MSG_NOSIGNAL);
}
ssize_t rrecvmsg(int rs, struct msghdr* msg, int flags) { return recvmsg(kernel_fd(rs), msg, flags); }
ssize_t rsendmsg(int rs, const struct msghdr* msg, int flags) {
  return sendmsg(kernel_fd(rs), msg, flags | MSG_NOSIGNAL);
}
