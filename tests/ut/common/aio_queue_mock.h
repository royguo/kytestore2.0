#pragma once

#include <libaio.h>
#include <sys/uio.h>
#include <unistd.h>

#include <array>
#include <cassert>
#include <cerrno>
#include <cstdint>
#include <deque>

// A cooperative RTC owner submits requests and polls their completions. The basic test profile
// models this kernel boundary with positional file operations on the case's private block image.
namespace kytestore::tests::file_io_mock {
class Queue {
 public:
  explicit Queue(unsigned capacity) : capacity_(capacity) {}
  io_context_t context() { return reinterpret_cast<io_context_t>(ring_.data()); }
  int Submit(long count, iocb** requests) {
    long accepted = 0;
    for (; accepted < count && events_.size() < capacity_; ++accepted) {
      auto& r = *requests[accepted];
      ssize_t result;
      switch (r.aio_lio_opcode) {
        case IO_CMD_PREADV:
          result = ::preadv(r.aio_fildes, r.u.v.vec, r.u.v.nr, r.u.v.offset);
          break;
        case IO_CMD_PWRITEV:
          result = ::pwritev(r.aio_fildes, r.u.v.vec, r.u.v.nr, r.u.v.offset);
          break;
        case IO_CMD_FSYNC:
          result = ::fsync(r.aio_fildes);
          break;
        default:
          return accepted ? accepted : -EINVAL;
      }
      io_event e{};
      e.obj = &r;
      e.data = r.data;
      e.res = result < 0 ? -errno : result;
      events_.push_back(e);
      // libaio exposes IOCB_FLAG_RESFD as bit zero in io_set_eventfd().
      if (r.u.c.flags & 1U) {
        uint64_t signal = 1;
        assert(::write(r.u.c.resfd, &signal, sizeof(signal)) == sizeof(signal));
      }
    }
    return accepted || !count ? accepted : -EAGAIN;
  }
  int Poll(long min_count, long count, io_event* out) {
    assert(min_count == 0);
    long taken = 0;
    while (taken < count && !events_.empty()) {
      out[taken++] = events_.front();
      events_.pop_front();
    }
    return taken;
  }
  bool empty() const { return events_.empty(); }

 private:
  // SPDK checks the Linux AIO ring version before using its optional direct-ring fast path.
  // An unrecognized zero version selects the standard io_getevents API.
  std::array<uint32_t, 8> ring_{};
  const unsigned capacity_;
  std::deque<io_event> events_;
};
}  // namespace kytestore::tests::file_io_mock
