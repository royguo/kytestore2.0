#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <sys/socket.h>

#include <cassert>
#include <stdexcept>

#include "protocol/control_listener.h"
#include "protocol/control_socket.h"
#include "service/metrics.h"
#include "transport/photon_chunk.h"
#include "ut/common/memory_chunk_fs.h"

namespace kytestore::tests::metrics_reporter_fault {
using namespace kyte::v2::local;
using kyte::protocol::ControlSocket;

static std::string ReceiveSample(int fd) {
  // Consume one whole POST before replying so a retry can be compared byte for byte.
  const IoDeadline deadline(5'000'000);
  std::string headers;
  while (!headers.ends_with("\r\n\r\n")) {
    char c;
    assert(headers.size() < 8192 && ControlSocket::Transfer(fd, {&c, 1}, false, deadline));
    headers.push_back(c);
  }
  constexpr std::string_view field = "\r\nContent-Length: ";
  const auto at = headers.find(field);
  assert(headers.starts_with("POST /write HTTP/") && at != headers.npos);
  const auto start = at + field.size();
  uint64_t n = 0;
  assert(SystemUtil::ParseUnsigned(std::string_view(headers).substr(start, headers.find("\r\n", start) - start), n));
  assert(n && n <= MetricsOptions::kMaxEncodedBytes);
  std::string sample(n, '\0');
  assert(ControlSocket::Transfer(fd, sample, false, deadline));
  return sample;
}
static void Run() {
  kyte::protocol::ControlListener listener;
  std::string first;
  std::atomic<unsigned> calls{0};
  assert(listener
             .Start("127.0.0.1", 0, 1,
                    [&](int fd, unsigned) {
                      auto sample = ReceiveSample(fd);
                      const auto attempt = ++calls;
                      if (attempt == 1) first = sample;
                      if (attempt == 2) assert(sample == first);
                      if (attempt == 3 || attempt == 4) assert(sample != first);
                      const char* status = attempt == 1   ? "503 Unavailable\r\nRetry-After: 0"
                                           : attempt == 3 ? "400 Bad Request"
                                                          : "204 No Content";
                      std::string response =
                          std::string("HTTP/1.1 ") + status + "\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";
                      assert(ControlSocket::Transfer(fd, response, true, IoDeadline(1'000'000)));
                    })
             .ok());
  storage_fixture::MemoryFS disk;
  LocalChunkStore store(disk);
  PhotonChunkServer server(store);
  MetricsOptions options;
  options.node = "fault-test";
  options.remote_write_url = "http://127.0.0.1:" + std::to_string(listener.port()) + "/write";
  enum class Fault { NoMemory, Unexpected, Healthy };
  auto fault = Fault::NoMemory;
  uint64_t timestamp = 1700000000000;
  ChunkServerMetricsReporter reporter(server, options, [&](MetricsSnapshot& s) {
    if (fault == Fault::NoMemory) throw std::bad_alloc();
    if (fault == Fault::Unexpected) throw std::runtime_error("snapshot source unavailable");
    s.timestamp_ms = timestamp;
  });
  auto until = [](auto finished) {
    IoDeadline deadline(8'000'000);
    while (!finished()) {
      assert(!deadline.Expired());
      photon::thread_usleep(1000);
    }
  };
  const auto reserved = memory::GetBudgetSnapshot().external;
  assert(reporter.Collect().code == Code::kIoError);
  assert(reporter.Start().code == Code::kOutOfMemory && !reporter.OpenMetrics());
  assert(memory::GetBudgetSnapshot().external == reserved && calls == 0);
  fault = Fault::Healthy;
  assert(reporter.Start().ok());
  until([&] { return reporter.Stats().successes == 1 && !reporter.Stats().queued; });
  const auto cached = reporter.OpenMetrics();
  assert(cached && reporter.Stats().retries == 1 && calls == 2);
  fault = Fault::Unexpected;
  assert(reporter.Collect().code == Code::kInternal && reporter.OpenMetrics() == cached);
  assert(reporter.Stats().snapshot_skips == 2 && reporter.Stats().published == 1);
  fault = Fault::Healthy;
  ++timestamp;
  assert(reporter.Collect().ok());
  until([&] { return reporter.Stats().permanent_failures == 1 && !reporter.Stats().queued; });
  assert(reporter.Stats().last_http_status == 400 && calls == 3);
  assert(reporter.Collect().ok());  // A duplicate timestamp may refresh the cache but cannot advance remote history.
  until([&] { return reporter.Stats().queue_skips == 1; });
  ++timestamp;
  assert(reporter.Collect().ok());
  until([&] { return reporter.Stats().successes == 2 && !reporter.Stats().queued; });
  assert(calls == 4 && reporter.Stats().attempts == 4 && reporter.Stats().retries == 1);
  reporter.Stop();
  assert(!reporter.OpenMetrics() && reporter.Collect().code == Code::kIoError);
  assert(memory::GetBudgetSnapshot().external == reserved);
}
int Entry(int, char**) {
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  Run();
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::metrics_reporter_fault
