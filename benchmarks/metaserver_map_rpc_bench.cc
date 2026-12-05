#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <fstream>
#include <iostream>
#include <latch>
#include <sstream>
#include <stdexcept>
#include <thread>

#include "kyte/protocol/meta_io.h"
#include "kytestore/system_util.h"

namespace kyte::benchmarks::published_maps {
using Wire = protocol::MetaIoWire;
using Frame = protocol::ControlFrame::Frame;
using Clock = std::chrono::steady_clock;
static constexpr uint64_t kTimeoutUs = 10'000'000;

static void Require(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}

struct PublishedMap {
  meta::BlobId id{};             // Persisted namespace and Blob number from the creating writer.
  uint64_t eof = 0;              // Confirmed absolute EOF after Close, in bytes.
  std::vector<uint64_t> groups;  // Original logical Group IDs in ascending Blob offset order.
  std::array<char, Frame{}.size() + 2 * sizeof(uint64_t)> request{};  // Complete immutable OpenRead RPC.
  std::vector<std::string> blocks;  // Verified wire bodies in response order, including the first status.
};

class Connection {
 public:
  explicit Connection(const sockaddr_in& target) {
    fd_ = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    Require(fd_ >= 0, "cannot open load socket");
    const timeval timeout{static_cast<time_t>(kTimeoutUs / 1'000'000), 0};
    if (setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) < 0 ||
        connect(fd_, reinterpret_cast<const sockaddr*>(&target), sizeof(target)) < 0) {
      close(fd_);
      throw std::runtime_error("cannot connect to the local MS");
    }
  }
  ~Connection() { close(fd_); }
  Connection(const Connection&) = delete;
  Connection& operator=(const Connection&) = delete;
  int fd() const { return fd_; }

 private:
  int fd_;
};

static Wire::Header ReceiveBlock(int fd, const PublishedMap& source, const v2::local::IoDeadline& deadline,
                                 std::string& body) {
  Frame envelope;
  Wire::Header reply;
  Require(protocol::ControlSocket::Transfer(fd, envelope, false, deadline) && Wire::Decode(envelope, reply) &&
              reply.op == Wire::Op::OpenRead && reply.scope == source.id.high && reply.id == meta::OperationId{} &&
              Wire::Receive(fd, reply, body, deadline),
          "invalid or incomplete OpenRead response");
  return reply;
}

static void Capture(const sockaddr_in& target, PublishedMap& source) {
  // Decode one real RPC with the SDK's wire decoder. Validate the bindings against the earlier writer,
  // then retain the exact expected payloads so receiver allocations and map reconstruction stay out of the load.
  meta::RowWriter input;
  input(source.id);
  Frame frame;
  Wire::Encode({Wire::Op::OpenRead, source.id.high, kTimeoutUs}, input.data, frame);
  Require(input.data.size() == source.request.size() - frame.size(), "unexpected OpenRead request width");
  std::ranges::copy(frame, source.request.begin());
  std::ranges::copy(input.data, source.request.begin() + frame.size());
  Connection connection(target);
  v2::local::IoDeadline deadline(kTimeoutUs);
  Require(protocol::ControlSocket::Transfer(connection.fd(), source.request, true, deadline), "cannot send OpenRead");
  std::string body;
  const auto reply = ReceiveBlock(connection.fd(), source, deadline, body);
  meta::RowReader reader(body);
  meta::Status status;
  uint32_t hint;
  reader(status, hint);
  meta::BlobReadMap map;
  Require(status.ok() && !hint &&
              Wire::ReceiveReadMap(connection.fd(), reply, reader, source.id, map, deadline, nullptr).ok() &&
              map.info.first == 0 && map.info.eof == source.eof,
          "MS returned a different published Blob");
  size_t count = 0;
  const auto group_bytes = source.eof / source.groups.size();
  for (uint32_t index = 0; index < map.blocks.size(); ++index) {
    for (const auto& group : map.blocks[index].groups) {
      Require(
          count < source.groups.size() && group.group_id == source.groups[count] && group.start == count * group_bytes,
          "MS returned a different published Group");
      ++count;
    }
    meta::RowWriter expected;
    if (!index)
      expected(status, hint, map.info, static_cast<uint32_t>(map.blocks.size()));
    else
      expected(index);
    expected(map.blocks[index]);
    source.blocks.push_back(std::move(expected.data));
  }
  Require(count == source.groups.size(), "incomplete map");
}

static void Verify(const sockaddr_in& target, const PublishedMap& source) {
  Connection connection(target);
  v2::local::IoDeadline deadline(kTimeoutUs);
  auto request = source.request;
  Require(protocol::ControlSocket::Transfer(connection.fd(), request, true, deadline), "cannot send OpenRead");
  std::string body;
  for (const auto& expected : source.blocks) {
    ReceiveBlock(connection.fd(), source, deadline, body);
    Require(body == expected, "published map bytes changed");
  }
}

static void Run(uint16_t port, const char* manifest, size_t threads, size_t calls) {
  const sockaddr_in target{AF_INET, htons(port), {htonl(INADDR_LOOPBACK)}, {}};
  std::ifstream input(manifest);
  std::vector<PublishedMap> maps;
  for (std::string line; std::getline(input, line);) {
    std::istringstream fields(line);
    auto& source = maps.emplace_back();
    Require(bool(fields >> source.id.high >> source.id.low >> source.eof), "invalid writer manifest");
    for (uint64_t group; fields >> group;) source.groups.push_back(group);
    Require(fields.eof() && !source.groups.empty() && source.eof && source.eof % source.groups.size() == 0,
            "manifest must contain uniformly filled Groups");
    Capture(target, source);
  }
  Require(!maps.empty() && input.eof(), "writer manifest missing or unreadable");
  std::vector<std::exception_ptr> errors(threads);
  std::vector<double> samples(calls);
  std::latch ready(static_cast<ptrdiff_t>(threads)), start(1);
  bool admitted = false;
  std::vector<std::thread> workers;
  try {
    workers.reserve(threads);
    for (size_t worker = 0; worker < threads; ++worker) {
      workers.emplace_back([&, worker] {
        ready.count_down();
        start.wait();
        if (!admitted) return;
        try {
          for (size_t i = worker; i < calls; i += threads) {
            const auto begin = Clock::now();
            Verify(target, maps[(i + i / maps.size()) % maps.size()]);
            samples[i] = std::chrono::duration<double, std::micro>(Clock::now() - begin).count();
          }
        } catch (...) {
          errors[worker] = std::current_exception();
        }
      });
    }
  } catch (...) {
    start.count_down();
    for (auto& worker : workers) worker.join();
    throw;
  }
  ready.wait();
  admitted = true;
  std::cerr << "begin_reads" << std::endl;
  const auto begin = Clock::now();
  start.count_down();
  for (auto& worker : workers) worker.join();
  const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
  std::cerr << "end_reads" << std::endl;
  for (const auto& error : errors)
    if (error) std::rethrow_exception(error);
  std::ranges::sort(samples);
  std::cout << calls << ',' << seconds << ',' << calls / seconds << ',' << samples[(calls - 1) / 2] << ','
            << samples[(99 * calls - 1) / 100] << '\n';
}
}  // namespace kyte::benchmarks::published_maps

int main(int argc, char** argv) try {
  uint64_t port = 0, threads = 0, calls = 0;
  using kytestore::SystemUtil;
  if (argc != 5 || !SystemUtil::ParseUnsigned(argv[1], port) || !port || port > UINT16_MAX ||
      !SystemUtil::ParseUnsigned(argv[3], threads) || !threads || threads > 512 ||
      !SystemUtil::ParseUnsigned(argv[4], calls) || calls < threads || calls > 10'000'000) {
    std::cerr << "Usage: metaserver_map_rpc_bench LOCAL_MS_PORT WRITER_MANIFEST THREADS CALLS\n";
    return 2;
  }
  kyte::benchmarks::published_maps::Run(port, argv[2], threads, calls);
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
