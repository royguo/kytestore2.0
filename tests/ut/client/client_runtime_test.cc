#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstring>
#include <functional>
#include <future>
#include <iostream>
#include <thread>

#include "common/crc32c.h"
#include "kytestore/c/client.h"
#include "kytestore/chunk_sdk.h"
#include "ut/common/target_handshake.h"
namespace kytestore::tests::client_runtime {

using Header = kytestore::wire::Header;
uint64_t Decode(const Header& header, size_t slot) {
  uint64_t value = 0;
  for (size_t i = 0; i < 8; ++i) value = (value << 8) | header[8 * slot + i];
  return value;
}
void Encode(Header& header, size_t slot, uint64_t value) {
  for (size_t i = 0; i < 8; ++i) header[8 * slot + i] = static_cast<unsigned char>(value >> (56 - 8 * i));
}
uint32_t FrameCrc(Header header, std::string_view body = {}) {
  Encode(header, 6, 0);
  return kyte::v2::local::ExtendCrc32c(
      kyte::v2::local::Crc32c({reinterpret_cast<const char*>(header.data()), header.size()}), body);
}
void Receive(int fd, void* data, size_t size) {
  auto* bytes = static_cast<char*>(data);
  while (size) {
    const auto n = recv(fd, bytes, size, 0);
    assert(n > 0);
    bytes += n;
    size -= n;
  }
}
Header Request(int fd) {
  Header header{};
  Receive(fd, header.data(), header.size());
  std::string body;
  if ((Decode(header, 1) & 255) == 2) {
    body.resize(Decode(header, 4));
    Receive(fd, body.data(), body.size());
  }
  assert(Decode(header, 0) == kytestore::wire::kMagic &&
         Decode(header, 6) ==
             ((uint64_t((Decode(header, 1) & 255) == 2 ? FrameCrc(header) : 0) << 32) | FrameCrc(header, body)));
  return header;
}
void Success(int fd, const Header& request) {
  Header response{};
  Encode(response, 0, Decode(request, 0));
  Encode(response, 5, Decode(request, 5));
  Encode(response, 6, FrameCrc(response));
  assert(send(fd, response.data(), response.size(), MSG_NOSIGNAL) == static_cast<ssize_t>(response.size()));
}
struct Peer {
  int listener;        // Test peer's listening socket.
  uint16_t port;       // Loopback TCP port assigned to the peer.
  std::thread worker;  // Thread serving responses from the fixture.
  explicit Peer(std::function<void(int)> handler) {
    listener = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    assert(listener >= 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    assert(bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0);
    socklen_t length = sizeof(address);
    assert(getsockname(listener, reinterpret_cast<sockaddr*>(&address), &length) == 0);
    port = ntohs(address.sin_port);
    assert(listen(listener, 4) == 0);
    worker = std::thread([this, handler = std::move(handler)] {
      const int fd = accept(listener, nullptr, nullptr);
      assert(fd >= 0);
      timeval timeout{5, 0};
      assert(setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0);
      assert(TargetHandshake::Serve(fd));
      handler(fd);
      shutdown(listener, SHUT_RDWR);
      close(fd);
    });
  }
  ~Peer() {
    worker.join();
    close(listener);
  }
};
kytestore_client_t* Open(uint16_t port, uint32_t count = 256, uint64_t bytes = 64ULL << 20,
                         uint64_t timeout = 2000000) {
  kytestore_client_options_t options;
  kytestore_client_options_init(&options);
  options.port = port;
  options.max_inflight_requests = count;
  options.max_inflight_bytes = bytes;
  options.timeout_us = timeout;
  kytestore_client_t* client = nullptr;
  kytestore_error_t error{};
  const auto code = kytestore_client_open(&options, &client, &error);
  if (code) std::cerr << error.message << '\n';
  assert(code == KYTESTORE_OK && client);
  return client;
}
void InvalidOptions() {
  kytestore_client_options_t options;
  kytestore_client_options_init(&options);
  kytestore_client_t* client = nullptr;
  kytestore_error_t error{};
  assert(kytestore_client_open(&options, &client, &error) == KYTESTORE_INVALID_ARGUMENT && !client);
  options.port = 1;
  options.abi_version = 999;
  assert(kytestore_client_open(&options, &client, &error) == KYTESTORE_INVALID_ARGUMENT);
  options.abi_version = KYTESTORE_CLIENT_ABI_VERSION;
  options.struct_size = 8;
  assert(kytestore_client_open(&options, &client, &error) == KYTESTORE_INVALID_ARGUMENT);
  options.struct_size = sizeof(options);
  options.host = "not-an-ip";
  assert(kytestore_client_open(&options, &client, &error) == KYTESTORE_INVALID_ARGUMENT);
  assert(kytestore_chunk_create(nullptr, 1, &error) == KYTESTORE_INVALID_ARGUMENT);
  assert(error.message[0] != '\0');
  // Bind without listening, so the reserved port deterministically refuses connect.
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  assert(fd >= 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  assert(bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0);
  socklen_t length = sizeof(address);
  assert(getsockname(fd, reinterpret_cast<sockaddr*>(&address), &length) == 0);
  options.host = "127.0.0.1";
  options.port = ntohs(address.sin_port);
  for (int i = 0; i < 3; ++i)
    assert(kytestore_client_open(&options, &client, &error) == KYTESTORE_UNAVAILABLE && !client);
  close(fd);
}
void LostResponse() {
  std::atomic<int> received{0};
  Peer peer([&](int fd) {
    auto request = Request(fd);
    assert(Decode(request, 1) == 2);
    ++received;
  });
  auto* client = Open(peer.port);
  kytestore_error_t error{};
  assert(kytestore_chunk_append(client, 1, 7, 0, "payload", 7, &error) == KYTESTORE_OUTCOME_UNKNOWN);
  assert(kytestore_chunk_append(client, 1, 7, 0, "payload", 7, &error) == KYTESTORE_UNAVAILABLE);
  assert(received == 1);  // Reconnecting never replays the uncertain write.
  kytestore_client_close(client);
}
void LimitsAndShutdown(uint32_t count, uint64_t bytes) {
  std::promise<void> received, release;
  auto released = release.get_future();
  Peer peer([&](int fd) {
    const auto request = Request(fd);
    received.set_value();
    released.wait();
    Success(fd, request);
  });
  auto* client = Open(peer.port, count, bytes);
  auto first = std::async(std::launch::async, [&] { return kytestore_chunk_create(client, 1, nullptr); });
  assert(received.get_future().wait_for(std::chrono::seconds(2)) == std::future_status::ready);
  assert(kytestore_chunk_create(client, 2, nullptr) == KYTESTORE_BUSY);
  auto shutdown = std::async(std::launch::async, [&] { return kytestore_client_shutdown(client, nullptr); });
  bool closed = false;
  for (unsigned i = 0; i < 1000; ++i) {
    const auto code = kytestore_chunk_create(client, 3, nullptr);
    assert(code == KYTESTORE_CLOSED || code == KYTESTORE_BUSY);
    if (code == KYTESTORE_CLOSED) {
      closed = true;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  assert(closed);
  assert(shutdown.wait_for(std::chrono::milliseconds(10)) == std::future_status::timeout);
  release.set_value();
  assert(first.get() == KYTESTORE_OK && shutdown.get() == KYTESTORE_OK);
  assert(kytestore_client_shutdown(client, nullptr) == KYTESTORE_OK);
  kytestore_client_close(client);
}
void ReadTimeout() {
  std::promise<void> release;
  auto released = release.get_future();
  Peer peer([&](int fd) {
    const auto request = Request(fd);
    assert(Decode(request, 1) == 3);
    released.wait();
  });
  auto* client = Open(peer.port, 8, 64ULL << 20, 30000);
  char output = 'x';
  uint64_t bytes = 123;
  assert(kytestore_chunk_read(client, 1, 0, &output, 1, &bytes, nullptr) == KYTESTORE_IO_TIMEOUT);
  assert(output == 'x' && bytes == 0);
  release.set_value();
  kytestore_client_close(client);
}
void InvalidResponse() {
  Peer peer([](int fd) {
    auto request = Request(fd);
    Encode(request, 5, Decode(request, 5) + 1);
    Success(fd, request);
  });
  auto* client = Open(peer.port);
  assert(kytestore_chunk_create(client, 1, nullptr) == KYTESTORE_OUTCOME_UNKNOWN);
  kytestore_client_close(client);
}
void IdleThenFragmentedResponse() {
  Peer peer([](int fd) {
    const auto request = Request(fd);
    Header response{};
    Encode(response, 0, Decode(request, 0));
    Encode(response, 5, Decode(request, 5));
    Encode(response, 6, FrameCrc(response));
    assert(send(fd, response.data(), 24, MSG_NOSIGNAL) == 24);
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    assert(send(fd, response.data() + 24, response.size() - 24, MSG_NOSIGNAL) == ssize_t(response.size() - 24));
  });
  auto* client = Open(peer.port, 8, 64ULL << 20, 100000);
  std::this_thread::sleep_for(std::chrono::milliseconds(150));
  assert(kytestore_chunk_create(client, 1, nullptr) == KYTESTORE_OK);
  kytestore_client_close(client);
}
void CorruptResponses() {
  for (unsigned mode = 0; mode < 5; ++mode) {
    Peer peer([&](int fd) {
      const auto request = Request(fd);
      Header response{};
      Encode(response, 0, Decode(request, 0));
      Encode(response, 5, Decode(request, 5));
      std::string body = mode == 3 ? "" : "payload";
      Encode(response, 4, body.size());
      Encode(response, 6, FrameCrc(response, body));
      if (mode == 3)
        Encode(response, 6, Decode(response, 6) ^ 1);
      else if (mode == 4)
        body.back() ^= 1;
      else
        body[0] ^= 1;
      assert(send(fd, response.data(), response.size(), MSG_NOSIGNAL) == ssize_t(response.size()));
      if (!body.empty()) assert(send(fd, body.data(), body.size(), MSG_NOSIGNAL) == ssize_t(body.size()));
    });
    if (mode == 4) {
      auto* client = Open(peer.port);
      char output[11] = "??????????";
      const iovec buffers[] = {{output + 6, 3}, {output, 4}};
      assert(kytestore_chunk_read_unitv(client, 1, 42, 0, buffers, 2, nullptr) == KYTESTORE_CRC_FAILED);
      assert(output[4] == '?' && output[5] == '?' && output[9] == '?');
      kytestore_client_close(client);
    } else if (mode == 2) {
      kytestore::ChunkSdk sdk;
      kytestore::ChunkSdkOptions options;
      options.port = peer.port;
      options.max_connections = 1;  // The fixture accepts one socket and corrupts that response.
      assert(sdk.Open(options).ok());
      std::string output = "original";
      const auto result = sdk.ReadChunk(1, 0, 7, output);
      assert(result.code == KYTESTORE_CRC_FAILED && output.empty());
    } else {
      auto* client = Open(peer.port);
      kytestore_error_t error{};
      uint64_t n = 99;
      char output[8] = "???????";
      auto code = mode == 3   ? kytestore_chunk_create(client, 1, &error)
                  : mode == 0 ? kytestore_chunk_read(client, 1, 0, output, 7, &n, &error)
                              : kytestore_chunk_read_into(client, 1, 0, output, 7, &n, &error);
      assert(code == (mode == 3 ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_CRC_FAILED));
      assert(std::strstr(error.message, "CRC32C"));
      if (mode < 2) assert(n == 0);
      if (mode == 0) assert(std::strcmp(output, "???????") == 0);
      kytestore_client_close(client);
    }
  }
}
void AllocationAdmission() {
  Peer peer([](int fd) {
    const auto request = Request(fd);
    assert(Decode(request, 1) == 1);
    Success(fd, request);
  });
  auto* client = Open(peer.port, 8, 65536, 30000);
  unsigned called = 0;
  uint64_t n = 99;
  auto allocate = [](void* context, uint64_t) -> void* {
    ++*static_cast<unsigned*>(context);
    return nullptr;
  };
  assert(kytestore_chunk_read_allocated(client, 1, 0, 1 << 20, allocate, &called, &n, nullptr) ==
         KYTESTORE_REQUEST_TOO_LARGE);
  assert(kytestore_chunk_read_allocated(client, 1, 0, KYTESTORE_IO_HARD_LIMIT + 1, allocate, &called, &n, nullptr) ==
         KYTESTORE_REQUEST_TOO_LARGE);
  assert(kytestore_chunk_read_allocated(client, 1, UINT64_MAX, 1, allocate, &called, &n, nullptr) ==
         KYTESTORE_OFFSET_OVERFLOW);
  assert(called == 0 && n == 0);
  assert(kytestore_chunk_read_allocated(client, 1, 0, 8, allocate, &called, &n, nullptr) == KYTESTORE_OUT_OF_MEMORY);
  assert(called == 1 && n == 0);
  char buffer[8];
  auto slow = [](void* context, uint64_t) -> void* {
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    return context;
  };
  assert(kytestore_chunk_read_allocated(client, 1, 0, 8, slow, buffer, &n, nullptr) == KYTESTORE_DEADLINE_EXCEEDED);
  assert(kytestore_chunk_create(client, 1, nullptr) == KYTESTORE_OK);  // Failed preparations released every permit.
  kytestore_client_close(client);
}
void ShutdownDuringAllocation() {
  Peer peer([](int fd) {
    char byte;
    assert(recv(fd, &byte, 1, 0) == 0);
  });
  auto* client = Open(peer.port, 1);
  struct Context {
    std::promise<void> entered;  // Signals that the callback has started.
    std::promise<void> release;  // Controls when the callback may return.
    char buffer[8];              // Borrowed read buffer kept alive through completion.
  } context;
  auto read = std::async(std::launch::async, [&] {
    const auto caller = std::this_thread::get_id();
    uint64_t n = 99;
    struct Capture {
      Context& context;        // Callback state retained for this observation.
      std::thread::id caller;  // Thread that originally submitted the operation.
    } capture{context, caller};
    auto allocate = [](void* ptr, uint64_t bytes) -> void* {
      auto& c = *static_cast<Capture*>(ptr);
      assert(bytes == 8 && std::this_thread::get_id() == c.caller);
      c.context.entered.set_value();
      c.context.release.get_future().wait();
      return c.context.buffer;
    };
    auto code = kytestore_chunk_read_allocated(client, 1, 0, 8, allocate, &capture, &n, nullptr);
    assert(n == 0);
    return code;
  });
  context.entered.get_future().wait();
  unsigned allocated = 0;
  uint64_t bytes = 99;
  auto no_allocate = [](void* context, uint64_t) -> void* {
    ++*static_cast<unsigned*>(context);
    return nullptr;
  };
  assert(kytestore_chunk_read_allocated(client, 1, 0, 8, no_allocate, &allocated, &bytes, nullptr) == KYTESTORE_BUSY);
  assert(allocated == 0 && bytes == 0);
  auto close = std::async(std::launch::async, [&] { return kytestore_client_shutdown(client, nullptr); });
  for (;;) {
    const auto code = kytestore_chunk_create(client, 2, nullptr);
    if (code == KYTESTORE_CLOSED) break;
    assert(code == KYTESTORE_BUSY);
    std::this_thread::yield();
  }
  assert(close.wait_for(std::chrono::milliseconds(20)) == std::future_status::timeout);
  context.release.set_value();
  assert(read.get() == KYTESTORE_CLOSED && close.get() == KYTESTORE_OK);
  kytestore_client_close(client);
}
void ExplicitRequestCrcRejection() {
  Peer peer([](int fd) {
    const auto request = Request(fd);
    Header response{};
    Header fields{};
    Encode(fields, 0, Decode(request, 2));
    Encode(fields, 1, UINT64_MAX);
    std::string body(reinterpret_cast<const char*>(fields.data()), 32);
    body += "RPC request CRC32C mismatch; storage not executed";
    Encode(response, 0, Decode(request, 0));
    Encode(response, 1, KYTESTORE_CRC_FAILED);
    Encode(response, 2, 32);
    Encode(response, 3, UINT64_MAX);
    Encode(response, 4, body.size());
    Encode(response, 5, Decode(request, 5));
    Encode(response, 6, FrameCrc(response, body));
    assert(send(fd, response.data(), response.size(), MSG_NOSIGNAL) == ssize_t(response.size()));
    assert(send(fd, body.data(), body.size(), MSG_NOSIGNAL) == ssize_t(body.size()));
  });
  auto* client = Open(peer.port);
  assert(kytestore_chunk_append(client, 1, 7, 0, "data", 4, nullptr) == KYTESTORE_CRC_FAILED);
  assert(kytestore_chunk_append(client, 1, 7, 0, "data", 4, nullptr) == KYTESTORE_UNAVAILABLE);
  kytestore_client_close(client);
}
void OversizedErrorResponse() {
  Peer peer([](int fd) {
    const auto request = Request(fd);
    Header response{};
    Encode(response, 0, Decode(request, 0));
    Encode(response, 1, KYTESTORE_IO_ERROR);
    Encode(response, 4, 4097);
    Encode(response, 5, Decode(request, 5));
    assert(send(fd, response.data(), response.size(), MSG_NOSIGNAL) == ssize_t(response.size()));
  });
  auto* client = Open(peer.port);
  char output = '?';
  uint64_t n = 99;
  assert(kytestore_chunk_read(client, 1, 0, &output, 1, &n, nullptr) == KYTESTORE_PROTOCOL_ERROR);
  assert(output == '?' && n == 0);
  kytestore_client_close(client);
}
int Entry(int, char**) {
  InvalidOptions();
  LostResponse();
  LimitsAndShutdown(1, 64ULL << 20);
  LimitsAndShutdown(8, 8192);
  ReadTimeout();
  InvalidResponse();
  IdleThenFragmentedResponse();
  CorruptResponses();
  AllocationAdmission();
  ShutdownDuringAllocation();
  ExplicitRequestCrcRejection();
  OversizedErrorResponse();
  std::cout << "PASS Client C ABI/runtime: invalid/open failure, unknown outcome, no replay, count/bytes limits, "
               "timeout, shutdown drain\n";
  return 0;
}
}  // namespace kytestore::tests::client_runtime
