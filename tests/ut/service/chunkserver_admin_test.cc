#include "service/chunkserver_admin.h"

#include <photon/net/socket.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>

#include <cassert>
#include <iostream>
#include <memory>
#include <vector>
namespace kytestore::tests::chunkserver_admin {
using namespace kyte::v2::local;
class AdminTest {
 public:
  class EmptyFS final : public ChunkFS {
   public:
    Result Create(ChunkObjectKey, ChunkCreateProfile, uint64_t) override { return {}; }
    Result ReadPage(ChunkObjectKey, uint64_t, Page&, IoTrace* = nullptr) override { return {}; }
    Result WritePage(ChunkObjectKey, uint64_t, const Page&, IoTrace* = nullptr) override { return {}; }
  };
  static std::unique_ptr<photon::net::ISocketStream> Connect(uint16_t port) {
    std::unique_ptr<photon::net::ISocketClient> client(photon::net::new_tcp_socket_client());
    client->timeout(2000000);
    return std::unique_ptr<photon::net::ISocketStream>(client->connect(photon::net::EndPoint("127.0.0.1", port)));
  }
  static std::string Call(uint16_t port, const std::string& request) {
    auto stream = Connect(port);
    assert(stream);
    stream->timeout(2000000);
    assert(stream->write(request.data(), request.size()) == static_cast<ssize_t>(request.size()));
    std::string response;
    char bytes[2048];
    ssize_t count;
    while ((count = stream->read(bytes, sizeof(bytes))) > 0) response.append(bytes, count);
    return response;
  }
  static std::string Get(const std::string& path = "/config") {
    return "GET " + path + " HTTP/1.1\r\nHost: localhost\r\n\r\n";
  }
  static std::string Put(const std::string& body) {
    return "PUT /config HTTP/1.1\r\nHost: localhost\r\nContent-Type: "
           "application/x-www-form-urlencoded\r\nContent-Length: " +
           std::to_string(body.size()) + "\r\n\r\n" + body;
  }
  static void Test() {
    EmptyFS fs;
    LocalChunkStore store(fs);
    PhotonChunkServer service(store);
    ChunkServerAdminEndpoint admin(service);
    assert(admin.Execute("GET").find("max_control_qps=200000") != std::string::npos);
    assert(admin.Execute("SET sample_window_us=20000 max_control_qps=50000").starts_with("OK"));
    assert(service.GetAdmissionConfig().sample_window_us == 20000);
    assert(service.GetAdmissionConfig().control.max_qps == 50000);
    const char* invalid[] = {"SET",
                             "SET avg_target_us=10000",
                             "SET jitter_ratio=5",
                             "SET sample_window_us=0",
                             "SET max_control_qps=-3",
                             "SET sample_window_us=18446744073709551616",
                             "SET max_control_qps=1 max_control_qps=2",
                             "SET port=1234",
                             "SET chunk_size=4",
                             "SET sample_window_us=30000 nope=1",
                             "SET sample_window_us=30000 max_control_qps=-2",
                             "GET extra",
                             "SET jitter_ratio=5junk",
                             "GET\r",
                             "GET\nSET max_control_qps=1"};
    for (const auto* text : invalid) {
      assert(admin.Execute(text).starts_with("ERR"));
      assert(service.GetAdmissionConfig().sample_window_us == 20000);
      assert(service.GetAdmissionConfig().control.max_qps == 50000);
    }
    assert(admin.Execute(std::string(1025, 'x')).starts_with("ERR"));
    assert(admin.Start().ok());
    assert(admin.port() != 0);
    assert(!admin.Start().ok());
    assert(Call(admin.port(), Get()).starts_with("HTTP/1.1 200"));
    assert(Call(admin.port(), Get("/stats")).find("oldest_age_us=") != std::string::npos);
    assert(Call(admin.port(), Put("read_mib_per_second=-1&write_mib_per_second=0&max_read_qps=0&max_write_qps=-1"))
               .starts_with("HTTP/1.1 200"));
    auto unlimited = service.GetAdmissionConfig();
    assert(unlimited.read == (kyte::AdmissionRate{0, 0}) && unlimited.write == (kyte::AdmissionRate{0, 0}));
    assert(Call(admin.port(), Put("write_mib_per_second=12&max_read_qps=-2")).starts_with("HTTP/1.1 400"));
    assert(service.GetAdmissionConfig() == unlimited);
    assert(Call(admin.port(), Put("sample_window_us=100000&max_control_qps=50000")).starts_with("HTTP/1.1 200"));
    assert(Call(admin.port(), Put("max_control_qps=1x")).starts_with("HTTP/1.1 400"));
    // One command per connection: a pipelined second command must never execute.
    assert(Call(admin.port(), Get() + Put("max_control_qps=123")).starts_with("HTTP/1.1 200"));
    assert(service.GetAdmissionConfig().control.max_qps == 50000);
    assert(Call(admin.port(), Put(std::string(1025, 'x'))).starts_with("HTTP/1.1 413"));
    assert(Call(admin.port(), Get("/missing")).starts_with("HTTP/1.1 404"));
    assert(
        Call(admin.port(), "GET /config HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\ncontent-length: 0\r\n\r\n")
            .starts_with("HTTP/1.1 400"));
    assert(Call(admin.port(), "GET /config HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n")
               .starts_with("HTTP/1.1 501"));
    assert(Call(admin.port(), "PUT /config HTTP/1.1\r\nHost: localhost\r\nContent-Length: -1\r\n\r\n")
               .starts_with("HTTP/1.1 400"));
    assert(
        Call(admin.port(),
             "PUT /config HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nContent-Type: application/json\r\n\r\n")
            .starts_with("HTTP/1.1 415"));
    assert(Call(admin.port(), Put("max_control_qps=%35")).starts_with("HTTP/1.1 200"));
    assert(Call(admin.port(), Put("max_control_qps=%xx")).starts_with("HTTP/1.1 400"));
    assert(
        Call(admin.port(), "GET /config HTTP/1.1\r\nHost: localhost\r\nPadding: " + std::string(4096, 'x') + "\r\n\r\n")
            .starts_with("HTTP/1.1 431"));
    assert(Call(admin.port(), Put("max_control_qps=%001")).starts_with("HTTP/1.1 400"));
    assert(Call(admin.port(), "DELETE /config HTTP/1.1\r\nHost: localhost\r\n\r\n").starts_with("HTTP/1.1 405"));
    assert(Call(admin.port(), "GET /config HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 400"));
    assert(Call(admin.port(), "PUT /config HTTP/1.1\r\nHost: localhost\r\n\r\n").starts_with("HTTP/1.1 411"));
    assert(Call(admin.port(),
                "PUT /config HTTP/1.1\r\nHost: localhost\r\nContent-Type: "
                "application/x-www-form-urlencoded\r\nContent-Length: 100\r\n\r\nx")
               .empty());
    auto idle = Connect(admin.port());
    assert(idle);
    idle->timeout(2000000);
    char byte;
    assert(idle->read(&byte, 1) == 0);  // absolute idle deadline closes.
    // Saturate bounded management handlers; the extra connection is shed without
    // allocating another handler. Existing connections still have 1s deadlines.
    std::vector<std::unique_ptr<photon::net::ISocketStream>> idle_clients;
    for (unsigned i = 0; i < ChunkServerAdminOptions{}.max_connections + 1; ++i) {
      idle_clients.push_back(Connect(admin.port()));
      assert(idle_clients.back());
      photon::thread_usleep(12000);
    }
    idle_clients.back()->timeout(500000);
    assert(idle_clients.back()->read(&byte, 1) == 0);
    idle_clients.clear();
    photon::thread_usleep(20000);
    auto pending = Connect(admin.port());
    assert(pending);
    photon::thread_usleep(20000);  // allow accepted handler to register.
    admin.Stop();
    admin.Stop();
    pending->timeout(2000000);
    assert(pending->read(&byte, 1) <= 0);
    assert(admin.Start().ok());
    assert(Call(admin.port(), Get()).starts_with("HTTP/1.1 200"));
    admin.Stop();
  }
};
int Entry(int, char**) {
  assert(photon::init(photon::INIT_EVENT_EPOLL, 0) == 0);
  AdminTest::Test();
  photon::fini();
  std::cout << "PASS admin loopback, atomic update, parser rejection, bounds, timeout, shutdown\n";
  return 0;
}
}  // namespace kytestore::tests::chunkserver_admin
