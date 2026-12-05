#include <arpa/inet.h>
#include <signal.h>
#include <sys/socket.h>

#include <cassert>
#include <filesystem>
#include <fstream>
#include <thread>

#include "common/dashboard.h"
#include "protocol/control_socket.h"
#include "service/chunkserver_runner.h"
#include "service/mock_repair_topology.h"
#include "service/store_identity.h"
#include "ut/common/memory_chunk_fs.h"

namespace kytestore::tests::chunkserver_host_fault {
using namespace kyte::v2::local;
namespace fs = std::filesystem;
enum class Fault { Open, Recover, Close, Healthy };
struct Fixture {
  Fault fault = Fault::Open;                       // Failure returned by the injected data backend.
  unsigned opens = 0, recoveries = 0, closes = 0;  // Attempts at each stage, including failed ones.
};
static Fixture* current;
class Disk final : public storage_fixture::MemoryFS {
 public:
  Result Recover(MemoryLocalKV&, RecoveryStats&) override {
    ++current->recoveries;
    return current->fault == Fault::Recover ? Result{Code::kCorruption, "recovery failed"} : Result{};
  }
  Result Close() override {
    ++current->closes;
    return current->fault == Fault::Close ? Result{Code::kIoError, "close failed"} : Result{};
  }
};
static Result Open(const ChunkServerConfig&, DiskMetadataDirectory& identity, MetadataBudget&,
                   std::unique_ptr<ChunkFS>& disk) {
  ++current->opens;
  assert(identity.disk_id().size() == 32);
  if (current->fault == Fault::Open) return {Code::kIoError, "open failed"};
  disk = std::make_unique<Disk>();
  return {};
}

static uint16_t Port() {
  IoUtil::Fd fd(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  socklen_t size = sizeof(address);
  assert(fd.value >= 0 && ::bind(fd.value, reinterpret_cast<sockaddr*>(&address), size) == 0);
  assert(::getsockname(fd.value, reinterpret_cast<sockaddr*>(&address), &size) == 0);
  return ntohs(address.sin_port);
}
static std::string Request(uint16_t port, std::string request) {
  using namespace std::chrono_literals;
  IoDeadline deadline(8'000'000);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons(port);
  while (!deadline.Expired()) {
    IoUtil::Fd fd(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
    assert(fd.value >= 0);
    if (::connect(fd.value, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0) {
      if (kyte::protocol::ControlSocket::Transfer(fd.value, request, true, deadline)) {
        timeval timeout{2, 0};
        assert(::setsockopt(fd.value, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0);
        std::string response;
        char part[2048];
        ssize_t n;
        while ((n = ::recv(fd.value, part, sizeof(part), 0)) > 0) response.append(part, n);
        if (n == 0 && response.starts_with("HTTP/1.1 200")) return response;
      }
    }
    std::this_thread::sleep_for(20ms);
  }
  assert(false && "host did not serve the requested admin operation");
  return {};
}

int Entry(int argc, char** argv) {
  assert(argc == 2);
  const fs::path dir(argv[1]), data = dir / "data", metadata = dir / "meta";
  fs::create_directory(data);
  std::ofstream(data / ChunkServerConfig::kAioImageName).close();
  fs::resize_file(data / ChunkServerConfig::kAioImageName, 32U << 20);
  const auto admin = Port();
  const std::vector<std::string> base{"host",
                                      "0",
                                      "--disk-data-dir=" + data.string(),
                                      "--disk-meta-dir=" + metadata.string(),
                                      "--node-config-dir=" + (dir / "node").string(),
                                      "--admin-port=" + std::to_string(admin),
                                      "--" + std::string(kyte::dashboard::Options::kPort) + "=0"};
  Fixture fixture;
  current = &fixture;
  auto run = [&](std::vector<std::string> args) {
    std::vector<char*> raw;
    for (auto& arg : args) raw.push_back(arg.data());
    return ChunkServerHost::Main(raw.size(), raw.data(), Open);
  };
  assert(run({"host", "--help"}) == 0);
  assert(run({"host", "--unknown-argument"}) == 2);
  auto args = base;
  args.emplace_back("--check-config");
  assert(run(args) == 0 && !fs::exists(metadata));
  assert(run(base) == 1 && !fixture.opens);
  args = base;
  args.emplace_back("--format-spdk");
  assert(run(args) == 1 && fixture.opens == 1 && fixture.closes == 0);
  const auto disk_id = [&] {
    DiskMetadataDirectory inspection;
    assert(inspection.OpenForInspection(metadata).ok());
    return inspection.disk_id();
  }();
  fixture.fault = Fault::Recover;
  assert(run(base) == 1 && fixture.recoveries == 1 && fixture.closes == 1);
  for (auto fault : {Fault::Close, Fault::Healthy}) {
    fixture.fault = fault;
    std::thread peer([&] {
      const auto initial = Request(admin, "GET /config HTTP/1.1\r\nHost: localhost\r\n\r\n");
      assert(initial.find("repair_window_pages=") != initial.npos);
      const std::string update = "repair_window_pages=11&heartbeat_interval_seconds=2&metrics_interval_seconds=2";
      Request(admin,
              "PUT /config HTTP/1.1\r\nHost: localhost\r\nContent-Type: "
              "application/x-www-form-urlencoded\r\nContent-Length: " +
                  std::to_string(update.size()) + "\r\n\r\n" + update);
      const auto after = Request(admin, "GET /config HTTP/1.1\r\nHost: localhost\r\n\r\n");
      assert(after.find("repair_window_pages=11") != after.npos &&
             after.find("heartbeat_interval_seconds=2") != after.npos);
      assert(::kill(::getpid(), SIGTERM) == 0);
    });
    const int status = run(base);
    peer.join();
    assert(status == (fault == Fault::Close ? 1 : 0));
    DiskMetadataDirectory inspection;
    assert(inspection.OpenForInspection(metadata).ok() && inspection.disk_id() == disk_id);
  }
  assert(fixture.opens == 4 && fixture.recoveries == 3 && fixture.closes == 3);
  current = nullptr;
  return 0;
}
}  // namespace kytestore::tests::chunkserver_host_fault
