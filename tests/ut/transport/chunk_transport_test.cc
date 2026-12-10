#include <photon/net/socket.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>

#include <algorithm>
#include <cassert>
#include <future>

#include "client/client_core.h"
#include "common/fault_injection.h"
#include "transport/photon_chunk.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/memory_chunk_fs.h"

namespace kytestore::tests::chunk_transport {
using namespace kyte::v2::local;
static constexpr uint64_t kTimeout = 1'000'000;
static const ChunkServerTarget target{"node", "disk"};

static void Exercise(bool loopback) {
  storage_fixture::MemoryFS fs;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  PhotonChunkServerOptions options;
  options.node_id = target.node_id;
  options.disk_id = target.disk_id;
  if (loopback) options.listen_mode = ChunkListenerMode::Both;
  PhotonChunkServer server(store, options);
  assert(server.Start().ok() && server.port());
  assert((server.rdma_port() != 0) == loopback);
  const ChunkServerEndpoint route{"127.0.0.1", server.port(), server.rdma_port()};
  PhotonChunkClient tcp, reader;
  assert(tcp.Connect(route, KYTESTORE_PREFER_TCP, kTimeout, target).ok());
  assert(reader.Connect(route, KYTESTORE_PREFER_RDMA, kTimeout, target).ok());
  assert(server.GetConnectionStats().active == 2 && server.GetConnectionStats().rdma_active == unsigned(loopback));
  assert(tcp.Create(1).ok());
  const auto uid = ObservedUid(tcp, 1);
  assert(tcp.Append(1, uid, 0, "shared").ok());
  std::string output;
  assert(reader.Read(1, 0, 6, output).ok() && output == "shared");
  assert(reader.Append(1, uid, 6, " disk").ok());
  assert(tcp.Read(1, 0, 11, output).ok() && output == "shared disk");

  // Hold an unused port without listening. Both an absent route and a failed advertised route must work.
  std::unique_ptr<photon::net::ISocketServer> reserved(photon::net::new_tcp_socket_server());
  assert(reserved->bind(0, photon::net::IPAddr("127.0.0.1")) == 0);
  photon::net::EndPoint unused;
  assert(reserved->getsockname(unused) == 0);
  PhotonChunkClient fallback;
  assert(fallback.Connect({route.ip, route.port, unused.port}, KYTESTORE_PREFER_RDMA, kTimeout, target).ok());
  assert(fallback.Read(1, 0, 11, output).ok() && output == "shared disk");
  assert(server.GetConnectionStats().rdma_active == unsigned(loopback));
  assert(!fallback.Connect({route.ip, 0, unused.port}, KYTESTORE_PREFER_RDMA, kTimeout, target).ok());
  assert(!fallback.Connect({}, KYTESTORE_PREFER_TCP, kTimeout, target).ok());
  if (loopback) {
    options.listen_mode = ChunkListenerMode::Rdma;
    options.disk_id = "second";
    PhotonChunkServer only(store, options);
    assert(only.Start().ok() && !only.port() && only.rdma_port());
    const ChunkServerTarget second{options.node_id, options.disk_id};
    assert(fallback.Connect({route.ip, 0, only.rdma_port()}, KYTESTORE_PREFER_TCP, kTimeout, second).ok());
    assert(only.GetConnectionStats().rdma_active == 1);
    // A reachable RDMA port bound to a different disk must never receive the application request.
    assert(fallback.Connect({route.ip, route.port, only.rdma_port()}, KYTESTORE_PREFER_RDMA, kTimeout, target).ok());
    assert(fallback.Read(1, 0, 6, output).ok() && output == "shared");
    assert(!fallback.Connect({route.ip, 0, only.rdma_port()}, KYTESTORE_PREFER_RDMA, kTimeout, target).ok());
    only.Stop();
    options.listen_mode = ChunkListenerMode::Both;
    options.rdma_port = unused.port;
    PhotonChunkServer conflicting(store, options);
    assert(!conflicting.Start().ok() && !conflicting.port() && !conflicting.rdma_port());
  }
#ifdef KYTE_ENABLE_FAULT_INJECTION
  // Drop the reply after an append was sent and committed. Confirm the bytes through an independent connection.
  fault::Configure(1, {{"rpc.send_error", 1000000, 1, 1, Code::kIoError}});
  auto lost = reader.Append(1, uid, 11, "!");
  fault::Reset();
  assert(lost.code == Code::kOutcomeUnknown);
  if (loopback) {
    const auto before = server.GetConnectionStats().rdma_accepted;
    assert(reader.FailedRdmaStream());
    assert(reader.Connect(route, KYTESTORE_PREFER_RDMA, kTimeout, target).ok());
    assert(!reader.FailedRdmaStream() && server.GetConnectionStats().rdma_accepted == before);
    const auto prior = server.GetConnectionStats();
    auto recovered_read = std::async(std::launch::async, [route, uid] {
      client::ClientOptions options;
      options.target = target;
      options.host = route.ip;
      options.port = route.port;
      options.rdma_port = route.rdma_port;
      options.transport_preference = KYTESTORE_PREFER_RDMA;
      options.max_connections = 1;
      std::unique_ptr<client::ClientCore> core;
      assert(client::ClientCore::Open(options, core).ok());
      char bytes[12];
      assert(core->ReadInto(1, 0, sizeof(bytes), bytes, uid).ok());
      // Drop the RDMA reply after the request is sent. The same public read completes on TCP.
      fault::Configure(1, {{"rpc.send_error", 1000000, 1, 1, Code::kIoError}});
      std::fill(std::begin(bytes), std::end(bytes), '?');
      auto result = core->ReadInto(1, 0, sizeof(bytes), bytes, uid);
      fault::Reset();
      assert(result.ok() && std::string_view(bytes, sizeof(bytes)) == "shared disk!");
    });
    while (recovered_read.wait_for(std::chrono::seconds(0)) != std::future_status::ready) photon::thread_usleep(1000);
    recovered_read.get();
    const auto now = server.GetConnectionStats();
    assert(now.rdma_accepted == prior.rdma_accepted + 1);
    assert(now.created + now.reused == prior.created + prior.reused + 2);
  }
  assert(tcp.Read(1, 0, 12, output).ok() && output == "shared disk!");
#endif
  reader.Close();
  tcp.Close();
  server.Stop();
  assert(!server.port() && !server.rdma_port() && !server.GetConnectionStats().active);
}
int Entry(int argc, char** argv) {
  if (argc > 2 || (argc == 2 && std::string_view(argv[1]) != "loopback")) return 2;
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  Exercise(argc == 2);
  return photon::fini();
}
}  // namespace kytestore::tests::chunk_transport
