#include <photon/net/socket.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <photon/thread/thread11.h>

#include <algorithm>
#include <cassert>
#include <future>

#include "client/client_core.h"
#include "common/fault_injection.h"
#include "protocol/chunk_pages.h"
#include "transport/chunk_wire_trace.h"
#include "transport/photon_chunk.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/memory_chunk_fs.h"
#include "ut/common/stderr_capture.h"

namespace kytestore::tests::chunk_transport {
using namespace kyte::v2::local;
static constexpr uint64_t kTimeout = 1'000'000;
static const ChunkServerTarget target{"node", "disk"};

static std::string_view WireRow(std::string_view logs, std::string_view key) {
  const auto pos = logs.find(key);
  assert(pos != logs.npos && logs.find(key, pos + 1) == logs.npos);
  logs.remove_prefix(pos);
  return logs.substr(0, logs.find('\n'));
}

static uint64_t Number(std::string_view row, std::string_view field) {
  const auto pos = row.find(field);
  assert(pos != row.npos);
  row.remove_prefix(pos + field.size());
  uint64_t n;
  assert(SystemUtil::ParseUnsigned(row.substr(0, row.find(' ')), n));
  return n;
}

static void TraceData(PhotonChunkClient& lane, bool loopback) {
  constexpr size_t bytes = 1U << 20;
  assert(lane.Create(2).ok());
  const auto uid = ObservedUid(lane, 2);
  std::string payload(bytes, 'a'), read(bytes, '?');
  for (size_t i = 0; i < bytes; i += protocol::kPayloadBytes) payload[i] = char(i);
  StderrCapture capture;
  const auto prior = tracing::Context::ExchangeCallerTrace({1001, 0, 1});
  assert(lane.Append(2, uid, 0, payload).ok());
  tracing::Context::ExchangeCallerTrace({1002, 0, 1});
  assert(lane.ReadInto(2, 0, bytes, read.data()).ok() && read == payload);
  tracing::Context::ExchangeCallerTrace({1003, UINT64_MAX, 0});
  assert(lane.ReadInto(2, 0, 1, read.data()).ok());
  tracing::Context::ExchangeCallerTrace({1004, 0, 0});
  assert(lane.ReadInto(2, 0, 1, read.data()).ok());
  tracing::Context::ExchangeCallerTrace(prior);
  const auto log = capture.Finish();
  const auto write_cs = WireRow(log, "rpc_wire wire_id=1001 side=cs ");
  const auto read_cs = WireRow(log, "rpc_wire wire_id=1002 side=cs ");
  const auto write_client = WireRow(log, "rpc_wire wire_id=1001 side=client ");
  const auto read_client = WireRow(log, "rpc_wire wire_id=1002 side=client ");
  for (auto row : {write_cs, read_cs, write_client, read_client}) {
    assert(row.find(loopback ? " transport=RDMA " : " transport=TCP ") != row.npos);
    assert(Number(row, " frame_complete=") == 1 && Number(row, " io_errno=") == 0);
    assert(Number(row, " sndbuf_bytes=") > 0 && Number(row, " rcvbuf_bytes=") > 0);
  }
  assert(log.find("wire_id=1003 ") == log.npos && log.find("wire_id=1004 ") == log.npos);
  assert(Number(write_cs, " rx_bytes=") == bytes && Number(write_cs, " rx_max_iov=") == 64);
  assert(Number(write_client, " tx_bytes=") == bytes + wire::Header{}.size());
  assert(Number(write_client, " rx_bytes=") == Number(write_cs, " tx_bytes="));
  assert(Number(read_cs, " rx_bytes=") == 0 && Number(read_cs, " tx_bytes=") == bytes + wire::Header{}.size());
  assert(Number(read_client, " rx_bytes=") == Number(read_cs, " tx_bytes=") &&
         Number(read_client, " rx_max_iov=") == 1);
  assert(Number(read_client, " rx_max_offer_bytes=") == 256U << 10);
  assert(Number(read_client, " rx_header_us=") > 0);
  assert(Number(read_client, " rx_header_us=") <= Number(read_client, " rx_us="));
  assert(Number(write_cs, " tag=") == Number(write_client, " tag="));
  assert(Number(read_cs, " tag=") == Number(read_client, " tag="));
  if (loopback) {
    const size_t frame = std::getenv("KYTE_TEST_VERBS_8K") ? 8192 : wire::rdma::kPayload;
    const auto posts = (bytes + wire::Header{}.size() + frame - 1) / frame;
    assert(Number(write_client, " verbs_data_tx=") == posts);
    assert(Number(read_cs, " verbs_data_tx=") >= posts && Number(read_cs, " verbs_data_tx=") <= posts + 4);
    assert(Number(write_cs, " rx_max_done_bytes=") >= std::min<size_t>(frame - wire::Header{}.size(), 65536));
    assert(Number(write_cs, " rx_calls=") < (bytes + protocol::kPayloadBytes - 1) / protocol::kPayloadBytes);
    if (frame == 8192) assert(Number(write_cs, " verbs_credit_tx=") > 0);
  } else {
    assert(read_cs.find(" verbs_") == read_cs.npos);
  }
}

static void TraceSampling() {
  using wire::Operation;
  constexpr auto sdk = client::RequestOrigin::Sdk;
  assert(setenv("KYTE_CHUNK_WIRE_TRACE_EVERY", "2", 1) == 0);
  wire::ChunkWireTrace::Sampler sampler;
  assert(!sampler.Select({}, Operation::Info, sdk).trace_id);
  assert(!sampler.Select({}, Operation::Read, client::RequestOrigin::Internal).trace_id);
  assert(sampler.Select({9, 0, 0}, Operation::Read, sdk).force_log == 0);
  const auto first = sampler.Select({}, Operation::Append, sdk);
  assert(first.force_log && first.trace_id);
  assert(!sampler.Select({}, Operation::Read, sdk).trace_id);
  const auto next = sampler.Select({}, Operation::Read, sdk);
  assert(next.force_log && next.trace_id != first.trace_id);
  assert(setenv("KYTE_CHUNK_WIRE_TRACE_EVERY", "-1", 1) == 0);
  assert(!wire::ChunkWireTrace::Sampler{}.Select({}, Operation::Append, sdk).trace_id);
  assert(unsetenv("KYTE_CHUNK_WIRE_TRACE_EVERY") == 0);
}

static void ConcurrentIO(const ChunkServerEndpoint& route) {
  // One caller per Blob/Chunk lane keeps eight physical RPCs eligible for admission on the shared storage owner.
  std::array<photon::join_handle*, 8> joins;
  for (size_t i = 0; i < joins.size(); ++i) {
    auto* thread = photon::thread_create11([&, i] {
      PhotonChunkClient lane;
      const uint64_t id = 100 + i;
      assert(lane.Connect({route.ip, 0, route.rdma_port}, KYTESTORE_PREFER_RDMA, kTimeout, target).ok());
      assert(lane.Create(id).ok());
      const auto uid = ObservedUid(lane, id);
      size_t offset = 0;
      for (size_t bytes : {4096, 1 << 20}) {
        std::string value(bytes, char(i + 1)), observed(bytes, '?');
        value.back() ^= 0x55;
        const auto appended = lane.Append(id, uid, offset, value);
        if (!appended.ok())
          std::fprintf(stderr, "concurrent append chunk=%llu bytes=%zu status=%s message=%s\n", (unsigned long long)id,
                       bytes, client::CodeName(appended.code), appended.message.c_str());
        assert(appended.ok());
        assert(lane.ReadInto(id, offset, bytes, observed.data()).ok() && observed == value);
        offset += bytes;
      }
    });
    joins[i] = photon::thread_enable_join(thread);
  }
  for (auto* join : joins) photon::thread_join(join);
}

static void AppendAtDisconnect(const ChunkServerEndpoint& route, PhotonChunkClient& observer, uint64_t id,
                               size_t reply_segment = 0, bool corrupt = false) {
  assert(observer.Create(id).ok());
  const auto uid = ObservedUid(observer, id);
  // Limit the first reply SEND to a real fragment for the truncated cases. Every successful CQE carries a whole SEND.
  if (reply_segment) assert(setenv("KYTE_TEST_VERBS_REPLY_SEGMENT", std::to_string(reply_segment).c_str(), 1) == 0);
  const ChunkServerEndpoint rdma{route.ip, 0, route.rdma_port};
  PhotonChunkClient writer;
  assert(writer.Connect(rdma, KYTESTORE_PREFER_RDMA, kTimeout, target).ok());
  assert(unsetenv("KYTE_TEST_VERBS_REPLY_SEGMENT") == 0);
  const std::string value = "verify";
  assert(setenv("KYTE_TEST_VERBS_CLOSE_AFTER_REPLY", corrupt ? "corrupt" : "close", 1) == 0);
  const auto result = writer.Append(id, uid, 0, value);
  assert(unsetenv("KYTE_TEST_VERBS_CLOSE_AFTER_REPLY") == 0);
  if (reply_segment || corrupt) {
    assert(result.code == Code::kOutcomeUnknown);
    if (corrupt) assert(result.cause == Code::kCrcFailed);
  } else {
    assert(result.ok());
  }
  client::ChunkInfo info;
  std::string output;
  assert(observer.GetInfo(id, info).ok() && info.length == value.size());
  assert(observer.Read(id, 0, value.size(), output).ok() && output == value);
  assert(writer.Connect(rdma, KYTESTORE_PREFER_RDMA, kTimeout, target).ok());
  assert(writer.Read(id, 0, value.size(), output).ok() && output == value);
}

static void Exercise(bool loopback) {
  storage_fixture::MemoryFS fs;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  PhotonChunkServerOptions options;
  options.node_id = target.node_id;
  options.disk_id = target.disk_id;
  if (loopback) {
    options.listen_mode = ChunkListenerMode::Both;
    options.admission.read.mib_per_second = options.admission.write.mib_per_second = 0;
  }
  PhotonChunkServer server(store, options);
  assert(server.Start().ok() && server.port());
  assert((server.rdma_port() != 0) == loopback);
  const ChunkServerEndpoint route{"127.0.0.1", server.port(), server.rdma_port()};
  PhotonChunkClient tcp, reader;
  assert(tcp.Connect(route, KYTESTORE_PREFER_TCP, kTimeout, target).ok());
  assert(reader.Connect(route, KYTESTORE_PREFER_RDMA, kTimeout, target).ok());
  assert(server.GetConnectionStats().active == 2 && server.GetConnectionStats().rdma_active == unsigned(loopback));
  TraceData(reader, loopback);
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
    options.connections.rdma_buffer_budget_bytes = wire::rdma::kRegisteredBytes;
    PhotonChunkServer only(store, options);
    assert(only.Start().ok() && !only.port() && only.rdma_port());
    const ChunkServerTarget second{options.node_id, options.disk_id};
    assert(fallback.Connect({route.ip, 0, only.rdma_port()}, KYTESTORE_PREFER_TCP, kTimeout, second).ok());
    assert(only.GetConnectionStats().rdma_active == 1);
    PhotonChunkClient excess;
    assert(!excess.Connect({route.ip, 0, only.rdma_port()}, KYTESTORE_PREFER_RDMA, kTimeout, second).ok());
    assert(only.GetConnectionStats().memory_rejections == 1);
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
  StderrCapture failed_trace;
  const auto prior = tracing::Context::ExchangeCallerTrace({1005, 0, 1});
  auto lost = reader.Append(1, uid, 11, "!");
  tracing::Context::ExchangeCallerTrace(prior);
  const auto failure = failed_trace.Finish();
  const auto failed_client = WireRow(failure, "rpc_wire wire_id=1005 side=client ");
  assert(Number(failed_client, " frame_complete=") == 0 && Number(failed_client, " io_errno=") != 0);
  assert(Number(WireRow(failure, "rpc_wire wire_id=1005 side=cs "), " frame_complete=") == 0);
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
  if (loopback) {
    ConcurrentIO(route);
    AppendAtDisconnect(route, tcp, 30);
    AppendAtDisconnect(route, tcp, 31, wire::Header{}.size() - 1);
    AppendAtDisconnect(route, tcp, 32, wire::Header{}.size() + 1);
    AppendAtDisconnect(route, tcp, 33, 0, true);
    assert(setenv("KYTE_TEST_VERBS_SEPARATE_FLUSH", "1", 1) == 0);
    AppendAtDisconnect(route, tcp, 34);
    assert(unsetenv("KYTE_TEST_VERBS_SEPARATE_FLUSH") == 0);
  }
  reader.Close();
  tcp.Close();
  server.Stop();
  assert(!server.port() && !server.rdma_port() && !server.GetConnectionStats().active);
}
#ifdef KYTE_ENABLE_RDMA
// Exercise the production CM/verbs adapters against the test provider before the business RPC tests.
static void HandshakeFailures() {
  using namespace wire::rdma;
  for (bool bad_request : {true, false}) {
    std::unique_ptr<photon::net::ISocketServer> listener(NewServer());
    assert(listener->bind(0, photon::net::IPAddr("127.0.0.1")) == 0);
    const auto ep = listener->getsockname();
    std::unique_ptr<photon::net::ISocketClient> dialer(NewClient());
    dialer->timeout(kTimeout);
    // The retry following a transient source port collision must report the final refusal.
    assert(setenv("KYTE_TEST_VERBS_DIAL_ONCE", std::to_string(EADDRINUSE).c_str(), 1) == 0);
    assert(!dialer->connect(ep) && errno == ECONNREFUSED);
    assert(listener->listen() == 0);
    listener->timeout(0);
    assert(!listener->accept() && errno == ETIMEDOUT);
    listener->timeout(kTimeout);
    assert(setenv("KYTE_TEST_VERBS_BAD_HELLO", bad_request ? "request" : "reply", 1) == 0);
    int dial_error = 0;
    auto* worker = photon::thread_create11([&] {
      assert(!dialer->connect(ep));
      dial_error = errno;
    });
    auto* wait = photon::thread_enable_join(worker);
    std::unique_ptr<photon::net::ISocketStream> server(listener->accept());
    if (bad_request)
      assert(!server && errno == EPROTO);
    else
      assert(server);
    photon::thread_join(wait);
    assert(dial_error == (bad_request ? ECONNREFUSED : EPROTO));
    assert(unsetenv("KYTE_TEST_VERBS_BAD_HELLO") == 0);
  }
}

static void NativeEdges() {
  using namespace wire::rdma;
  Peer peer;
  auto hello = Handshake();
  auto bytes = std::span(reinterpret_cast<const unsigned char*>(hello.data()), sizeof(hello));
  assert(peer.Decode(bytes) && !peer.Decode(bytes.first(4)));
  hello[0] = 0;
  assert(!peer.Decode(bytes));
  HandshakeFailures();
  enum class Edge { HeldDma, BadGrant, QueuedReceives, SendTimeout };
  for (auto edge : {Edge::HeldDma, Edge::BadGrant, Edge::QueuedReceives, Edge::SendTimeout}) {
    std::unique_ptr<photon::net::ISocketServer> listener(NewServer());
    assert(listener->bind(0, photon::net::IPAddr("127.0.0.1")) == 0 && listener->listen() == 0);
    photon::net::EndPoint ep;
    assert(listener->getsockname(ep) == 0);
    std::unique_ptr<photon::net::ISocketClient> dialer(NewClient());
    std::unique_ptr<photon::net::ISocketStream> client;
    const auto injected = edge == Edge::BadGrant ? ETIMEDOUT : EADDRINUSE;
    assert(setenv("KYTE_TEST_VERBS_DIAL_ONCE", std::to_string(injected).c_str(), 1) == 0);
    std::unique_ptr<photon::net::ISocketStream> stalled_client, stalled_server;
    if (edge == Edge::HeldDma) {
      assert(setenv("KYTE_TEST_VERBS_STALL_ACCEPT", "1", 1) == 0);
      auto* th = photon::thread_create11([&] { stalled_client.reset(dialer->connect(ep)); });
      auto* wait = photon::thread_enable_join(th);
      stalled_server.reset(listener->accept());
      photon::thread_join(wait);
      assert(stalled_client && stalled_server);
    }
    auto* connect = photon::thread_create11([&] { client.reset(dialer->connect(ep)); });
    auto* join = photon::thread_enable_join(connect);
    std::unique_ptr<photon::net::ISocketStream> server(listener->accept());
    photon::thread_join(join);
    assert(client && server);
    if (stalled_server) {
      char byte;
      stalled_server->timeout(2000);
      assert(stalled_server->recv(&byte, 1) == -1 && errno == ETIMEDOUT);
    }
    iovec records[] = {{const_cast<char*>("first"), 5}, {const_cast<char*>("next"), 4}};
    assert(client->writev(records, 2) == 9);
    char buf[10]{};
    assert(server->read(buf, 3) == 3);
    iovec rest[] = {{buf + 3, 2}, {buf + 5, 4}};
    assert(server->readv(rest, 2) == 6 && std::string_view(buf, 9) == "firstnext");
    assert(!Disconnected(client.get()) && !Disconnected(server.get()));
    if (edge == Edge::QueuedReceives) {
      // SQ and RQ report independently. Put a failed outgoing SEND ahead of three completed incoming SENDs.
      assert(setenv("KYTE_TEST_VERBS_SEND_ERROR", "flush", 1) == 0);
      assert(server->send("?", 1) == 1);
      assert(unsetenv("KYTE_TEST_VERBS_SEND_ERROR") == 0);
      assert(client->write("abc", 3) == 3 && client->write("def", 3) == 3 && client->write("ghi", 3) == 3);
      client.reset();
      // The idle probe may see the CM disconnect before the parser polls the CQ.
      assert(Disconnected(server.get()));
      assert(server->recv(buf, 2) == 2 && std::string_view(buf, 2) == "ab");
      assert(server->recv(buf, 5) == 5 && std::string_view(buf, 5) == "cdefg");
      assert(server->recv(buf, sizeof(buf)) == 2 && std::string_view(buf, 2) == "hi");
      assert(server->recv(buf, 1) == -1 && errno == ECONNRESET);
      assert(server->send("?", 1) == -1 && errno == ECONNRESET);
    } else if (edge == Edge::SendTimeout) {
      assert(setenv("KYTE_TEST_VERBS_SEND_ERROR", "timeout", 1) == 0);
      assert(server->send("?", 1) == 1);
      assert(unsetenv("KYTE_TEST_VERBS_SEND_ERROR") == 0);
      assert(server->recv(buf, 1) == -1 && errno == ETIMEDOUT);
      assert(Disconnected(server.get()) && server->send("?", 1) == -1 && errno == ETIMEDOUT);
    } else if (edge == Edge::BadGrant) {
      assert(setenv("KYTE_TEST_VERBS_BAD_GRANT", "1", 1) == 0);
      assert(client->send("?", 1) == 1);
      assert(server->recv(buf, 1) == -1 && errno == EPROTO);
      unsetenv("KYTE_TEST_VERBS_BAD_GRANT");
    } else {
      assert(setenv("KYTE_TEST_VERBS_HOLD_DMA", "1", 1) == 0);
      client->timeout(5000);
      for (unsigned i = 0; i < kSends; ++i) {
        buf[0] = char('a' + i);
        assert(client->send(buf, 1) == 1);
      }
      buf[0] = '?';
      assert(client->send(buf, 1) == -1 && errno == ETIMEDOUT);
      client.reset();  // The provider validates all still-owned source slots while destroying the QP.
      unsetenv("KYTE_TEST_VERBS_HOLD_DMA");
      assert(server->recv(buf, 1) == -1 && errno == ECONNRESET);
    }
  }
}
#endif
int Entry(int argc, char** argv) {
  if (argc > 2 || (argc == 2 && std::string_view(argv[1]) != "loopback")) return 2;
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
#ifdef KYTE_ENABLE_RDMA
  if (argc == 2) NativeEdges();
#endif
  TraceSampling();
  Exercise(argc == 2);
  return photon::fini();
}
}  // namespace kytestore::tests::chunk_transport
