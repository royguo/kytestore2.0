#include <photon/thread/thread11.h>

#include <cassert>
#include <cstdlib>
#ifdef KYTE_HAS_SPDK
#include <filesystem>

#include "chunkserver/spdk_chunk.h"
#endif

#include "transport/photon_chunk.h"
#include "transport/rdma/connection.h"
#include "transport/rdma/direct.h"
#include "transport/rdma/protocol.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/stderr_capture.h"

namespace kytestore::tests::chunk_transport {
using namespace kyte::v2::local;
static void DescriptorEdges() {
  using namespace wire;
  rdma::Descriptor offer, decoded;
  offer.count = 2;
  offer.ranges[0] = {4096, 13, 0};
  offer.ranges[1] = {8192, 27, 17};
  Header h{};
  FrameCodec::Encode(h, HeaderSlot::Tag, 31);
  rdma::Descriptor::Bytes bytes;
  offer.Encode(h, bytes);
  assert(decoded.Decode(h, bytes, 2, 40) && decoded.ranges[1].key == 17);
  assert(!decoded.Decode(h, bytes, 0, 40) && !decoded.Decode(h, bytes, 65, 40));
  assert(!decoded.Decode(h, bytes, 2, 41) && !decoded.Decode(h, bytes, 2, 39));
  bytes[13] ^= 1;
  assert(!decoded.Decode(h, bytes, 2, 40));
  bytes[13] ^= 1;
  FrameCodec::Encode(h, HeaderSlot::Tag, 32);
  assert(!decoded.Decode(h, bytes, 2, 40));
  for (const auto r :
       {rdma::RemoteRange{0, 13, 2}, rdma::RemoteRange{4096, 0, 2}, rdma::RemoteRange{UINT64_MAX, 2, 2}}) {
    offer.ranges[0] = r;
    offer.Encode(h, bytes);
    assert(!decoded.Decode(h, bytes, 2, 40));
  }
}
static void PoolMappings() {
  using namespace wire::rdma;
  using Socket = photon::net::ISocketStream;
  alignas(4096) static char blocks[10][4096];
  std::array<memory::DmaMappingSlot, 10> slots;
  std::unique_ptr<photon::net::ISocketServer> listener(NewServer({}, kRegisteredBytes + 2 * 4096));
  assert(listener->bind(0, photon::net::IPAddr("127.0.0.1")) == 0 && listener->listen() == 0);
  photon::net::EndPoint address;
  assert(listener->getsockname(address) == 0);
  std::unique_ptr<Socket> server;
  auto* accepted = photon::thread_enable_join(photon::thread_create11([&] { server.reset(listener->accept()); }));
  std::unique_ptr<photon::net::ISocketClient> dialer(NewClient());
  std::unique_ptr<Socket> sdk(dialer->connect(address));
  photon::thread_join(accepted);
  char marker = 'x';
  assert(sdk && server && sdk->send(&marker, 1) == 1 && server->recv(&marker, 1) == 1);
  std::string source(4096, 'k');
  iovec from{source.data(), source.size()};
  Exposure exposed;
  assert(exposed.Prepare(sdk.get(), {&from, 1}, true));
  exposed.Publish();
  auto& conn = *static_cast<Connection*>(server.get());
  auto transfer = [&](unsigned i) {
    RemoteCursor cursor{exposed};
    iovec to{blocks[i], sizeof(blocks[i])};
    assert(conn.Transfer(cursor, to, &slots[i], {&to, 1}, true, Deadline(1'000'000)) == Placement::Complete);
    assert(cursor.index == 1 && cursor.offset == 0 && !std::memcmp(source.data(), to.iov_base, source.size()));
  };
  transfer(0);
  transfer(1);
  transfer(0);  // Activate a mapping behind another idle registration.
  assert(conn.counters().cache_hits == 1);
  for (unsigned i = 2; i < slots.size(); ++i) transfer(i);
  slots.back().reset();  // Free one backing allocation before the QP, and the others after the QP.
  exposed.Confirm();
  server.reset();
}
#ifdef KYTE_HAS_SPDK
class VolatileJournal final : public ChunkLifecycle {
  uint64_t sequence_ = 0;
  Result Persist(uint64_t, ChunkState& state) override {
    state.chunk_journal_sn = ++sequence_;
    return {};
  }
};
void DirectSpdkCases() {
  const char* temp = std::getenv("KYTE_TEST_DATA");
  auto path =
      ((temp ? std::filesystem::path(temp) : std::filesystem::temp_directory_path()) / "kyte-direct-XXXXXX").string();
  const int fd = mkstemp(path.data());
  assert(fd >= 0 && ftruncate(fd, 64U << 20) == 0 && close(fd) == 0);
  SpdkChunkOptions options;
  options.device = SpdkChunkOptions::Device::Aio;
  options.address = path;
  options.format = true;
  options.device_bytes = 64U << 20;
  options.chunk_bytes = 4U << 20;
  options.batch_pages = 32;
  options.disk_id = "0123456789abcdef0123456789abcdef";
  PhotonSpdkChunkFS fs;
  assert(fs.Initialize(options).ok());
  {
    MemoryLocalKV kv;
    VolatileJournal journal;
    LocalChunkStore store(kv, fs, fs.LogicalCapacity());
    store.SetLifecycle(&journal);
    PhotonChunkServerOptions config;
    config.node_id = "node";
    config.disk_id = "disk";
    config.listen_mode = ChunkListenerMode::Both;
    config.connections.rdma_buffer_budget_bytes = 2 * wire::rdma::kRegisteredBytes;
    PhotonChunkServer server(store, config);
    assert(server.Start().ok());
    ChunkServerEndpoint route{"127.0.0.1", server.port(), server.rdma_port()};
    ChunkServerTarget target{"node", "disk"};
    PhotonChunkClient lane, tcp, second;
    assert(lane.Connect(route, TransportProtocol::kRDMA, 3'000'000, target).ok());
    assert(tcp.Connect(route, TransportProtocol::kTCP, 3'000'000, target).ok());
    assert(lane.Create(123).ok());
    const auto uid = ObservedUid(lane, 123);
    const size_t n = 4 * 64 * kPayloadBytes;
    const std::string value(n, 'y');
    const auto before = fs.stats();
    assert(lane.Append(123, uid, 0, value).ok());
    assert(fs.stats().pages - before.pages == 256);
    std::string observed;
    StderrCapture capture;
    auto prior = tracing::Context::ExchangeCallerTrace({7801, 0, 1});
    assert(lane.Read(123, 0, n, observed).ok() && observed == value);
    tracing::Context::ExchangeCallerTrace(prior);
    const auto logs = capture.Finish();
    assert(logs.find("verbs_direct_bytes=1044992") != logs.npos && logs.find("verbs_mr_hit=8 ") != logs.npos);
    assert(logs.find("qp_write_depth=2") != logs.npos);
    // Cached mappings must be reclaimable to admit the second QP. With both slabs reserved, a read and append
    // complete inline on their original RPC even though the SDK can still expose its ranges.
    assert(second.Connect({route.ip, 0, route.rdma_port}, TransportProtocol::kRDMA, 3'000'000, target).ok());
    assert(second.Append(123, uid, n, value).ok());
    assert(lane.Read(123, n, n, observed).ok() && observed == value);
    assert(tcp.Read(123, n, n, observed).ok() && observed == value);
    second.Close();
    tcp.Close();
    lane.Close();
    server.Stop();
  }
  assert(fs.Close().ok() && unlink(path.c_str()) == 0);
}
#endif
void DirectPayloadCases(const ChunkServerEndpoint& route, PhotonChunkClient& observer) {
  DescriptorEdges();
  PoolMappings();
  const ChunkServerEndpoint only{route.ip, 0, route.rdma_port};
  const ChunkServerTarget identity{"node", "disk"};
  PhotonChunkClient lane;
  auto connect = [&] {
    lane.Close();
    assert(lane.Connect(only, TransportProtocol::kRDMA, 1'000'000, identity).ok());
  };
  connect();
  const uint64_t id = 73;
  assert(lane.Create(id).ok());
  const auto uid = ObservedUid(lane, id);
  std::string a(123457, 'a'), b(345671, 'b'), c(15001, 'c');
  for (auto* value : {&a, &b, &c})
    for (size_t i = 0; i < value->size(); i += 257) (*value)[i] ^= char(i);
  const auto expected = a + b + c;
  const std::string_view parts[]{a, {}, b, c};
  assert(lane.Append(id, uid, 0, "prefix").ok());
  assert(lane.AppendV(id, uid, 6, parts).ok());
  std::string first(3034, '!'), second(expected.size() - 3030, '?');
  iovec destinations[]{{first.data() + 1, 3032}, {second.data() + 1, expected.size() - 3032}};
  assert(lane.ReadIntoV(id, 6, destinations).ok());
  assert(first.front() == '!' && first.back() == '!' && second.front() == '?' && second.back() == '?');
  assert(first.substr(1, first.size() - 2) + second.substr(1, second.size() - 2) == expected);
  // Writable overlapping ranges retain the stream API's ordered scatter semantics.
  std::string overlap(expected.size(), 'x');
  const size_t half = expected.size() / 2;
  iovec alias[]{{overlap.data(), half}, {overlap.data(), expected.size() - half}};
  assert(lane.ReadIntoV(id, 6, alias).ok() && overlap.starts_with(expected.substr(half)));
  std::string read;
  assert(lane.Read(id, 6, expected.size(), read).ok() && read == expected);
  const uint64_t end = expected.size() + 6;
  assert(lane.Append(id, uid, 0, expected).code == Code::kOffsetMismatch);
  assert(lane.Read(id, end, expected.size(), read).code == Code::kReadPastEnd && read.empty());
  uint64_t offset = end;
  for (const char* site : {"KYTE_TEST_EXPOSE_FAIL", "KYTE_TEST_MAP_FAIL_AFTER"}) {
    // CS can exhaust registrations after transferring a prefix. The same RPC falls back to streaming all bytes.
    assert(setenv(site, "1", 1) == 0);
    assert(lane.Append(id, uid, offset, expected).ok());
    assert(setenv(site, "1", 1) == 0);
    assert(lane.Read(id, offset, expected.size(), read).ok() && read == expected);
    unsetenv(site);
    offset += expected.size();
  }
  assert(lane.SetTimeout(40'000).ok());
  assert(setenv("KYTE_TEST_MAP_FAIL_AFTER", "0", 1) == 0 && setenv("KYTE_TEST_DELAY_INLINE", "1", 1) == 0);
  auto late =
      lane.AppendV(id, uid, offset, parts, nullptr, false, nullptr, nullptr, SystemUtil::MonotonicMicros() + 500'000);
  unsetenv("KYTE_TEST_DELAY_INLINE");
  assert(late.code == Code::kDeadlineExceeded);
  client::ChunkInfo unmodified;
  assert(observer.GetInfo(id, unmodified).ok() && unmodified.length == offset);
  for (const char* site : {"KYTE_TEST_DIRECT_CORRUPT", "KYTE_TEST_DESCRIPTOR_DAMAGE", "KYTE_TEST_DIRECT_POST_ERROR",
                           "KYTE_TEST_DIRECT_CQE_ERROR", "KYTE_TEST_DIRECT_STALL"}) {
    connect();
    assert(lane.SetTimeout(150'000).ok());
    assert(setenv(site, "1", 1) == 0);
    const auto result = lane.Append(id, uid, offset, expected);
    unsetenv(site);
    if (std::string_view(site) == "KYTE_TEST_DIRECT_CORRUPT")
      assert(result.code == Code::kCrcFailed);
    else
      assert(result.code == Code::kOutcomeUnknown);
    client::ChunkInfo info;
    assert(observer.GetInfo(id, info).ok() && info.length == offset);
  }
  connect();
  assert(setenv("KYTE_TEST_DIRECT_CORRUPT", "1", 1) == 0);
  assert(lane.Read(id, 6, expected.size(), read).code == Code::kCrcFailed && read.empty());
  unsetenv("KYTE_TEST_DIRECT_CORRUPT");
  // A remote WRITE that never completes cannot outlive reuse of the SDK destination.
  connect();
  assert(lane.SetTimeout(100'000).ok());
  assert(setenv("KYTE_TEST_DIRECT_STALL", "1", 1) == 0);
  assert(!lane.ReadInto(id, 6, expected.size(), overlap.data()).ok());
  unsetenv("KYTE_TEST_DIRECT_STALL");
  assert(observer.Read(id, 6, expected.size(), read).ok() && read == expected);
  for (const auto [setting, value] : {std::pair{"KYTE_RDMA_DIRECT_MIN_BYTES", "0"},
                                      {"KYTE_TEST_READ_DEPTH", "0"},
                                      {"KYTE_TEST_RTS_DEPTH", "0"},
                                      {"KYTE_TEST_SMALL_QP", "1"},
                                      {"KYTE_TEST_SMALL_CQ", "1"}}) {
    assert(setenv(setting, value, 1) == 0);
    connect();
    assert(lane.Append(id, uid, offset, expected).ok());
    assert(lane.Read(id, offset, expected.size(), read).ok() && read == expected);
    offset += expected.size();
    unsetenv(setting);
  }
  connect();
  assert(setenv("KYTE_TEST_VERBS_CLOSE_AFTER_REPLY", "close", 1) == 0);
  assert(lane.Append(id, uid, offset, expected).ok());
  unsetenv("KYTE_TEST_VERBS_CLOSE_AFTER_REPLY");
  assert(observer.Read(id, offset, expected.size(), read).ok() && read == expected);
}
}  // namespace kytestore::tests::chunk_transport
