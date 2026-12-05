#include <photon/net/socket.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <photon/thread/thread11.h>

#include <array>
#include <cassert>
#include <iostream>
#include <map>

#include "common/system_util.h"
#include "transport/photon_chunk.h"
#include "transport/photon_wire.h"
#include "ut/common/chunk_instance.h"
namespace kytestore::tests::photon_admission {
using namespace kyte::v2::local;
class AdmissionTest {
 public:
  static void Check(const Result& result) {
    if (!result.ok()) {
      std::cerr << result.message << '\n';
      std::abort();
    }
  }
  class GateFS final : public ChunkFS {
   public:
    std::map<std::pair<uint64_t, uint64_t>, Page> pages;
    bool gate = false, entered = false, release = false;
    uint64_t writes = 0;
    Result Create(ChunkObjectKey, ChunkCreateProfile, uint64_t) override { return {}; }
    Result ReadPage(ChunkObjectKey object, uint64_t index, Page& page, IoTrace* = nullptr) override {
      const auto id = object.id;
      page = pages.at({id, index});
      return {};
    }
    Result WritePage(ChunkObjectKey object, uint64_t index, const Page& page, IoTrace* = nullptr) override {
      const auto id = object.id;
      ++writes;
      if (gate) {
        entered = true;
        while (!release) photon::thread_usleep(100);
      }
      pages[{id, index}] = page;
      return {};
    }
  };
  struct Writer {
    PhotonChunkClient& client;  // Client making the concurrent write.
    Result result;              // Final write result.
    void Run() { result = client.Append(1, kytestore::tests::ObservedUid(client, 1), 0, "accepted"); }
  };
  static void WaitEntered(GateFS& fs) {
    for (unsigned i = 0; !fs.entered && i < 10000; ++i) photon::thread_usleep(100);
    assert(fs.entered);
  }
  static std::unique_ptr<photon::net::ISocketStream> ConnectRaw(uint16_t port, bool bind_target = true) {
    std::unique_ptr<photon::net::ISocketClient> client(photon::net::new_tcp_socket_client());
    auto* stream = client->connect(photon::net::EndPoint(photon::net::IPAddr("127.0.0.1"), port));
    assert(stream);
    stream->timeout(500000);
    kytestore::ChunkServerTarget actual;
    if (bind_target)
      Check(kytestore::wire::PhotonWireIO::BindTarget(stream, RpcRequestSource::Sdk, {}, actual,
                                                      kytestore::wire::PhotonWireIO::Deadline(500000)));
    return std::unique_ptr<photon::net::ISocketStream>(stream);
  }
  static void Header(photon::net::ISocketStream* socket, uint64_t length, uint64_t uid) {
    kytestore::wire::Header header{};
    const std::array<uint64_t, 8> slots{kytestore::wire::kMagic, 2, 1, 0, length, 1, 0, uid};
    for (size_t slot = 0; slot < slots.size(); ++slot) kytestore::wire::FrameCodec::Encode(header, slot, slots[slot]);
    const std::string_view body = length == 8 ? "accepted" : "";
    kytestore::wire::PhotonWireIO::Deadline deadline(1000000);
    assert(kytestore::wire::PhotonWireIO::ChecksumRequest(header, {&body, 1}, deadline));
    assert(socket->write(header.data(), header.size()) == static_cast<ssize_t>(header.size()));
  }
  static void BusyAndFraming() {
    GateFS fs;
    LocalChunkStore store(fs);
    PhotonChunkServer server(store);
    auto config = server.GetAdmissionConfig();
    config.max_inflight = 1;
    Check(server.UpdateAdmissionConfig(config));
    Check(server.Start());
    PhotonChunkClient first, second;
    Check(first.Connect("127.0.0.1", server.port()));
    Check(second.Connect("127.0.0.1", server.port()));
    Check(first.Create(1));
    fs.gate = true;
    Writer writer{first};
    auto* join = photon::thread_enable_join(photon::thread_create11(&Writer::Run, &writer));
    WaitEntered(fs);
    {
      // A deliberately wrong CRC is not scanned/validated when admission rejects
      // the request. Drain its body, return Busy, and retain the protected writer.
      using namespace kytestore::wire;
      auto raw = ConnectRaw(server.port());
      kytestore::wire::Header request{};
      FrameCodec::Encode(request, 0, kMagic);
      FrameCodec::Encode(request, 1, 2);
      FrameCodec::Encode(request, 2, 1);
      FrameCodec::Encode(request, 4, 1);
      PhotonWireIO::Deadline deadline(1000000);
      assert(PhotonWireIO::Send(raw.get(), request.data(), request.size(), deadline) &&
             PhotonWireIO::Send(raw.get(), "x", 1, deadline));
      kytestore::wire::Header response{};
      assert(PhotonWireIO::ReceiveHeader(raw.get(), response, deadline));
      assert(FrameCodec::Decode(response, 1) == uint64_t(Code::kBusy) && FrameCodec::Decode(response, 4) < 256);
      std::string body(FrameCodec::Decode(response, 4), '\0');
      auto crc = FrameCodec::HeaderCrc(response);
      assert(PhotonWireIO::Receive(raw.get(), body.data(), body.size(), deadline, &crc) &&
             FrameCodec::Decode(response, 6) == crc);
      assert(server.GetRpcAdmissionStats().rpc_crc_failures == 0);
    }
    const auto inflight = server.GetAdmissionSnapshot();
    assert(inflight.inflight == 1);
    assert(second.Append(1, 1, 0, std::string(1 << 20, 'x')).code == Code::kBusy);
    assert(second.Trim(1, 7, 0, kPayloadBytes).code == Code::kBusy);
    assert(second.Delete(1, 7).code == Code::kBusy);
    assert(fs.writes == 1 && server.GetAdmissionSnapshot().inflight == 1);
    // A stricter online budget does not cancel or release already accepted work.
    config.max_inflight_bytes = 1;
    Check(server.UpdateAdmissionConfig(config));
    fs.release = true;
    photon::thread_join(join);
    Check(writer.result);
    assert(server.GetAdmissionSnapshot().inflight == 0 && server.GetAdmissionSnapshot().inflight_bytes == 0);
    config.max_inflight_bytes = 64ULL << 20;
    Check(server.UpdateAdmissionConfig(config));
    std::string output;
    Check(second.Read(1, 0, 8, output));
    assert(output == "accepted");  // same connection after 1 MiB drain
    assert(second.Read(1, 0, 9, output).code == Code::kReadPastEnd);
    assert(server.GetRpcAdmissionStats().business_errors == 1);
    assert(server.GetAdmissionSnapshot().neutral == 1);
    assert(server.GetAdmissionSnapshot().failed == 0);
    auto invalid = config;
    invalid.control.max_qps = 1000000001;
    assert(server.UpdateAdmissionConfig(invalid).code == Code::kInvalidArgument);
    assert(server.GetAdmissionConfig().control.max_qps == config.control.max_qps);
    first.Close();
    second.Close();
    server.Stop();
    std::cout << "PASS RPC BUSY no mutation, full-body drain/framing, online decrease, ticket lifetime\n";
  }
  static void DisconnectAndDrainTimeout() {
    GateFS fs;
    LocalChunkStore store(fs);
    PhotonChunkServerOptions options;
    options.rejected_drain_timeout_us = 20000;
    PhotonChunkServer server(store, options);
    Check(server.Start());
    {
      auto raw = ConnectRaw(server.port());
      Header(raw.get(), 4096, 1);
      const auto limit = kytestore::SystemUtil::MonotonicMicros() + 1000000;
      while (server.GetAdmissionSnapshot().oldest_age_us < 50000) {
        assert(kytestore::SystemUtil::MonotonicMicros() < limit);
        photon::thread_usleep(1000);
      }
      assert(server.GetAdmissionSnapshot().inflight == 1);
      raw.reset();
      for (unsigned i = 0; server.GetAdmissionSnapshot().inflight && i < 10000; ++i) photon::thread_usleep(100);
      assert(server.GetAdmissionSnapshot().inflight == 0);
      assert(server.GetAdmissionSnapshot().inflight_bytes == 0);
      assert(server.GetAdmissionSnapshot().failed == 1 && fs.writes == 0);
    }
    auto config = server.GetAdmissionConfig();
    config.max_inflight_bytes = 1;
    Check(server.UpdateAdmissionConfig(config));
    auto raw = ConnectRaw(server.port());
    Header(raw.get(), 1 << 20, 1);
    char byte;
    assert(raw->read(&byte, 1) <= 0);  // body never sent: no unbounded drain wait
    assert(server.GetAdmissionSnapshot().inflight == 0 && fs.writes == 0);
    raw.reset();
    server.Stop();
    std::cout << "PASS disconnected ticket release and rejected incomplete-body deadline\n";
  }
  static void DisconnectDuringIO() {
    GateFS fs;
    LocalChunkStore store(fs);
    Check(store.Create(1));
    PhotonChunkServer server(store);
    Check(server.Start());
    fs.gate = true;
    auto raw = ConnectRaw(server.port());
    Header(raw.get(), 8, ObservedUid(store, 1));
    assert(raw->write("accepted", 8) == 8);
    WaitEntered(fs);
    raw.reset();
    photon::thread_usleep(1000);
    // A transport disconnect is not disk cancellation. Keep the ticket and page
    // alive until the underlying operation really finishes.
    assert(server.GetAdmissionSnapshot().inflight == 1);
    fs.release = true;
    for (unsigned i = 0; server.GetAdmissionSnapshot().inflight && i < 10000; ++i) photon::thread_usleep(100);
    assert(server.GetAdmissionSnapshot().inflight == 0 && server.GetAdmissionSnapshot().inflight_bytes == 0);
    ChunkState state;
    Check(store.Stat(1, state));
    assert(state.length == 8);
    server.Stop();
    std::cout << "PASS disconnect during IO retains ticket until completion\n";
  }
  static void DirectionalBandwidth() {
    GateFS fs;
    LocalChunkStore store(fs);
    PhotonChunkServerOptions options;
    options.admission.read = {0, 1};
    options.admission.write = {0, 1};
    PhotonChunkServer server(store, options);
    Check(server.Start());
    PhotonChunkClient client;
    Check(client.Connect("127.0.0.1", server.port()));
    Check(client.Create(1));
    const auto uid = kytestore::tests::ObservedUid(client, 1);
    const std::string data(256U << 10, 'x');
    Check(client.Append(1, uid, 0, data));
    auto status = client.Append(1, uid, data.size(), "y");
    assert(status.code == Code::kBusy && status.message.find("bandwidth") != std::string::npos);
    std::string out;
    Check(client.Read(1, 0, data.size(), out));
    assert(out == data);
    status = client.Read(1, 0, 4096, out);
    assert(status.code == Code::kBusy && status.message.find("bandwidth") != std::string::npos);
    auto config = server.GetAdmissionConfig();
    config.write = {0, 0};
    Check(server.UpdateAdmissionConfig(config));
    Check(client.Append(1, uid, data.size(), "y"));
    config.read = {0, 0};
    Check(server.UpdateAdmissionConfig(config));
    Check(client.Read(1, data.size(), 1, out));
    assert(out == "y");
    const auto stats = server.GetAdmissionSnapshot();
    assert(stats.throttled[size_t(kyte::AdmissionTraffic::Read)].bandwidth == 1);
    assert(stats.throttled[size_t(kyte::AdmissionTraffic::Write)].bandwidth == 1);
    client.Close();
    server.Stop();
  }
  static void ConnectionCap() {
    GateFS fs;
    LocalChunkStore store(fs);
    PhotonChunkServerOptions options;
    options.max_connections = 1;
    PhotonChunkServer server(store, options);
    Check(server.Start());
    PhotonChunkClient first;
    Check(first.Connect("127.0.0.1", server.port()));
    Check(first.Create(1));
    auto second = ConnectRaw(server.port(), false);
    char byte;
    assert(second->read(&byte, 1) <= 0);
    assert(server.GetRpcAdmissionStats().connection_rejections == 1);
    Check(first.Create(2));
    first.Close();
    second.reset();
    server.Stop();
    std::cout << "PASS connection resource cap preserves admitted connection\n";
  }
};
int Entry(int, char**) {
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  AdmissionTest::BusyAndFraming();
  AdmissionTest::DisconnectAndDrainTimeout();
  AdmissionTest::DisconnectDuringIO();
  AdmissionTest::ConnectionCap();
  AdmissionTest::DirectionalBandwidth();
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::photon_admission
