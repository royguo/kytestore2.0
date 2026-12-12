#include <cassert>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>

#include "kytestore/cpp/peer.h"
#include "protocol/control_listener.h"
#include "protocol/control_socket.h"
#include "ut/common/loopback_socket.h"
namespace kytestore::tests::peer_connection {
using namespace std::chrono_literals;
static void RejectFrame(uint16_t port, std::string text) {
  auto stream = LoopbackSocket(port);
  kyte::protocol::ControlFrame::Frame wire{};
  text.copy(wire.data(), wire.size());
  kyte::v2::local::IoDeadline d(2000000);
  assert(kyte::protocol::ControlSocket::Transfer(stream.value, wire, true, d));
  char c;
  assert(::recv(stream.value, &c, 1, 0) <= 0);
}
template <class Condition>
static void Until(Condition done) {
  const auto limit = std::chrono::steady_clock::now() + 3s;
  while (!done()) {
    assert(std::chrono::steady_clock::now() < limit);
    std::this_thread::sleep_for(10ms);
  }
}
static void LostReply(PeerConnection& peer, PluginTopology& directory) {
  // A registered service sends a reply for the wrong RPC, then disappears before the lease expires.
  kyte::protocol::ControlListener server;
  std::atomic<unsigned> calls{0};
  auto wrong_id = [&](int fd, unsigned) {
    kyte::v2::local::IoDeadline deadline(2000000);
    kyte::protocol::ControlFrame::Frame frame{};
    assert(kyte::protocol::ControlSocket::Transfer(fd, frame, false, deadline));
    ++calls;
    frame = {};
    std::string_view("KPA1\t0\t0\t0\t0").copy(frame.data(), frame.size());
    assert(kyte::protocol::ControlSocket::Transfer(fd, frame, true, deadline));
  };
  assert(server.Start("127.0.0.1", 0, 1, wrong_id).ok());
  TopologyTicket ticket{};
  assert(directory.Join(0x7f000001, server.port(), false, 30000, ticket).ok());
  std::string out = "previous";
  auto lost = peer.Call(ticket.sdk_id, {}, out);
  assert(lost.code == KYTESTORE_OUTCOME_UNKNOWN && lost.cause_code == KYTESTORE_PROTOCOL_ERROR);
  assert(calls == 1 && out == "previous");
  server.Stop();
  auto unreachable = peer.Call(ticket.sdk_id, {}, out);
  assert(unreachable.code == KYTESTORE_UNAVAILABLE && calls == 1 && out == "previous");
  assert(directory.Leave(ticket).ok());
}
static void BackgroundRoutes(Sdk& sdk, PeerOptions o, std::atomic<bool>& fail_list) {
  TopologyScope scope{1, "background-routes", 1};
  PeerConnection writer, reader, successor;
  uint64_t owner = 999;
  assert(reader.CachedOwner(0, owner).code == KYTESTORE_CLOSED);
  std::atomic<unsigned> handled{0};
  auto echo = [&](uint64_t, std::string_view req, std::string& reply) -> Status {
    ++handled;
    reply.assign(req);
    return {};
  };
  o.read_only = 1;
  o.route_cache_ms = 100;
  assert(reader.OpenWithBackgroundRoutes(sdk, scope, o, echo).ok());
  assert(reader.CachedOwner(0, owner).code == KYTESTORE_UNAVAILABLE && owner == 999);
  o.read_only = 0;
  assert(writer.OpenWithBackgroundRoutes(sdk, scope, o, echo).ok());
  const auto id = writer.Info().sdk_id;
  assert(writer.CachedOwner(17, owner).ok() && owner == id);
  Until([&] { return reader.CachedOwner(0, owner).ok() && owner == id; });
  std::string out = "untouched";
  assert(reader.Call(999, "missing", out).code == KYTESTORE_UNAVAILABLE && out == "untouched");
  assert(reader.Call(id, "active", out).ok() && out == "active" && handled == 1);

  fail_list = true;
  Until([&] { return reader.CachedOwner(0, owner).code == KYTESTORE_UNAVAILABLE; });
  assert(reader.Call(id, "expired", out).code == KYTESTORE_UNAVAILABLE && handled == 1 && out == "active");
  fail_list = false;
  Until([&] { return reader.CachedOwner(0, owner).ok() && writer.CachedOwner(0, owner).ok(); });
  assert(reader.Call(id, "resumed", out).ok() && out == "resumed" && handled == 2);

  assert(successor.OpenWithBackgroundRoutes(sdk, scope, o, echo).ok());
  assert(successor.CachedOwner(0, owner).ok() && owner == id);
  writer.Close();
  Until([&] { return reader.CachedOwner(0, owner).ok() && owner == successor.Info().sdk_id; });
  assert(reader.Call(owner, "moved", out).ok() && out == "moved" && handled == 3);
}
void Run(uint16_t root, std::function<void()> expire, std::atomic<bool>& fail_list) {
  kytestore_peer_bytes_t invalid{};
  assert(kytestore_blob_peer_call(nullptr, 0, {}, &invalid).code == KYTESTORE_CLOSED);
  assert(kytestore_blob_peer_reply_set(nullptr, {}).code == KYTESTORE_INVALID_ARGUMENT);
  kytestore_blob_peer_bytes_free(nullptr);
  kytestore_blob_peer_close(nullptr);
  std::string address = "127.0.0.1:" + std::to_string(root);
  Sdk first, second;
  assert(first.Initialize({address, 2000}).ok() && second.Initialize({address, 2000}).ok());
  TopologyScope scope{0, "generic-peer-test", 2};
  PluginTopology directory(first, scope);
  TopologySnapshot snapshot;
  // Creating plain SDKs leaves the opt-in directory absent.
  assert(directory.List(snapshot).code == KYTESTORE_NOT_FOUND);
  PeerOptions o{};
  o.advertise_ipv4 = 0x7f000001;
  o.bind_ipv4 = o.advertise_ipv4;
  o.max_outbound = 1;
  o.idle_ms = 250;
  o.route_cache_ms = 25;
  o.timeout_ms = 600;
  o.lease_ms = 1200;
  PeerConnection a, b, c;
  const auto echo = [](uint64_t sender, std::string_view req, std::string& out) -> Status {
    assert(sender);
    out.assign(req);
    return {};
  };
  assert(a.Open(first, scope, {}, echo).code == KYTESTORE_INVALID_ARGUMENT);
  auto invalid_options = o;
  invalid_options.max_per_peer = 2;
  assert(a.Open(first, scope, invalid_options, echo).code == KYTESTORE_INVALID_ARGUMENT);
  invalid_options = o;
  invalid_options.workers = 33;
  assert(a.Open(first, scope, invalid_options, echo).code == KYTESTORE_INVALID_ARGUMENT);
  assert(a.Open(first, {1, "bad\tname", 2}, o, echo).code == KYTESTORE_INVALID_ARGUMENT);
  assert(a.Open(first, scope, o, echo).ok() && a.Info().sdk_id == 1);
  uint64_t owner = 9;
  assert(a.CachedOwner(0, owner).code == KYTESTORE_UNSUPPORTED && owner == 9);
  BackgroundRoutes(first, o, fail_list);
  std::atomic<unsigned> calls{0};
  std::mutex mutex;
  std::condition_variable changed;
  bool blocked = false, release = false;
  o.read_only = 1;
  assert(b.Open(second, scope, o, [&](uint64_t sender, std::string_view req, std::string& out) -> Status {
            ++calls;
            if (req == "hold") {
              std::unique_lock lock(mutex);
              blocked = true;
              changed.notify_all();
              changed.wait(lock, [&] { return release; });
            }
            if (req == "fail") return {KYTESTORE_CONFLICT};
            if (req == "exhausted") throw std::bad_alloc{};
            if (req == "unexpected") throw std::runtime_error("plugin handler failed");
            if (req == "large") {
              out.resize((1u << 20) + 1);
              return {};
            }
            return echo(sender, req, out);
          }).ok());
  assert(b.Info().sdk_id == 2 && b.Info().shard_id == 1);
  assert(b.Open(second, scope, o, echo).code == KYTESTORE_INVALID_ARGUMENT);
  assert(c.Open(second, {19, scope.group, 2}, o, echo).ok() && c.Info().sdk_id == 1);
  std::string value("a\0b", 3), out;
  assert(a.Call(2, value, out).ok() && value == out);
  assert(a.Call(2, "", out).ok() && out.empty() && a.Info().connections_opened == 1);
  assert(a.Call(0, value, out).code == KYTESTORE_INVALID_ARGUMENT);
  assert(a.Call(2, "fail", out).code == KYTESTORE_CONFLICT);
  assert(a.Call(2, "exhausted", out).code == KYTESTORE_OUT_OF_MEMORY);
  assert(a.Call(2, "unexpected", out).code == KYTESTORE_INTERNAL);
  assert(a.Call(2, "large", out).code == KYTESTORE_REQUEST_TOO_LARGE);
  assert(a.Call(2, std::string((1u << 20) + 1, 'x'), out).code == KYTESTORE_REQUEST_TOO_LARGE);
  assert(b.Call(1, "reverse", out).ok() && out == "reverse");
  assert(c.Call(2, "isolated", out).code == KYTESTORE_NOT_FOUND);
  auto before = calls.load();
  RejectFrame(b.Info().port, "KPP1\t42\t19\tgeneric-peer-test\t1\t2\t5\t0");
  RejectFrame(b.Info().port, "KPP1\t42\t1\tgeneric-peer-test\t1\t9\t5\t0");
  RejectFrame(b.Info().port, "KPP1\t42\t1\tgeneric-peer-test\t1\t2\t6\t4294967295");
  assert(calls == before);
  auto held = std::async(std::launch::async, [&] {
    std::string reply;
    return a.Call(2, "hold", reply);
  });
  {
    std::unique_lock lock(mutex);
    assert(changed.wait_for(lock, 2s, [&] { return blocked; }));
  }
  assert(a.Call(2, "cap", out).code == KYTESTORE_BUSY);
  const auto lost = held.get();
  assert(lost.code == KYTESTORE_OUTCOME_UNKNOWN && calls == before + 1);
  {
    std::lock_guard lock(mutex);
    release = true;
    changed.notify_all();
  }
  assert(a.Call(2, "after-timeout", out).ok() && out == "after-timeout");
  Until([&] { return a.Info().pooled_outbound == 0; });
  LostReply(a, directory);
  const auto opened = a.Info().connections_opened;
  assert(a.Call(2, value, out).ok() && a.Info().connections_opened == opened + 1);
  b.Close();
  Until([&] { return a.Call(2, "late", out).code == KYTESTORE_NOT_FOUND; });
  expire();
  Until([&] { return a.Call(1, "expired", out).code == KYTESTORE_CLOSED; });
  a.Close();
  a.Close();
  c.Close();
  assert(!a.Info().sdk_id && a.Call(1, value, out).code == KYTESTORE_CLOSED);
}
}  // namespace kytestore::tests::peer_connection
