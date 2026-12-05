#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <stdexcept>

#include "metaserver/metaserver.h"
#include "protocol/control_socket.h"
#include "protocol/root_rpc.h"
#include "rootserver/rootserver.h"
#include "ut/common/loopback_socket.h"
#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::directory_host {
using namespace kyte::root;
using kyte::protocol::ControlSocket;
using kyte::v2::local::IoDeadline;
using namespace std::chrono_literals;
static const std::string node(32, 'c'), first_disk(32, 'a'), next_disk(32, 'b');

class Store final : public RootStore {
 public:
  Store() { namespace_id_ = 71; }
  Result Schema(SchemaAction action) override {
    assert(action == SchemaAction::Check);
    return schema_ready ? Result{} : Result{Code::kUnavailable, "schema is not ready"};
  }
  Result PublishService(std::string_view role, const ControlServiceReport& r) override {
    assert(role == "rs" || role == "ms");
    std::lock_guard lock(mutex_);
    auto& reports = role == "rs" ? roots_ : metas_;
    reports.push_back(r);
    changed_.notify_all();
    if (role == "rs" && reports.size() == 1) return {Code::kUnavailable, "catalog temporarily unavailable"};
    if (role == "rs" && reports.size() == 2) throw std::runtime_error("connection closed during publication");
    return {};
  }
  ControlServiceReport WaitReport(bool rs, size_t count) {
    std::unique_lock lock(mutex_);
    const auto& reports = rs ? roots_ : metas_;
    assert(changed_.wait_for(lock, 8s, [&] { return reports.size() >= count; }));
    return reports[count - 1];
  }
  size_t RootReports() {
    std::lock_guard lock(mutex_);
    return roots_.size();
  }
  Result Inventory(const InventoryPage& q, std::vector<InventoryEntry>& rows) const override {
    ++queries;
    assert(q.cluster_id == 42 || q.cluster_id == 0);
    if (q.role == "ms") return {Code::kUnavailable, "role changed during inventory"};
    assert(q.role == "cs" && q.limit == 2);
    if (q.after.empty())
      rows = {{node, first_disk, {"127.0.0.1", 9999}, "", 1, 12, "active", true},
              {node, next_disk, {}, "", 0, 15, "offline", false}};
    return {};
  }
  Result ListMeta(const ChunkServerEndpoint&, uint64_t, std::vector<ChunkServerEndpoint>&) const override { return {}; }
  Result ListDisks(const DiskPage&, std::vector<LiveDisk>&, uint64_t) const override { return {}; }
  RootHeartbeatReply ManageDisk(const DiskPolicyRequest&) override { std::abort(); }
  RootHeartbeatReply Report(const ChunkServerReport&, uint64_t) override { std::abort(); }
  Result Resolve(std::string_view, std::string_view, ChunkServerEndpoint&, uint64_t, uint64_t*) const override {
    std::abort();
  }
  std::atomic<bool> schema_ready{false};
  mutable std::atomic<unsigned> queries{0};

 private:
  std::mutex mutex_;
  std::condition_variable changed_;
  std::vector<ControlServiceReport> roots_, metas_;
};

static void Inventory(uint16_t port, const InventoryPage& q, Code code, std::vector<std::string> expected = {}) {
  RootWire::Frame frame;
  RootWire::Request req{};
  req.op = RootWire::Request::Inventory;
  req.inventory = q;
  assert(RootWire::Encode(req, frame).ok());
  auto fd = LoopbackSocket(port);
  IoDeadline deadline(3000000);
  assert(ControlSocket::Transfer(fd.value, frame, true, deadline));
  assert(ControlSocket::Transfer(fd.value, frame, false, deadline));
  auto header = "KRS7\tINVENTORY_REPLY\t" + std::to_string(static_cast<unsigned>(code)) + "\t42\t" +
                std::to_string(expected.size()) + "\t" + client::CodeName(code);
  assert(std::string_view(frame.data()) == header);
  for (const auto& record : expected) {
    assert(ControlSocket::Transfer(fd.value, frame, false, deadline));
    assert(std::string_view(frame.data()) == record);
  }
  char extra;
  assert(::recv(fd.value, &extra, 1, 0) == 0);
}

class Registry {
 public:
  Registry() {
    assert(http_
               .Start("127.0.0.1", 0, 1,
                      [this](int fd, unsigned) {
                        IoDeadline deadline(3000000);
                        std::string headers;
                        while (!headers.ends_with("\r\n\r\n")) {
                          char c;
                          assert(headers.size() < 8192 && ControlSocket::Transfer(fd, {&c, 1}, false, deadline));
                          headers += c;
                        }
                        const auto length = headers.find("Content-Length: ");
                        assert(length != headers.npos);
                        std::string body(std::stoul(headers.substr(length + sizeof("Content-Length: ") - 1)), '\0');
                        assert(ControlSocket::Transfer(fd, body, false, deadline));
                        std::lock_guard lock(mutex_);
                        if (headers.starts_with("PUT /v1/agent/service/register ")) {
                          assert(body.find("\"cluster_id\":\"42\"") != body.npos);
                          ++registrations_;
                        } else {
                          assert(headers.starts_with("PUT /v1/agent/service/deregister/kyte-rs-42-127.0.0.1-") &&
                                 body.empty());
                          ++deregistrations_;
                        }
                        const bool failed = registrations_ == 1 && !deregistrations_;
                        std::string reply = failed ? "HTTP/1.1 503 Service Unavailable\r\n" : "HTTP/1.1 200 OK\r\n";
                        reply += "Content-Length: 0\r\nConnection: close\r\n\r\n";
                        assert(ControlSocket::Transfer(fd, reply, true, deadline));
                        changed_.notify_all();
                      })
               .ok());
  }
  std::string Url() const { return "http://127.0.0.1:" + std::to_string(http_.port()); }
  void Wait(bool stopped) {
    std::unique_lock lock(mutex_);
    assert(changed_.wait_for(lock, 8s, [&] { return stopped ? deregistrations_ == 1 : registrations_ >= 2; }));
  }

 private:
  unsigned registrations_ = 0, deregistrations_ = 0;
  std::mutex mutex_;
  std::condition_variable changed_;
  kyte::protocol::ControlListener http_;
};

int Entry(int, char**) {
  Registry registry;
  kyte::v2::RootServerOptions opts;
  opts.metastore.user = opts.metastore.database = "unit";
  opts.cluster_id = 42;
  opts.port = 0;
  opts.dashboard.port = 0;
  opts.discovery.url = registry.Url();
  opts.discovery.refresh_seconds = 1;
  kyte::v2::RootServer root;
  opts.listen_address = "0.0.0.0";
  assert(!root.Initialize(opts).ok());
  opts.listen_address = "127.0.0.1";
  assert(root.Initialize(opts).ok());
  auto owned = std::make_unique<Store>();
  auto& store = *owned;
  assert(root.Start(std::move(owned)).ok());
  Inventory(root.port(), {"cs", "", 0, 2}, Code::kUnavailable);
  assert(!store.queries);
  store.schema_ready = true;
  const auto first = store.WaitReport(true, 1);
  assert(first.heartbeat_sn == 1 && first.endpoint.port == root.port() && first.dashboard.empty());
  auto route = "127.0.0.1:8080/" + std::string(32, 'a');
  root.SetDashboardRoute(route);
  const auto second = store.WaitReport(true, 2);
  assert(second.instance_id == first.instance_id && second.heartbeat_sn == 2 && second.dashboard == route);
  root.SetDashboardRoute("");
  const auto third = store.WaitReport(true, 3);
  assert(third.instance_id == first.instance_id && third.heartbeat_sn == 3 && third.dashboard.empty());
  registry.Wait(false);
  assert(store.RootReports() == 3);  // A Consul retry cannot extend the independently scheduled directory lease.
  Inventory(root.port(), {"cs", "", 0, 2, 71}, Code::kNamespaceMismatch);
  assert(!store.queries);
  Inventory(root.port(), {"cs", "", 0, 2, 42}, Code::kOk,
            {"KRS7\tTARGET\t" + node + "\t" + first_disk + "\t127.0.0.1\t9999\t\t1\t12\tactive\t1",
             "KRS7\tTARGET\t" + node + "\t" + next_disk + "\t\t0\t\t0\t15\toffline\t0"});
  Inventory(root.port(), {"cs", std::string(32, 'a'), 0, 2}, Code::kOk);
  Inventory(root.port(), {"ms", "", 0, 1, 42}, Code::kUnavailable);
  assert(store.queries == 3);

  kyte::dashboard::Sample sample;
  std::string phase, metrics;
  root.Observe(sample, phase, metrics);
  assert(phase == "serving" &&
         metrics.find("kytestore_rootserver_rpc_decisions_total{operation=\"inventory\"} 5") != metrics.npos);
  assert(metrics.find("kytestore_rootserver_rpc_errors_total{operation=\"inventory\"} 3") != metrics.npos);

  // The real MS publishes only after binding its catalog to the RS namespace. Changing its dashboard wakes the lease.
  meta_fixture::Faults faults;
  meta_fixture::MemoryStore catalog(faults);
  meta_fixture::ChunkClient chunks(faults);
  kyte::v2::MetaServer meta;
  kyte::v2::MetaServerNetworkOptions net;
  net.rootserver_endpoints = {{"127.0.0.1", root.port()}};
  net.port = 0;
  net.workers = 1;
  assert(meta.Initialize(opts.metastore, net, chunks, meta_fixture::Fixture::Options(), &catalog).ok());
  meta.SetDashboardRoute(route);
  assert(meta.Start().ok());
  const auto initial = store.WaitReport(false, 1);
  assert(initial.heartbeat_sn == 1 && initial.endpoint.port == meta.port() && initial.dashboard == route && meta.Api());
  meta.SetDashboardRoute("");
  const auto next = store.WaitReport(false, 2);
  assert(next.heartbeat_sn == 2 && next.instance_id == initial.instance_id && next.dashboard.empty());
  meta.Close();
  root.Close();
  registry.Wait(true);
  return 0;
}
}  // namespace kytestore::tests::directory_host
