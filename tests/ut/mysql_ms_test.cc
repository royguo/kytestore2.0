#include "kyte/meta/mysql_store.h"
#include "kyte/metaserver.h"
#include "kyte/rootserver.h"
#include "kyte/protocol/meta_heartbeat.h"
#include "kyte/protocol/native_control.h"
#include "kyte/protocol/control_socket.h"
#include "kytestore/sdk.h"
#include "metaserver_fixture.h"
#include <barrier>
#include <cassert>
#include <cstring>
#include <iostream>
#include <thread>

struct st_mysql;
extern "C" int __real_mysql_query(st_mysql*, const char*);

namespace kytestore::tests::mysql_ms_driver {
using namespace meta_fixture;
using kyte::metastore::MetaStoreOptions;
using kyte::metastore::MysqlPool;
using kyte::metastore::MysqlRows;
using kyte::metastore::MysqlSession;

class Driver {
 public:
  static inline thread_local bool stop_at_commit = false;
  static void Pause(const char* stage) {
    std::cout << stage << std::endl;
    std::string acknowledgement;
    assert(std::getline(std::cin, acknowledgement) && acknowledgement == "continue");
  }
  static void Ok(const auto& status) {
    if (!status.ok()) std::cerr << status.message << '\n';
    assert(status.ok());
  }
  static constexpr uint64_t kNamespace = 70;
  static constexpr Call call{kNamespace, 30000000, 906};
  static constexpr Mutation create{call, {940, 1}};
  static constexpr BlobCreateOptions options{16384, ReplicaType::Replica, "receipt"};
  static OperationQuery Receipt() {
    return {create.operation_id,
            MutationMethod::CreateBlob,
            {},
            Arguments().Add(options)
                .Hash()};
  }
  static void Transactions(MysqlMetadataStore& first, MysqlMetadataStore& second) {
    const StoreKey preserved{Table::Sequence, 0, 0, "preserved"},
        tentative{Table::Sequence, 0, 0, "tentative"}, terminal{Table::Sequence, 0, 0, "terminal"};
    Ok(first.Run(call, true, [&](Transaction& tx) -> Status {
      tx.Put(preserved, uint64_t(42));
      return {};
    }));
    Ok(first.Run(call, true, [&](Transaction& tx) -> Status {
      auto* stable = tx.Get<uint64_t>(preserved);
      tx.Put(tentative, uint64_t(9));
      assert(*tx.Get<uint64_t>(tentative) == 9);
      tx.DiscardWrites();
      assert(stable && *stable == 42 && !tx.Find(tentative));
      tx.Put(terminal, uint64_t(1));
      return {};
    }));
    auto failed = first.Run(call, true, [&](Transaction& tx) -> Status {
      tx.Erase(terminal);
      tx.Put(tentative, uint64_t(10));
      return {KYTESTORE_UNAVAILABLE, "cancel transaction"};
    });
    assert(failed.code == KYTESTORE_UNAVAILABLE);
    Ok(second.Run(call, false, [&](Transaction& tx) -> Status {
      assert(!tx.Find(tentative) && *tx.Get<uint64_t>(terminal) == 1 && *tx.Get<uint64_t>(preserved) == 42);
      return {};
    }));

    // The rows differ, but both transactions depend on the same empty indexed range.
    // With snapshot isolation alone both claims could commit.
    std::barrier both_read(2);
    std::array<Status, 2> outcomes;
    auto contend = [&](MysqlMetadataStore& store, unsigned i) {
      unsigned invoked = 0;
      outcomes[i] = store.Run(call, true, [&](Transaction& tx) -> Status {
        ++invoked;
        assert(tx.Range({Table::Mapping, 867}, {Table::Mapping, 867, UINT64_MAX}, 10).empty());
        both_read.arrive_and_wait();
        tx.Put({Table::Mapping, 867, i + 1}, uint64_t(15));
        return {};
      });
      assert(invoked == 1);
    };
    std::thread left(contend, std::ref(first), 0), right(contend, std::ref(second), 1);
    left.join();
    right.join();
    assert((outcomes[0].ok() && outcomes[1].code == KYTESTORE_BUSY) ||
           (outcomes[1].ok() && outcomes[0].code == KYTESTORE_BUSY));
    Ok(second.Run(call, false, [](Transaction& tx) -> Status {
      assert(tx.Range({Table::Mapping, 867}, {Table::Mapping, 867, UINT64_MAX}, 10).size() == 1);
      return {};
    }));
  }
  static void Contracts(const MetaStoreOptions& config) {
    for (unsigned i = 1; i <= 2; ++i) {
      uint64_t ns = kNamespace + i;
      MysqlMetadataStore a(config, ns), b(config, ns);
      Ok(a.CheckSchema());
      Fixture fixture(a, b, ns);
      if (i == 1) metaserver_service::ContentionContract(fixture);
      if (i == 2) metaserver_service::ReplicaContract(fixture);
    }
    MysqlMetadataStore a(config, kNamespace), b(config, kNamespace);
    Transactions(a, b);
    // Exercise the store-owning host entry point and cross-pool resolution.
    Fixture f(a, b, kNamespace);
    kyte::v2::MetaServer server;
    Ok(server.Initialize(config, f.root, f.chunks, f.options));
    Ok(server.Start());
    BlobId id{}, found{};
    Ok(server.Api()->CreateBlob(f.Mut(), {32768, ReplicaType::Replica, "owned", {}, 1}, id));
    Ok(f.b->LookupBlobId(call, "owned", found));
    assert(found.high == id.high && found.low == id.low);
  }
  static void Names(Sdk& sdk, Sdk& other_cluster, const std::string& address) {
    BlobId a{}, b{}, found{};
    Ok(sdk.CreateBlob({4096, ReplicaType::Replica, "names/first", {}, 1}, a));
    Ok(sdk.CreateBlob({4096, ReplicaType::Replica, "names/second", {}, 1}, b));
    Sdk peer;
    Ok(peer.Initialize({address}));
    std::barrier start(2);
    Status concurrent;
    std::thread contender([&] {
      start.arrive_and_wait();
      concurrent = peer.HardLinkBlob(b, "names/race");
    });
    start.arrive_and_wait();
    auto local = sdk.HardLinkBlob(a, "names/race");
    contender.join();
    assert((local.ok() && concurrent.code == KYTESTORE_ALREADY_EXISTS) ||
           (concurrent.ok() && local.code == KYTESTORE_ALREADY_EXISTS));
    const auto owner = local.ok() ? a : b;
    const auto other = local.ok() ? b : a;
    Ok(sdk.LookupBlobId("names/race", found));
    assert(found.low == owner.low && found.high == owner.high);
    assert(sdk.UnlinkBlob(other, "names/race").code == KYTESTORE_CONFLICT);
    assert(sdk.DeleteBlob(owner).code == KYTESTORE_CONFLICT);
    assert(sdk.RenameBlob(owner, "names/race", "names/second").code == KYTESTORE_ALREADY_EXISTS);
    Ok(sdk.RenameBlob(owner, "names/race", "names/race"));
    assert(other_cluster.HardLinkBlob(owner, "names/foreign").code == KYTESTORE_NAMESPACE_MISMATCH);

    // Lose both replies on the first endpoint after each commit. The peer must
    // return the original decision even when the original name is already gone.
    auto replay = [&](auto mutate, const char* site = "ms.names.drop_reply") {
#ifdef KYTE_ENABLE_FAULT_INJECTION
      kytestore::fault::Configure(7, {{site, 1000000, 0, 2, client::Code::kUnavailable}});
#endif
      Sdk fresh;
      Ok(fresh.Initialize({address}));
      Ok(mutate(fresh));
#ifdef KYTE_ENABLE_FAULT_INJECTION
      assert(kytestore::fault::Snapshot().front().hits == 2);
      kytestore::fault::Reset();
#endif
    };
    replay([&](Sdk& s) { return s.TruncateBlob(a, 0); }, "ms.extent.drop_reply");
    uint64_t first = 9;
    replay([&](Sdk& s) { return s.FTruncateBlob(a, 0, first); }, "ms.extent.drop_reply");
    assert(!first);
    replay([&](Sdk& s) { return s.HardLinkBlob(a, "names/replay"); });
    replay([&](Sdk& s) { return s.RenameBlob(a, "names/replay", "names/moved"); });
    assert(sdk.LookupBlobId("names/replay", found).code == KYTESTORE_NOT_FOUND);
    replay([&](Sdk& s) { return s.UnlinkBlob(a, "names/moved"); });
    Ok(sdk.UnlinkBlob(owner, "names/race"));
    BlobStat stat;
    Ok(sdk.StatBlob(a, stat));
    assert(stat.link_count == 1);
    replay([&](Sdk& s) { return s.DeleteBlob(b); });
    assert(sdk.StatBlob(b, stat).code == KYTESTORE_NOT_FOUND);
    replay([&](Sdk& s) { return s.UnlinkBlob(a, "names/first"); });
    BlobId replaced{};
    Ok(sdk.CreateBlob({4096, ReplicaType::Replica, "names/first", {}, 1}, replaced));
    assert(replaced.low != a.low && sdk.UnlinkBlob(a, "names/first").code == KYTESTORE_NOT_FOUND);
    Ok(sdk.LookupBlobId("names/first", found));
    assert(found.low == replaced.low);
#ifdef KYTE_ENABLE_FAULT_INJECTION
    kytestore::fault::Configure(8, {{"ms.names.drop_reply", 1000000, 0, UINT64_MAX, client::Code::kUnavailable}});
    auto unknown = sdk.RenameBlob(replaced, "names/first", "names/unconfirmed");
    kytestore::fault::Reset();
    assert(unknown.code == KYTESTORE_OUTCOME_UNKNOWN);
    Ok(peer.LookupBlobId("names/unconfirmed", found));
    assert(found.low == replaced.low);
#endif
  }

  static void NamePages(Sdk& sdk, const std::string& address) {
    BlobId id{};
    Ok(sdk.CreateBlob({4096, ReplicaType::Replica, "~last", {}, 1}, id));
    std::vector<std::string> aliases;
    std::string prefix(KYTESTORE_BLOB_NAME_MAX_BYTES - 4, char(0xff));
    prefix.front() = 'p';
    for (uint32_t i = 0; i < KYTESTORE_BLOB_NAME_PAGE_MAX; ++i) {
      auto& alias = aliases.emplace_back(prefix + std::to_string(1000 + i));
      Ok(sdk.HardLinkBlob(id, alias));
    }
    kytestore_blob_client_t* client = nullptr;
    kytestore_blob_sdk_options_t opts{};
    opts.rootserver_endpoints = {address.data(), address.size()};
    assert(kytestore_blob_client_init(opts, &client).code == KYTESTORE_OK);
    std::vector<kytestore_blob_name_entry_t> slots(aliases.size());
    uint32_t count = 0;
    uint8_t more = 0;
    assert(kytestore_blob_list_names(client, id, {}, slots.size(), slots.data(), &count, &more).code == KYTESTORE_OK);
    assert(count == aliases.size() && more);
    for (size_t i = 0; i < slots.size(); ++i)
      assert(slots[i].data[slots[i].size] == 0 && std::string_view(slots[i].data, slots[i].size) == aliases[i]);
    const std::string source = prefix + "name", link = prefix + "link", target = prefix + "move";
    const kytestore_blob_string_view_t first{source.data(), source.size()}, alias{link.data(), link.size()},
                                       moved{target.data(), target.size()};
    kytestore_blob_create_options_t create{};
    create.capacity_bytes = 4096;
    create.replica_type = KYTESTORE_REPLICA;
    create.blob_name = first;
    kytestore_blob_id_t object{};
    assert(kytestore_blob_create(client, create, &object).code == KYTESTORE_OK);
    assert(kytestore_blob_hard_link(client, object, alias).code == KYTESTORE_OK);
    assert(kytestore_blob_rename(client, object, alias, moved).code == KYTESTORE_OK);
    kytestore_blob_id_t found{};
    assert(kytestore_blob_lookup_id(client, moved, &found).code == KYTESTORE_OK &&
           found.high == object.high && found.low == object.low);
    assert(kytestore_blob_lookup_id(client, alias, &found).code == KYTESTORE_NOT_FOUND);
    assert(kytestore_blob_delete(client, object).code == KYTESTORE_CONFLICT);
    assert(kytestore_blob_unlink(client, object, first).code == KYTESTORE_OK);
    assert(kytestore_blob_delete(client, object).code == KYTESTORE_OK);
    assert(kytestore_blob_list_names(client, object, {}, 1, slots.data(), &count, &more).code == KYTESTORE_NOT_FOUND);
    assert(count == 0 && more == 0);
    kytestore_blob_client_release(client);
    BlobNamePage page;
    Ok(sdk.ListBlobNames(id, {}, KYTESTORE_BLOB_NAME_PAGE_MAX, page));
    assert(page.names == aliases && page.has_more);
    Ok(sdk.ListBlobNames(id, page.names.back(), 1, page));
    assert(page.names == std::vector<std::string>{"~last"} && !page.has_more);
    Ok(sdk.ListBlobNames(id, page.names.back(), 1, page));
    assert(page.names.empty() && !page.has_more);
    Ok(sdk.UnlinkBlob(id, aliases.front()));
    Ok(sdk.ListBlobNames(id, aliases.front(), 1, page));
    assert(page.names == std::vector<std::string>{aliases[1]} && page.has_more);
  }

  static void Discovery(const MetaStoreOptions& db) {
    using namespace kyte;
    using namespace kyte::root;
    constexpr uint64_t a = 7401, b = 7402, scope_b = 98765;
    std::unique_ptr<RootStore> registry;
    for (auto cluster : {a, b}) {
      Ok(RootStore::Open(db, cluster, registry));
      Ok(registry->Schema(RootStore::SchemaAction::Apply));
    }
    // Model a later RS namespace allocation policy before either cluster starts.
    MysqlPool sql(db);
    std::unique_ptr<MysqlSession> session;
    Ok(sql.Acquire(session));
    Ok(session->Begin());
    Ok(session->Write("UPDATE rs_clusters SET namespace_id=? WHERE cluster_id=?", {scope_b, b}));
    Ok(session->Commit());
    session.reset();

    v2::RootServerOptions opts;
    opts.cluster_id = a;
    opts.port = 0;
    opts.metastore = db;
    v2::RootServer rsa, rsb;
    Ok(rsa.Initialize(opts));
    Ok(rsa.Start());
    opts.cluster_id = b;
    Ok(rsb.Initialize(opts));
    Ok(rsb.Start());
    const ChunkServerEndpoint ep_a{"127.0.0.1", rsa.port()}, ep_b{"127.0.0.1", rsb.port()};
    RootServerClient roots_a({ep_a}), roots_b({ep_b});
    ServiceDirectory da, dbview;
    const auto wait = [](auto&& predicate) {
      const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(10);
      while (!predicate()) {
        assert(std::chrono::steady_clock::now() < end);
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
      }
    };
    wait([&]{ return roots_a.Discover(da).ok() && roots_b.Discover(dbview).ok(); });
    assert(da.namespace_id == a && dbview.namespace_id == scope_b && da.metaservers.empty() && dbview.metaservers.empty());
    ChunkServerReport report{std::string(32, 'a'), {"127.0.0.1", 32122}, {std::string(32, 'b')}, 60, std::string(32, 'c')};
    auto first = roots_a.Report(report, 0);
    Ok(first.status);
    ChunkServerEndpoint route;
    assert(roots_b.Resolve(report.node_id, report.disk_ids.front(), route).code == Code::kNotFound);
    auto other = roots_b.Report(report, 0);
    Ok(other.status);
    assert(first.session != other.session);
    ++report.heartbeat_sn;
    assert(roots_b.Report(report, first.session).status.code == Code::kConflict);
    Ok(roots_a.Report(report, first.session).status);

    Faults faults;
    ChunkClient chunks(faults);
    v2::MetaServerNetworkOptions net;
    net.rootserver_endpoints = {ep_a};
    net.port = 0;
    net.heartbeat_interval_seconds = 1;
    v2::MetaServer msa, peer, msb;
    Ok(msa.Initialize(db, net, chunks));
    Ok(peer.Initialize(db, net, chunks));
    net.rootserver_endpoints = {ep_b};
    Ok(msb.Initialize(db, net, chunks));
    Ok(msa.Start());
    Ok(peer.Start());
    Ok(msb.Start());
    wait([&]{ return roots_a.Discover(da).ok() && da.metaservers.size() == 2 &&
                     roots_b.Discover(dbview).ok() && dbview.metaservers.size() == 1; });
    const auto beat = [&](uint64_t ns, uint64_t token) {
      kyte::protocol::MetaHeartbeatWire::Frame frame;
      Ok(kyte::protocol::MetaHeartbeatWire::Encode({report.node_id, report.disk_ids[0], token, ns}, frame));
      v2::local::IoDeadline deadline(1000000);
      bool sent = false;
      return kyte::protocol::NativeControl::Send(da.metaservers.front(), frame, deadline, sent, [&](int fd) {
        assert(kyte::protocol::ControlSocket::Transfer(fd, frame, false, deadline));
        return kyte::protocol::MetaHeartbeatWire::CheckReply(ns, token, frame);
      });
    };
    Ok(beat(a, first.session));
    assert(beat(a, other.session).code == Code::kConflict);
    assert(beat(scope_b, other.session).code == Code::kNamespaceMismatch);
    const auto addr = [](const ChunkServerEndpoint& e) { return e.ip + ":" + std::to_string(e.port); };
    Sdk sdk_a, sdk_b;
    Ok(sdk_a.Initialize({addr(ep_a)}));
    Ok(sdk_b.Initialize({addr(ep_b)}));
    std::string name(KYTESTORE_BLOB_NAME_MAX_BYTES, 'z');
    name[1] = '\t'; name[2] = '\n'; name[3] = char(0xff);
    BlobCreateOptions spec{4096, ReplicaType::Replica, name, {}, 1};
    BlobId left{}, right{}, found{};
    Ok(sdk_a.CreateBlob(spec, left));
    assert(sdk_a.CreateBlob(spec, found).code == KYTESTORE_ALREADY_EXISTS && !found.high && !found.low);
    assert(sdk_b.LookupBlobId(name, found).code == KYTESTORE_NOT_FOUND);
    Ok(sdk_b.CreateBlob(spec, right));
    assert(left.high == a && right.high == scope_b && left.low == right.low);
    Names(sdk_a, sdk_b, addr(ep_a));
    NamePages(sdk_a, addr(ep_a));
#ifdef KYTE_ENABLE_FAULT_INJECTION
    // After two lost responses, the peer replays the original Create decision.
    BlobCreateOptions replay{4096, ReplicaType::Replica, "lost-create-reply", {}, 1};
    fault::Configure(1, {{"ms.catalog.drop_create_reply", 1000000, 0, 2, Code::kUnavailable}});
    Ok(sdk_a.CreateBlob(replay, found));
    const auto recovered = found;
    Ok(sdk_a.LookupBlobId(replay.blob_name, found));
    assert(found.high == a && found.low == recovered.low && fault::Snapshot().front().hits == 2);
    replay.blob_name = "unconfirmed-create";
    fault::Configure(2, {{"ms.catalog.drop_create_reply", 1000000, 0, UINT64_MAX, Code::kUnavailable}});
    assert(sdk_a.CreateBlob(replay, found).code == KYTESTORE_OUTCOME_UNKNOWN && !found.low);
    fault::Reset();
    Ok(sdk_a.LookupBlobId(replay.blob_name, found));
    assert(found.high == a && found.low != recovered.low);
#endif
    SessionLease lease;
    assert(msa.Api()->CreateSession({{0, 1000000}, {42, 1}}, "client", lease).code == KYTESTORE_NAMESPACE_MISMATCH);
    assert(msa.Api()->CreateBlob({{scope_b, 1000000}, {42, 2}}, spec, found).code == KYTESTORE_NAMESPACE_MISMATCH);
    msa.Stop();
    wait([&]{ return roots_a.Discover(da).ok() && da.metaservers.size() == 1; });
    Ok(sdk_a.LookupBlobId(name, found));
    assert(found.high == left.high && found.low == left.low);
    // The warm catalog still works through the peer MS when RS is down.
    rsa.Stop();
    Ok(sdk_a.LookupBlobId(name, found));
    assert(found.high == left.high);
    v2::MetaServer late;
    net.rootserver_endpoints = {ep_a};
    Ok(late.Initialize(db, net, chunks));
    Ok(late.Start());
    assert(!late.Api());
    opts.port = ep_a.port;
    v2::RootServer moved;
    Ok(moved.Initialize(opts));
    Ok(moved.Start());
    wait([&]{ return roots_a.Discover(da).code == Code::kNamespaceMismatch; });
    assert(roots_a.Report(report, 0).status.code == Code::kNamespaceMismatch);
    wait([&]{ return late.Api() != nullptr; });
    net.rootserver_endpoints = {ep_b};
    // A stale directory may lead to a live address now serving another namespace.
    auto old_ms_port = peer.port();
    peer.Stop();
    v2::MetaServer foreign;
    net.port = old_ms_port;
    Ok(foreign.Initialize(db, net, chunks));
    Ok(foreign.Start());
    wait([&]{ return foreign.Api() != nullptr; });
    spec.blob_name = "never-create-abroad";
    assert(sdk_a.CreateBlob(spec, found).code == KYTESTORE_NAMESPACE_MISMATCH && !found.low);
    assert(sdk_b.LookupBlobId(spec.blob_name, found).code == KYTESTORE_NOT_FOUND);
  }
  static int Run(std::string_view mode) {
    MetaStoreOptions config;
    Ok(MetaStoreOptions::FromEnvironment(config));
    config.io_timeout_seconds = 3;
    MysqlMetadataStore store(config, kNamespace);
    Fixture f(store, store, kNamespace);
    if (mode == "schema") {
      Ok(store.ApplySchema());
      Ok(store.CheckSchema());
    } else if (mode == "discovery")
      Discovery(config);
    else if (mode == "contracts")
      Contracts(config);
    else if (mode == "uaw_commit") {
      MysqlMetadataStore primary(config, kNamespace + 3), peer(config, kNamespace + 3);
      Fixture uaw(primary, peer, kNamespace + 3);
      metaserver_service::UawContract(uaw, [] { stop_at_commit = true; });
    } else if (mode == "commit") {
      BlobId id{99, 99};
      stop_at_commit = true;
      auto result = f.a->CreateBlob(create, options, id);
      assert(result.code == KYTESTORE_OUTCOME_UNKNOWN && result.cause_code == KYTESTORE_UNAVAILABLE &&
             !id.low);
    } else if (mode == "partial") {
      auto r = store.Run(call, true, [](Transaction& tx) -> Status {
        tx.Put({Table::Sequence, 0, 0, "partial"}, uint64_t(16));
        Pause("PARTIAL");
        tx.Put({Table::Sequence, 0, 0, "other"}, uint64_t(32));
        return {};
      });
      assert(r.code == KYTESTORE_UNAVAILABLE || r.code == KYTESTORE_IO_ERROR);
    } else if (mode == "lockwait") {
      MysqlPool pool(config);
      std::unique_ptr<MysqlSession> holder, waiter;
      Ok(pool.Acquire(holder));
      Ok(pool.Acquire(waiter));
      Ok(holder->Admin("CREATE TABLE wait_fixture(id INT PRIMARY KEY) ENGINE=InnoDB"));
      Ok(holder->Write("INSERT INTO wait_fixture VALUES(1)"));
      Ok(holder->Begin());
      MysqlRows rows;
      Ok(holder->Query("SELECT id FROM wait_fixture WHERE id=1 FOR UPDATE", {}, rows));
      Ok(waiter->Begin());
      Ok(waiter->Write("INSERT INTO wait_fixture VALUES(2)"));
      assert(waiter->Write("DELETE FROM wait_fixture WHERE id=1").code == client::Code::kBusy);
      assert(!waiter->Commit().ok());
      waiter.reset();
      Ok(holder->Rollback());
      Ok(holder->Query("SELECT id FROM wait_fixture", {}, rows));
      assert(rows.size() == 1 && rows[0][0] == "1");
    } else if (mode == "verify") {
      OperationState original;
      Ok(f.b->QueryOperation(call, Receipt(), original));
      auto expected = std::get<BlobId>(std::get<CompletedOperation>(original).value);
      BlobId found{}, replay{};
      Ok(f.b->LookupBlobId(call, options.blob_name, found));
      Ok(f.b->CreateBlob(create, options, replay));
      assert(found.high == expected.high && found.low == expected.low && replay.low == found.low);
      Ok(store.Run(call, false, [](Transaction& tx) -> Status {
        assert(!tx.Find({Table::Sequence, 0, 0, "partial"}) && !tx.Find({Table::Sequence, 0, 0, "other"}));
        return {};
      }));
    } else if (mode == "outage" || mode == "readonly" || mode == "missing" || mode == "unsafe") {
      for (unsigned i = 0; i < 80; ++i) {
        BlobId out{99, 99};
        auto result = f.a->LookupBlobId(call, options.blob_name, out);
        assert(result.code == KYTESTORE_UNAVAILABLE && !out.low);
        auto attempt = create;
        attempt.operation_id.low = 101;
        result = f.a->CreateBlob(attempt, {8192, ReplicaType::Replica, "unavailable", {}, 1}, out);
        assert(result.code == KYTESTORE_UNAVAILABLE && !out.low);
      }
      if (mode == "outage") {
        Pause("RESTORE");
        BlobId restored{};
        Ok(f.a->LookupBlobId(call, options.blob_name, restored));
        assert(restored.high == kNamespace && restored.low);
      }
    } else if (mode == "missing_alias") {
      BlobId id{}, unchanged{};
      Ok(f.b->LookupBlobId(call, "owned", id));
      Decision<std::monostate> removed;
      assert(f.a->DeleteBlob({call, {940, 5}}, id, removed).code == KYTESTORE_CORRUPTION);
      Ok(f.b->LookupBlobId(call, "owned", unchanged));
      assert(id.high == unchanged.high && id.low == unchanged.low);
    } else if (mode == "corrupt") {
      BlobId id{99, 99};
      assert(f.b->LookupBlobId(call, options.blob_name, id).code == KYTESTORE_CORRUPTION && !id.low);
    } else
      return 2;
    return 0;
  }
};
int Entry(int argc, char** argv) { return argc == 2 ? Driver::Run(argv[1]) : 2; }
}  // namespace kytestore::tests::mysql_ms_driver

// Synchronize only the test executable at the real connector's COMMIT boundary.
// The TCP relay discards the server's reply after the database has executed the statement.
extern "C" int __wrap_mysql_query(st_mysql* db, const char* sql) {
  using kytestore::tests::mysql_ms_driver::Driver;
  if (Driver::stop_at_commit && std::strcmp(sql, "COMMIT") == 0) {
    Driver::stop_at_commit = false;
    Driver::Pause("COMMIT");
  }
  return __real_mysql_query(db, sql);
}
