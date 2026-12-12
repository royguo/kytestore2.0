#include <barrier>
#include <cassert>
#include <future>
#include <thread>

#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

static void UsagePages() {
  Fixture f;
  NamespaceUsagePage page;
  assert(f.a->ReadNamespaceUsage(f.call, 99, 0, page).code == KYTESTORE_NAMESPACE_NOT_FOUND);
  assert(f.a->ReadNamespaceUsage(f.call, 1, kMaxBlobSequence, page).code == KYTESTORE_INVALID_ARGUMENT);
  RequireCatalogSuccess(f.a->ReadNamespaceUsage(f.call, 0, 0, page));
  assert(!page.next && !page.usage.logical_bytes && !page.usage.physical_bytes);
  // The last namespace's range ends at UINT64_MAX. A retired row still advances pagination,
  // while a Blob with multiple names appears exactly once.
  constexpr auto ns = UINT16_MAX;
  constexpr uint64_t base = uint64_t{ns} << KYTESTORE_BLOB_SEQUENCE_BITS;
  RequireCatalogSuccess(f.a->CreateNamespace(f.Mut(), ns, "usage", {}));
  RequireCatalogSuccess(f.a->SoftDeleteNamespace(f.Mut(), ns));
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    for (uint64_t i = 1; i <= NamespaceUsagePage::kRows + 1; ++i) {
      BlobRecord b;
      b.state.blob = {f.call.cluster_id, base | (i <= NamespaceUsagePage::kRows ? i : kMaxBlobSequence)};
      b.state.replica_count = 3;
      b.state.capacity_bytes = 1u << 30;
      b.state.published_end = 4090;
      b.state.first_valid_offset = 89;
      b.deleted = i == NamespaceUsagePage::kRows;
      b.state.link_count = b.deleted ? 0 : 2;
      tx.Put({Table::Blob, b.state.blob.low}, b);
    }
    return {};
  }));
  RequireCatalogSuccess(f.b->ReadNamespaceUsage(f.call, ns, 0, page));
  assert(page.next == NamespaceUsagePage::kRows);
  assert(page.usage.logical_bytes == (NamespaceUsagePage::kRows - 1) * 4001);
  assert(page.usage.physical_bytes == (NamespaceUsagePage::kRows - 1) * 3 * 4096);
  RequireCatalogSuccess(f.b->ReadNamespaceUsage(f.call, ns, page.next, page));
  assert(!page.next && page.usage.logical_bytes == 4001 && page.usage.physical_bytes == 3 * 4096);
  RequireCatalogSuccess(f.b->ReadNamespaceUsage(f.call, 1, 0, page));
  assert(!page.next && !page.usage.logical_bytes);
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    auto row = tx.Required<BlobRecord>({Table::Blob, base | 1});
    row.state.first_valid_offset = 5000;
    tx.Put({Table::Blob, base | 1}, row);
    return {};
  }));
  assert(f.b->ReadNamespaceUsage(f.call, ns, 0, page).code == KYTESTORE_CORRUPTION);
}

void NamespaceContract(Fixture& f) {
  UsagePages();
  NamespacePage page;
  auto list = [&](uint16_t after, uint32_t limit) {
    RequireCatalogSuccess(f.b->ListNamespaces(f.call, after, limit, page));
  };
  list(0, 1);
  assert(!page.has_more && page.entries.size() == 1 && page.entries[0].id == 1 && page.entries[0].name == "default" &&
         page.entries[0].description.empty() && !page.entries[0].soft_deleted);
  assert(f.b->ListNamespaces(f.call, 0, 0, page).code == KYTESTORE_INVALID_ARGUMENT && page.entries.empty());
  assert(f.b->ListNamespaces(f.call, 0, KYTESTORE_NAMESPACE_PAGE_MAX + 1, page).code == KYTESTORE_INVALID_ARGUMENT);
  assert(f.a->CreateNamespace(f.Mut(), 1, "other", {}).code == KYTESTORE_ALREADY_EXISTS);
  assert(f.a->CreateNamespace(f.Mut(), 42, "default", {}).code == KYTESTORE_ALREADY_EXISTS);
  assert(f.a->CreateNamespace(f.Mut(), 0, "other", {}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(f.a->CreateNamespace(f.Mut(), 42, "", {}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(f.a->CreateNamespace(f.Mut(), 42, std::string(256, 'x'), {}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(f.a->CreateNamespace(f.Mut(), 42, "bad", std::string_view("x\0y", 3)).code == KYTESTORE_INVALID_ARGUMENT);
  assert(f.a->CreateNamespace(f.Mut(), 42, "bad", std::string(1025, 'x')).code == KYTESTORE_INVALID_ARGUMENT);
  assert(f.a->RenameNamespace(f.Mut(), 1, "another").code == KYTESTORE_CONFLICT);
  assert(f.a->SoftDeleteNamespace(f.Mut(), 1).code == KYTESTORE_CONFLICT);
  assert(f.a->SoftDeleteNamespace(f.Mut(), 0).code == KYTESTORE_INVALID_ARGUMENT);
  assert(f.a->RenameNamespace(f.Mut(), 0, "another").code == KYTESTORE_INVALID_ARGUMENT);
  assert(f.a->RenameNamespace(f.Mut(), 42, "another").code == KYTESTORE_NAMESPACE_NOT_FOUND);
  assert(f.a->SoftDeleteNamespace(f.Mut(), 42).code == KYTESTORE_NAMESPACE_NOT_FOUND);

  BlobCreateOptions opts{4096, ReplicaType::Replica, "same/name", {}, 1};
  BlobId original{}, tenant{}, looked_up{};
  RequireCatalogSuccess(f.a->CreateBlob(f.Mut(), opts, original));
  assert(original.high == f.call.cluster_id && kytestore_blob_namespace_id(original) == 1);
  opts.namespace_id = UINT16_MAX;
  const auto denied = f.Mut();
  assert(f.b->CreateBlob(denied, opts, tenant).code == KYTESTORE_NAMESPACE_NOT_FOUND && !tenant.low);
  const auto registration = f.Mut();
  std::string description(1024, 'd');
  RequireCatalogSuccess(f.a->CreateNamespace(registration, UINT16_MAX, "orders", description));
  RequireCatalogSuccess(f.b->CreateNamespace(registration, UINT16_MAX, "orders", description));
  assert(f.b->CreateNamespace(registration, UINT16_MAX, "orders", "changed").code == KYTESTORE_CONFLICT);
  assert(f.b->CreateNamespace(f.Mut(), UINT16_MAX, "other", {}).code == KYTESTORE_ALREADY_EXISTS);
  assert(f.b->CreateNamespace(f.Mut(), 42, "orders", {}).code == KYTESTORE_ALREADY_EXISTS);
  RequireCatalogSuccess(f.a->CreateNamespace(f.Mut(), 42, "other", {}));
  assert(f.b->CreateBlob(denied, opts, tenant).code == KYTESTORE_NAMESPACE_NOT_FOUND && !tenant.low);
  const auto create = f.Mut();
  RequireCatalogSuccess(f.b->CreateBlob(create, opts, tenant));
  assert(tenant.high == original.high && kytestore_blob_namespace_id(tenant) == UINT16_MAX &&
         tenant.low != original.low);
  opts.namespace_id = 1;
  assert(f.a->CreateBlob(create, opts, looked_up).code == KYTESTORE_CONFLICT);
  RequireCatalogSuccess(f.a->LookupBlobId(f.call, "same/name", looked_up));
  assert(looked_up.low == original.low);
  RequireCatalogSuccess(f.a->LookupBlobId(f.call, "same/name", looked_up, UINT16_MAX));
  assert(looked_up.low == tenant.low);
  RequireCatalogSuccess(f.b->HardLinkBlob(f.Mut(), tenant, "only-here"));
  assert(f.b->LookupBlobId(f.call, "only-here", looked_up).code == KYTESTORE_NOT_FOUND && !looked_up.low);
  Decision<std::monostate> done;
  RequireCatalogSuccess(f.b->RenameBlob(f.Mut(), tenant, "only-here", "renamed", RenameMode::NoReplace, done));
  BlobListPage blobs;
  RequireCatalogSuccess(f.a->ListBlobs(f.call, "", "", 1, blobs, UINT16_MAX));
  assert(blobs.has_more && blobs.entries[0].name == "renamed" && blobs.entries[0].id.low == tenant.low);
  RequireCatalogSuccess(f.b->ListBlobs(f.call, "", "renamed", 1, blobs, UINT16_MAX));
  assert(!blobs.has_more && blobs.entries.size() == 1 && blobs.entries[0].name == "same/name" &&
         blobs.entries[0].id.low == tenant.low);
  RequireCatalogSuccess(f.b->ListBlobs(f.call, "", "", 1, blobs));
  assert(!blobs.has_more && blobs.entries.size() == 1 && blobs.entries[0].name == "same/name" &&
         blobs.entries[0].id.low == original.low);
  RequireCatalogSuccess(f.a->UnlinkBlob(f.Mut(), tenant, "renamed", done));
  assert(f.a->RenameNamespace(f.Mut(), UINT16_MAX, "other").code == KYTESTORE_ALREADY_EXISTS);
  assert(f.a->RenameNamespace(f.Mut(), UINT16_MAX, "default").code == KYTESTORE_ALREADY_EXISTS);
  RequireCatalogSuccess(f.a->RenameNamespace(f.Mut(), UINT16_MAX, "payments"));
  RequireCatalogSuccess(f.a->RenameNamespace(f.Mut(), UINT16_MAX, "payments"));
  RequireCatalogSuccess(f.b->CreateNamespace(f.Mut(), 2, "orders", {}));
  const auto remove = f.Mut();
  RequireCatalogSuccess(f.a->SoftDeleteNamespace(remove, UINT16_MAX));
  RequireCatalogSuccess(f.b->SoftDeleteNamespace(remove, UINT16_MAX));
  RequireCatalogSuccess(f.b->SoftDeleteNamespace(f.Mut(), UINT16_MAX));
  assert(f.a->RenameNamespace(f.Mut(), UINT16_MAX, "restored").code == KYTESTORE_CONFLICT);
  assert(f.a->CreateNamespace(f.Mut(), 5, "payments", {}).code == KYTESTORE_ALREADY_EXISTS);
  assert(f.a->CreateNamespace(f.Mut(), UINT16_MAX, "reborn", {}).code == KYTESTORE_ALREADY_EXISTS);
  f.Restart();
  list(0, 1);
  assert(page.entries.size() == 1 && page.entries[0].id == 1 && page.has_more);
  list(1, 2);
  assert(page.entries.size() == 2 && page.entries[0].id == 2 && page.entries[1].id == 42 && page.has_more);
  list(42, 1);
  assert(page.entries.size() == 1 && !page.has_more && page.entries[0].id == UINT16_MAX &&
         page.entries[0].name == "payments" && page.entries[0].soft_deleted &&
         page.entries[0].description == description);
  list(UINT16_MAX, 1);
  assert(page.entries.empty() && !page.has_more);
  opts.namespace_id = UINT16_MAX;
  opts.blob_name = "late";
  RequireCatalogSuccess(f.b->CreateBlob(f.Mut(), opts, looked_up));
  RequireCatalogSuccess(f.a->DeleteBlob(f.Mut(), tenant, done));
  RequireCatalogSuccess(f.a->LookupBlobId(f.call, "same/name", looked_up));
  assert(looked_up.low == original.low);
  assert(f.a->LookupBlobId(f.call, "absent", looked_up, 19).code == KYTESTORE_NAMESPACE_NOT_FOUND);
  assert(f.a->ListBlobs(f.call, "", "", 2, blobs, 19).code == KYTESTORE_NAMESPACE_NOT_FOUND && blobs.entries.empty());
}

static void ConcurrentRegistryRefresh(Fixture& f) {
  f.store.before_namespace_page = [](uint64_t first) {
    if (first > 1000) throw StoreFailure{{KYTESTORE_UNAVAILABLE, "lost second registry page"}};
  };
  auto pages = f.store.namespace_key_pages.load();
  BlobId found{};
  assert(f.b->LookupBlobId(f.call, "missing", found, 1000).code == KYTESTORE_UNAVAILABLE);
  assert(f.store.namespace_key_pages == pages + 2 && !found.low);
  // Even an ID on the first page must retry the whole snapshot after a later page failed.
  assert(f.b->LookupBlobId(f.call, "missing", found, 1000).code == KYTESTORE_UNAVAILABLE);
  assert(f.store.namespace_key_pages == pages + 4);
  std::promise<void> scanning, release;
  auto entered = scanning.get_future();
  auto resume = release.get_future();
  f.store.before_namespace_page = [&](uint64_t first) {
    if (first == 2) {
      scanning.set_value();
      assert(resume.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    }
  };
  pages = f.store.namespace_key_pages.load();
  constexpr unsigned callers = 16;
  std::barrier cold(callers);
  std::vector<std::thread> requests;
  for (unsigned i = 0; i < callers; ++i) {
    requests.emplace_back([&, i] {
      BlobId missing{};
      cold.arrive_and_wait();
      assert(f.b->LookupBlobId(f.call, "missing", missing, i % 2 ? 1000 : 1256).code == KYTESTORE_NOT_FOUND);
      assert(!missing.low);
    });
  }
  assert(entered.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
  // A caller with a shorter budget leaves the in-flight refresh to the other callers.
  auto impatient = f.call;
  impatient.timeout_us = 20000;
  assert(f.b->LookupBlobId(impatient, "missing", found, 1000).code == KYTESTORE_DEADLINE_EXCEEDED && !found.low);
  // A client targeting another physical cluster must receive the routing error even during a refresh.
  auto foreign = impatient;
  ++foreign.cluster_id;
  BlobListPage stale;
  assert(f.b->ListBlobs(foreign, "", "", 1, stale, 1000).code == KYTESTORE_CLUSTER_MISMATCH && stale.entries.empty());
  release.set_value();
  for (auto& request : requests) request.join();
  f.store.before_namespace_page = {};
  assert(f.store.namespace_key_pages == pages + 2);
}

static void ExpiredCatalogRead(Fixture& f) {
  BlobId found{};
  // Let registry I/O consume the caller's budget. A second store operation would consume this fault.
  for (bool list : {false, true}) {
    f.Restart();
    auto short_call = f.call;
    short_call.timeout_us = 20000;
    f.store.before_namespace_page = [&](uint64_t first) {
      if (first == 2) return;
      f.faults.Once("ms.store.read", KYTESTORE_IO_ERROR);
      std::this_thread::sleep_for(std::chrono::microseconds(short_call.timeout_us));
    };
    BlobListPage blobs;
    const auto result =
        list ? f.b->ListBlobs(short_call, "", "", 1, blobs, 13) : f.b->LookupBlobId(short_call, "missing", found, 13);
    assert(result.code == KYTESTORE_DEADLINE_EXCEEDED && !found.low && blobs.entries.empty());
    f.store.before_namespace_page = {};
    assert(f.b->LookupBlobId(f.call, "missing", found, 13).code == KYTESTORE_IO_ERROR);
    assert(f.b->LookupBlobId(f.call, "missing", found, 13).code == KYTESTORE_NOT_FOUND);
  }
}

void NamespaceFaultContract() {
  Fixture f;
  const auto lost = f.Mut();
  f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
  assert(f.a->CreateNamespace(lost, 17, "reports", {}).code == KYTESTORE_UNAVAILABLE);
  BlobCreateOptions opts{4096, ReplicaType::Replica, "first", {}, 1, 0, 17};
  BlobId id{};
  assert(f.a->CreateBlob(f.Mut(), opts, id).code == KYTESTORE_NAMESPACE_NOT_FOUND);
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.a->CreateNamespace(lost, 17, "reports", {}).code == KYTESTORE_OUTCOME_UNKNOWN);
  const auto create = f.Mut();
  f.faults.Once("ms.store.read", KYTESTORE_UNAVAILABLE);
  assert(f.b->CreateBlob(create, opts, id).code == KYTESTORE_UNAVAILABLE && !id.low);
  RequireCatalogSuccess(f.b->CreateBlob(create, opts, id));
  RequireCatalogSuccess(f.a->CreateNamespace(lost, 17, "reports", {}));
  // A warm Create leaves this injected read failure for the next genuinely unknown ID.
  f.faults.Once("ms.store.read", KYTESTORE_UNAVAILABLE);
  opts.blob_name = "warm";
  RequireCatalogSuccess(f.b->CreateBlob(f.Mut(), opts, id));
  opts.namespace_id = 18;
  assert(f.b->CreateBlob(f.Mut(), opts, id).code == KYTESTORE_UNAVAILABLE);
  assert(f.b->CreateBlob(f.Mut(), opts, id).code == KYTESTORE_NAMESPACE_NOT_FOUND);

  // Cross the refresh batch boundary, then prove the restart loaded every page in a single cold pass.
  for (uint16_t ns = 1000; ns < 1257; ++ns)
    RequireCatalogSuccess(f.a->CreateNamespace(f.Mut(), ns, "page-" + std::to_string(ns), {}));
  f.Restart();
  ConcurrentRegistryRefresh(f);
  opts.namespace_id = 1256;
  RequireCatalogSuccess(f.b->CreateBlob(f.Mut(), opts, id));
  f.faults.Once("ms.store.read", KYTESTORE_UNAVAILABLE);
  opts.namespace_id = 1000;
  RequireCatalogSuccess(f.b->CreateBlob(f.Mut(), opts, id));
  opts.namespace_id = 13;
  assert(f.b->CreateBlob(f.Mut(), opts, id).code == KYTESTORE_UNAVAILABLE);
  // Missing IDs are never cached negatively. A new registration on A is immediately visible at B.
  const auto pages = f.store.namespace_key_pages.load();
  BlobId found{};
  for (int i = 0; i < 2; ++i)
    assert(f.b->LookupBlobId(f.call, "missing", found, 13).code == KYTESTORE_NAMESPACE_NOT_FOUND);
  assert(f.store.namespace_key_pages == pages + 4);
  RequireCatalogSuccess(f.a->CreateNamespace(f.Mut(), 13, "late-registration", {}));
  assert(f.b->LookupBlobId(f.call, "missing", found, 13).code == KYTESTORE_NOT_FOUND);
  assert(f.store.namespace_key_pages == pages + 6);
  ExpiredCatalogRead(f);
  // Independent writers race on the same name. The loser must retain neither the name nor its tentative ID.
  std::barrier start(2);
  std::array<Status, 2> status;
  auto raced = [&](int i, Service& ms, Mutation op) {
    start.arrive_and_wait();
    status[i] = ms.CreateNamespace(op, 100 + i, "race", {});
  };
  std::thread peer(raced, 1, std::ref(*f.b), f.Mut());
  raced(0, *f.a, f.Mut());
  peer.join();
  assert(status[0].ok() != status[1].ok());
  const auto loser = status[0].ok() ? 1 : 0;
  assert(status[loser].code == KYTESTORE_ALREADY_EXISTS);
  RequireCatalogSuccess(f.b->CreateNamespace(f.Mut(), 100 + loser, "other", {}));
}
}  // namespace kytestore::tests::metaserver_service
