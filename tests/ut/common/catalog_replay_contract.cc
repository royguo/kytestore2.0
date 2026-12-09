#include <cassert>

#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

// Losing a response before delivery must preserve the old decision even after the original name is reused.
void CatalogReplayContract(Fixture& f, MemoryStore* counters) {
  const std::string name = "decision-replay";
  const BlobCreateOptions options{65536, ReplicaType::Replica, name, {}, 3};
  BlobId first, replacement, found;
  RequireCatalogSuccess(f.a->CreateBlob(f.Mut(), options, first));
  const auto alias = name + "-alias";
  const auto link = f.Mut();
  const auto erase = f.Mut();
  const auto before = counters ? counters->receipt_fetches.load() : 0;
  RequireCatalogSuccess(f.a->HardLinkBlob(link, first, alias));
  Decision<std::monostate> removed;
  RequireCatalogSuccess(f.b->UnlinkBlob(f.Mut(), first, alias, removed));
  RequireCatalogSuccess(f.a->DeleteBlob(erase, first, removed));
  if (counters) assert(counters->receipt_fetches == before);
  RequireCatalogSuccess(f.b->CreateBlob(f.Mut(), options, replacement));
  f.Restart();
  RequireCatalogSuccess(f.b->DeleteBlob(erase, first, removed));
  RequireCatalogSuccess(f.b->HardLinkBlob(link, first, alias));
  assert(f.a->HardLinkBlob(link, first, alias + "-different").code == KYTESTORE_CONFLICT);
  RequireCatalogSuccess(f.b->LookupBlobId(f.call, name, found));
  assert(first.low != replacement.low && found.low == replacement.low);
  assert(f.b->LookupBlobId(f.call, alias, found).code == KYTESTORE_NOT_FOUND);
  if (counters) assert(counters->receipt_fetches > before);
}

}  // namespace kytestore::tests::metaserver_service
