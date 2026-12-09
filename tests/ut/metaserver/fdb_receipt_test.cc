#include <cassert>

#include "../common/metaserver_open_fixture.h"
#include "metaserver/row_codec.h"
#include "metastore/fdb/receipt_layout.h"

namespace kytestore::tests::fdb_receipt {
using namespace kyte::meta;
using kyte::metastore::fdb::ReceiptLayout;

static bool FailsWith(decltype(Status::code) code, const auto& action) {
  try {
    action();
  } catch (const StoreFailure& e) {
    return e.status.code == code;
  }
  return false;
}

int Entry(int, char**) {
  constexpr size_t part = ReceiptLayout::kValueBytes;
  constexpr uint64_t ns = 7;
  const auto key = RowCodec::Key({Table::Operation, 1, 2, "3"});
  const auto prefix = ReceiptLayout::ClusterPrefix("test/", ns);
  assert(prefix != ReceiptLayout::ClusterPrefix("test/", 8));
  assert(FailsWith(KYTESTORE_INVALID_ARGUMENT, [&] { ReceiptLayout::ClusterPrefix("test/", 0); }));
  assert(!ReceiptLayout::PartPrefix(prefix, key + std::string(1, '\0'))
              .starts_with(ReceiptLayout::PartPrefix(prefix, key)));
  assert(ReceiptLayout::Parts(part) == 0 && ReceiptLayout::Parts(part + 1) == 2);
  assert(ReceiptLayout::Parts(ReceiptLayout::kTransactionBytes) == ReceiptLayout::kMaxParts);
  assert(FailsWith(KYTESTORE_METADATA_LIMIT_EXCEEDED,
                   [&] { ReceiptLayout::Parts(ReceiptLayout::kTransactionBytes + 1); }));

  OperationRecord op{
      MutationMethod::OpenWrite, {}, CompletedOperation{{KYTESTORE_IO_ERROR, std::string(2 * part, 'a')}, {}}};
  auto bytes = RowCodec::Encode(ns, key, op);
  const auto root = ReceiptLayout::Manifest(ns, key, bytes.size());
  assert(!ReceiptLayout::IsManifest(bytes) && ReceiptLayout::IsManifest(root));
  assert(ReceiptLayout::Size(ns, key, root) == bytes.size());
  for (const auto& bad : {root.substr(0, 5), root + "x", std::string(root).replace(1, 1, "x")})
    assert(FailsWith(KYTESTORE_CORRUPTION, [&] { ReceiptLayout::Size(ns, key, bad); }));
  assert(FailsWith(KYTESTORE_CORRUPTION, [&] { ReceiptLayout::Size(8, key, root); }));
  assert(FailsWith(KYTESTORE_CORRUPTION, [&] { ReceiptLayout::Size(ns, key + "x", root); }));
  std::string joined;
  assert(FailsWith(KYTESTORE_CORRUPTION, [&] { ReceiptLayout::AppendPart(joined, bytes.size(), std::nullopt); }));
  assert(FailsWith(KYTESTORE_CORRUPTION, [&] { ReceiptLayout::AppendPart(joined, bytes.size(), "short"); }));
  for (size_t i = 0; i < bytes.size(); i += part)
    ReceiptLayout::AppendPart(joined, bytes.size(), std::string_view(bytes).substr(i, part));
  assert(RowCodec::Encode(ns, key, RowCodec::Decode(ns, key, joined)) == bytes);
  std::swap_ranges(joined.begin(), joined.begin() + part, joined.begin() + part);
  assert(FailsWith(KYTESTORE_CORRUPTION, [&] { RowCodec::Decode(ns, key, joined); }));

  meta_fixture::Fixture f;
  assert(meta_fixture::WriterOpenFixture::VerifyReplay(f.store, f.store, f.call.cluster_id) > part);
  OperationId original;
  unsigned attempts = 0;
  f.SeedMutation([&](const Mutation& m) -> Status {
    if (++attempts == 1) {
      original = m.operation_id;
      return {KYTESTORE_BUSY, "allocator advanced", KYTESTORE_CONFLICT};
    }
    assert(m.operation_id == original);
    return {};
  });
  assert(attempts == 2);
  return 0;
}
}  // namespace kytestore::tests::fdb_receipt
