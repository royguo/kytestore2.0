#include "metastore_open_sizes.h"

#include <iostream>
#include <set>
#include <stdexcept>

#include "metaserver/blob_validation.h"
#include "metaserver/row_codec.h"
#include "metastore_profile.h"

namespace kytestore::benchmarks::metaserver {
using namespace tests::meta_fixture;

static void MeasureLayout(Fixture& f, MetadataStore& store, const BlobCreateOptions& layout, std::string_view label) {
  const auto width = std::max<uint64_t>(1, layout.ec.data_units);
  const auto limit =
      std::min<uint64_t>(f.options.page_size, BlobCreateOptions::kMaxCapacityBytes / (width * f.options.unit_capacity));
  for (auto groups : std::set<uint64_t>{1, std::min<uint64_t>(16, limit), std::min<uint64_t>(32, limit), limit}) {
    const auto name = std::string("sizes/") + std::to_string(f.sequence);
    const auto blob = WriterOpenFixture::Seed(f, store, groups, name, layout);
    const auto request = f.Mut();
    Decision<WriteView> reply;
    int64_t txn_bytes = 0;
    native_transaction_size = &txn_bytes;
    const auto s = f.a->OpenWrite(request, blob.blob, blob.session, reply);
    native_transaction_size = nullptr;
    RequireCatalogSuccess(s);
    blob.Check(reply);
    if (txn_bytes <= 0) throw std::runtime_error("missing native publishing transaction size");
    const auto& view = std::get<WriteView>(reply);
    const OperationRecord receipt{MutationMethod::OpenWrite, Arguments().Add(blob.blob).Add(blob.session).Hash(),
                                  CompletedOperation{{}, view}};
    // The row key participates in the fixed-width checksum. Its byte length does not change the encoded value size.
    const auto bytes = RowCodec::Encode(f.call.cluster_id, RowCodec::Key({Table::Operation}), receipt).size();
    std::cout << label << ',' << layout.replica_count << ',' << layout.ec.data_units << ',' << layout.ec.parity_units
              << ',' << blob.slots << ',' << groups << ',' << bytes << ',' << txn_bytes << '\n';
  }
}

void MeasureOpenSizes(Fixture& f, MetadataStore& store, size_t page_size) {
  WriterOpenFixture::Configure(f);
  if (!page_size || page_size > 256) throw std::invalid_argument("invalid mapping page size");
  f.options.page_size = page_size;
  f.Restart();
  std::cout << "layout,replicas,data,parity,slots,groups,receipt_bytes,fdb_approximate_transaction_bytes\n";
  for (uint16_t n = 1; n <= ReadMapInfo::kMaxSlots; ++n)
    MeasureLayout(f, store, {0, ReplicaType::Replica, {}, {}, n}, "replica");
  for (const auto type : {ReplicaType::EcAw, ReplicaType::EcUaw}) {
    for (uint16_t d = 2; d < ReadMapInfo::kMaxSlots; ++d) {
      for (uint16_t p = 1; p <= d; ++p) {
        const EcLayout ec{d, p, d * (64U << 10)};
        if (BlobValidation::ValidEc(ec, type))
          MeasureLayout(f, store, {0, type, {}, ec}, type == ReplicaType::EcAw ? "ec_aw" : "ec_uaw");
      }
    }
  }
}
}  // namespace kytestore::benchmarks::metaserver
