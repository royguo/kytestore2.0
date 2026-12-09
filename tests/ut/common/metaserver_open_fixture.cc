#include "metaserver_open_fixture.h"

#include <cstdio>
#include <stdexcept>
#include <utility>

#include "metaserver/blob_validation.h"
#include "metaserver/record_format.h"

namespace kytestore::tests::meta_fixture {
static constexpr uint64_t kUnitBytes = kytestore::client::ChunkCreateProfile::kDefaultCapacityBytes;

void WriterOpenFixture::Configure(Fixture& f) {
  f.options.unit_capacity = f.options.redo_capacity = kUnitBytes;
  f.options.page_size = ServiceOptions{}.page_size;
  f.options.session_lease_us = 600'000'000;
  f.Restart();
  RequireCatalogSuccess(f.a->LoadCreationAuthority(f.call));
}

WriterOpenFixture WriterOpenFixture::Seed(Fixture& f, MetadataStore& store, size_t groups, const std::string& name,
                                          kytestore::BlobCreateOptions layout) {
  if (!groups || groups > f.options.page_size) throw std::invalid_argument("expected one complete writer map page");
  const auto type = layout.replica_type;
  layout.ec = BlobValidation::Layout(type, layout.ec);
  layout.replica_count = BlobValidation::ResolveReplicaCount(type, layout.replica_count);
  const auto slots = BlobValidation::Slots(type, layout.ec, layout.replica_count);
  const auto group_bytes = kUnitBytes * (BlobValidation::IsEc(type) ? layout.ec.data_units : 1);
  layout.blob_name = name;
  layout.capacity_bytes = groups * group_bytes;
  BlobId blob;
  f.SeedMutation([&](const Mutation& op) { return f.a->CreateBlob(op, layout, blob); });
  SessionLease lease;
  f.SeedMutation([&](const Mutation& op) { return f.a->CreateSession(op, name, lease); });
  IdRange ids;
  RequireCatalogSuccess(store.ReserveIds(f.call, IdKind::Chunk, groups * (1 + slots), ids));
  // Seed only the inputs to OpenWrite. The timed call performs its own admission, writer installation,
  // ordered mapping scan, Group reads and durable receipt publication through the actual Service.
  RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    auto record = tx.Required<BlobRecord>({Table::Blob, blob.low});
    record.state.sealed_prefix_end = groups * group_bytes;
    record.state.map_version += groups;
    record.next_index = groups;
    tx.Put({Table::Blob, blob.low}, record);
    for (size_t i = 0; i < groups; ++i) {
      GroupRecord group;
      group.blob = blob;
      group.state = GroupState::Sealed;
      group.durable.assign(slots, true);
      group.chunk.seal_revision = group.last_decision_revision = group.source_revision = 1;
      group.chunk.seal_length = group.chunk.mapped_length = group_bytes;
      auto& plan = group.chunk.plan;
      const auto id = ids.Take();
      plan.key = {id, i, 1};
      plan.writer_epoch = 1;
      plan.layout_version = BlobValidation::EcLayoutVersion(type);
      plan.blob_start = i * group_bytes;
      plan.capacity_bytes = group_bytes;
      plan.unit_capacity_bytes = kUnitBytes;
      plan.redo_capacity_bytes = type == ReplicaType::EcUaw ? kUnitBytes : 0;
      plan.replica_type = type;
      plan.replica_count = layout.replica_count;
      plan.ec = layout.ec;
      if (plan.ec.data_units) plan.packet_bytes = plan.ec.stripe_size_bytes / plan.ec.data_units;
      for (uint16_t slot = 0; slot < slots; ++slot) {
        char node[33], disk[33];
        std::snprintf(node, sizeof(node), "%032x", unsigned(slot) + 1);
        std::snprintf(disk, sizeof(disk), "%032x", unsigned(slot) + 256);
        const auto unit = ids.Take();
        auto role = UnitRole::Replica;
        uint16_t ordinal = slot;
        if (BlobValidation::IsEc(type)) {
          const uint16_t parity = plan.ec.data_units, redo = parity + plan.ec.parity_units;
          role = slot < parity ? UnitRole::Data : slot < redo ? UnitRole::Parity : UnitRole::Redo;
          if (slot >= parity) ordinal = slot - (slot < redo ? parity : redo);
        }
        plan.replicas.push_back({slot, {node, disk}, unit + 1, role, ordinal, unit, {"10.42.12.134", 7000}});
      }
      RequireCatalogSuccess(BlobValidation::ValidatePlan(plan));
      tx.Put({Table::Mapping, blob.low, plan.blob_start}, id);
      tx.Put({Table::Group, id}, std::move(group));
    }
    return {};
  }));
  return {blob, lease.session_id, groups, group_bytes, slots};
}

void WriterOpenFixture::Check(const Decision<WriteView>& result) const {
  const auto* v = std::get_if<WriteView>(&result);
  if (!v || v->owner.blob.high != blob.high || v->owner.blob.low != blob.low || v->owner.session_id != session ||
      v->owner.epoch != 1 || v->append_offset != groups * group_bytes || v->view.chunks.size() != groups ||
      v->view.next)
    throw std::runtime_error("OpenWrite lost its owner, EOF or mapping page");
  for (size_t i = 0; i < groups; ++i) {
    const auto& g = v->view.chunks[i];
    if (g.plan.key.index != i || g.plan.blob_start != i * group_bytes || g.plan.replicas.size() != slots ||
        !g.plan.replicas.back().unique_id || g.mapped_length != group_bytes)
      throw std::runtime_error("OpenWrite returned a different Group mapping");
  }
}

class LostWriterReply final : public MetadataStore {
 public:
  explicit LostWriterReply(MetadataStore& store) : store_(store) {}
  Status ReserveIds(const Call& c, IdKind kind, uint64_t count, IdRange& out) override {
    return store_.ReserveIds(c, kind, count, out);
  }
  Status Run(const Call& c, bool write, const std::function<Status(Transaction&)>& action) override {
    auto status = store_.Run(c, write, action);
    if (write && status.ok() && std::exchange(armed_, false))
      return {KYTESTORE_OUTCOME_UNKNOWN, "test dropped a confirmed OpenWrite reply"};
    return status;
  }
  void Arm() { armed_ = true; }

 private:
  MetadataStore& store_;  // Durable catalog shared with the independent service that handles the retry.
  bool armed_ = false;    // Drop exactly one successful write acknowledgement after setup finishes.
};

size_t WriterOpenFixture::VerifyReplay(MetadataStore& primary, MetadataStore& peer, uint64_t ns) {
  LostWriterReply lost(primary);
  Fixture f(lost, peer, ns);
  Configure(f);
  const auto target = Seed(f, primary, f.options.page_size, "writer/replay");
  const auto mutation = f.Mut();
  Decision<WriteView> opened;
  lost.Arm();
  if (f.a->OpenWrite(mutation, target.blob, target.session, opened).code != KYTESTORE_OUTCOME_UNKNOWN)
    throw std::runtime_error("expected an uncertain writer reply");

  OperationState receipt;
  const OperationQuery query{mutation.operation_id, MutationMethod::OpenWrite, target.blob,
                             Arguments().Add(target.blob).Add(target.session).Hash()};
  RequireCatalogSuccess(f.b->QueryOperation(f.call, query, receipt));
  const auto& completed = std::get<CompletedOperation>(receipt);
  RequireCatalogSuccess(completed.status);
  const auto& saved = std::get<WriteView>(completed.value);
  target.Check(saved);
  RowWriter expected;
  expected(saved);

  // A reconstructed map would contain a newer incarnation. The operation must return the first writer's exact view.
  const auto id = saved.view.chunks.front().plan.key.chunk_id;
  RequireCatalogSuccess(peer.Run(f.call, true, [&](Transaction& tx) -> Status {
    const StoreKey key{Table::Group, id};
    auto row = tx.Required<GroupRecord>(key);
    ++row.chunk.plan.replicas.front().unique_id;
    tx.Put(key, std::move(row));
    return {};
  }));
  f.Restart();
  RequireCatalogSuccess(f.b->OpenWrite(mutation, target.blob, target.session, opened));
  target.Check(opened);
  RowWriter replay;
  replay(std::get<WriteView>(opened));
  if (replay.data != expected.data ||
      f.b->OpenWrite(mutation, target.blob, target.session + 1, opened).code != KYTESTORE_CONFLICT)
    throw std::runtime_error("OpenWrite replay changed the decision or accepted different arguments");
  return expected.data.size();
}
}  // namespace kytestore::tests::meta_fixture
