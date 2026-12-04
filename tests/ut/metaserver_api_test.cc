#include <algorithm>
#include <cassert>
#include <type_traits>

#include "kyte/meta/blob_validation.h"
#include "kyte/meta/client.h"
#include "kyte/meta/foreground_rpc_metrics.h"
#include "kyte/meta/maintenance.h"
#include "kyte/protocol/meta_io.h"
#include "kyte/protocol/openmetrics_counters.h"

namespace kytestore::tests::metaserver_api {
using namespace kyte::meta;

// Keep the object creation boundary usable in a catalog-only build.
using CreateMethod = Status (BlobCatalog::*)(const Mutation&, const BlobCreateOptions&, BlobId&);
static_assert(std::is_same_v<decltype(&BlobCatalog::CreateBlob), CreateMethod>);
static_assert(std::is_base_of_v<BlobCatalog, BlobMetadataClient>);
static_assert(std::is_abstract_v<MaintenanceClient> && std::is_abstract_v<ReplicaInspectionClient>);

static void GrantWireLimits() {
  GroupGrant grant;
  grant.groups.resize(GroupGrant::kMaxWindow);
  for (auto& group : grant.groups) group.plan.replicas.resize(GroupGrant::kMaxTargets / GroupGrant::kMaxWindow);
  RowWriter encoded;
  encoded(grant, uint32_t{42});
  RowReader reader(encoded.data);
  GroupGrant decoded;
  uint32_t marker = 0;
  reader(decoded, marker);
  assert(decoded.groups.size() == GroupGrant::kMaxWindow && marker == 42 && reader.bytes.empty());

  // Encode a raw vector to exercise the consumer independently of the producer's cardinality checks.
  auto rejected = [](const GroupGrant& malformed) {
    RowWriter raw;
    raw(malformed.groups);
    try {
      GroupGrant result;
      RowReader input(raw.data);
      input(result);
    } catch (const StoreFailure& failure) {
      return failure.status.code == KYTESTORE_CORRUPTION;
    }
    return false;
  };
  grant.groups.back().plan.replicas.emplace_back();
  assert(rejected(grant));
  grant.groups.emplace_back();
  assert(rejected(grant));
  grant.groups.resize(1);
  grant.groups.front().plan.replicas.front().target.node_id.resize(GroupGrant::kMaxEncodedBytes, 'x');
  assert(rejected(grant));
}

static void ForegroundRpcCounters() {
  using BlobOp = kyte::protocol::MetaIoWire::Op;
  using CatalogOp = kyte::protocol::MetaCatalogWire::Op;
  ForegroundRpcMetrics metrics;
  metrics.Record(CatalogOp::Create, KYTESTORE_OK, KYTESTORE_OK, 11);
  metrics.Record(CatalogOp::Create, KYTESTORE_BUSY, KYTESTORE_CONFLICT, 13);
  metrics.Record(CatalogOp::Lookup, KYTESTORE_CONFLICT, KYTESTORE_OK, 5);
  metrics.Record(BlobOp::OpenWrite, KYTESTORE_BUSY, KYTESTORE_OK, 3);
  metrics.Record(BlobOp::CloseHandle, KYTESTORE_DEADLINE_EXCEEDED, KYTESTORE_OK, 7);
  metrics.Record(BlobOp::MaintenanceMetrics, KYTESTORE_OK, KYTESTORE_OK, 500);
  const auto totals = metrics.Totals();
  assert(totals.requests == 5 && totals.failures == 4 && totals.conflicts == 1 && totals.elapsed_us == 39);
  kyte::protocol::OpenMetricsCounters out;
  metrics.Metrics(out);
  const auto text = out.Finish();
  assert(text.find("create_blob\",outcome=\"busy_conflict\"} 1\n") != std::string::npos);
  assert(text.find("lookup_blob\",outcome=\"error\"} 1\n") != std::string::npos);
  assert(text.find("open_write\",outcome=\"busy\"} 1\n") != std::string::npos);
  assert(text.find("close_handle\",outcome=\"timeout\"} 1\n") != std::string::npos);
  assert(text.find("rpc_processing_microseconds_total{operation=\"create_blob\"} 24\n") != std::string::npos);
  assert(text.find("maintenance_metrics") == std::string::npos && text.ends_with("# EOF\n"));
}

int Entry(int, char**) {
  ForegroundRpcCounters();
  GrantWireLimits();
  using Wire = kyte::protocol::MetaIoWire;
  const ReplicaRevisions expected{7, 42, 3, 1, 0, 4};
  RowWriter body;
  body(expected);
  Wire::Header header{Wire::Op::RepairTopology, expected.namespace_id, 1000};
  kyte::protocol::ControlFrame::Frame frame;
  Wire::Encode(header, body.data, frame);
  assert(Wire::Decode(frame, header) && header.size == body.data.size());
  ReplicaRevisions decoded;
  RowReader reader(body.data);
  reader(decoded);
  assert(reader.bytes.empty() && decoded == expected);
  std::copy_n("KBI17", 5, frame.begin());
  assert(!Wire::Matches(frame));  // An older SDK could send an unconditional detached Truncate.
  const TailCutAuthority authority = TailCutGuard{23, 7, 513};
  body.data.clear();
  body(authority);
  TailCutAuthority decoded_authority;
  RowReader guard_reader(body.data);
  guard_reader(decoded_authority);
  const auto& guard = std::get<TailCutGuard>(decoded_authority);
  assert(guard_reader.bytes.empty() && guard.map_version == 23 && guard.writer_epoch == 7 &&
         guard.published_end == 513);
  assert(!Wire::Mutation(Wire::Op::GetTailCutGuard));

  const std::string longest(KYTESTORE_BLOB_NAME_MAX_BYTES, static_cast<char>(0xff));
  BlobCreateOptions options{1, ReplicaType::Replica, longest};
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_OK);
  for (unsigned count = 1; count <= ReadMapInfo::kMaxSlots; ++count) {
    options.replica_count = count;
    assert(BlobValidation::ValidateCreate(options) == KYTESTORE_OK);
  }
  for (uint16_t count : {uint16_t(ReadMapInfo::kMaxSlots + 1), uint16_t(UINT16_MAX)}) {
    options.replica_count = count;
    assert(BlobValidation::ValidateCreate(options) == KYTESTORE_INVALID_ARGUMENT);
  }
  options.replica_count = 1;
  options.blob_name = "a/\t\nb ";
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_OK);
  options.capacity_bytes = 0;
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_INVALID_ARGUMENT);
  options.capacity_bytes = BlobCreateOptions::kMaxCapacityBytes;
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_OK);
  ++options.capacity_bytes;
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_OUT_OF_RANGE);
  options.capacity_bytes = 1;
  options.replica_count = 0;
  options.replica_type = ReplicaType::EcUaw;
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_OK);
  assert(BlobValidation::ValidateCreate(options, false) == KYTESTORE_UNSUPPORTED);
  options.ec = {4, 2, 262144};
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_OK);
  options.ec.stripe_size_bytes++;
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_INVALID_ARGUMENT);
  options.ec = {0, 3, 0};
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_INVALID_ARGUMENT);
  options.ec = {};
  options.replica_type = ReplicaType::EcAw;
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_OK);
  for (auto type : {ReplicaType::EcAw, ReplicaType::EcUaw}) {
    options.replica_type = type;
    options.replica_count = 1;
    assert(BlobValidation::ValidateCreate(options) == KYTESTORE_INVALID_ARGUMENT);
    options.replica_count = 0;
    for (auto dims : {EcLayout{3, 1, 0}, EcLayout{5, 3, 15000}, EcLayout{2, 2, 4096}}) {
      options.ec = dims;
      assert(BlobValidation::ValidateCreate(options) == KYTESTORE_OK);
    }
    for (auto dims : {EcLayout{1, 8, 0}, EcLayout{3, 4, 0}, EcLayout{64, 1, 0}, EcLayout{4, 0, 0}}) {
      options.ec = dims;
      assert(BlobValidation::ValidateCreate(options) == KYTESTORE_INVALID_ARGUMENT);
    }
  }
  options.ec = {48, 16, 0};
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_INVALID_ARGUMENT);
  options.replica_type = ReplicaType::EcAw;
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_OK);
  options.ec = {};
  options.replica_type = static_cast<ReplicaType>(UINT16_MAX);
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_INVALID_ARGUMENT);
  options.replica_type = ReplicaType::Replica;
  options.blob_name = std::string_view("a\0b", 3);
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_INVALID_ARGUMENT);
  const std::string oversized = longest + 'a';
  options.blob_name = oversized;
  assert(BlobValidation::ValidateCreate(options) == KYTESTORE_INVALID_ARGUMENT);
  const kytestore_blob_create_options_t invalid_c{1, KYTESTORE_REPLICA, {nullptr, 1}};
  assert(BlobValidation::ValidateCreate(invalid_c) == KYTESTORE_INVALID_ARGUMENT);

  // A missing or pending operation cannot be mistaken for a successful empty result.
  OperationState operation;
  assert(std::holds_alternative<OperationNotRecorded>(operation));
  operation = Pending{1000};
  assert(std::get<Pending>(operation).retry_after_us == 1000);
  operation = CompletedOperation{Status{}, BlobId{7, 9}};
  assert(std::get<BlobId>(std::get<CompletedOperation>(operation).value).low == 9);
  operation = CompletedOperation{Status{KYTESTORE_ALREADY_EXISTS, {}}, {}};
  assert(std::get<CompletedOperation>(operation).status.code == KYTESTORE_ALREADY_EXISTS);
  return 0;
}
}  // namespace kytestore::tests::metaserver_api
