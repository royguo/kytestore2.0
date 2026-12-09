#include <cassert>
#include <future>
#include <thread>

#include "../../tools/bench_tool/metastore_create_batch.h"
#include "../../tools/bench_tool/metastore_create_snapshot.h"
#include "metaserver/row_codec.h"
#include "metastore/fdb/group_parts.h"

namespace kytestore::tests::metastore_benchmark_models {
using namespace kyte::meta;
using kyte::metastore::fdb::GroupParts;
using namespace kytestore::benchmarks::metaserver;
static void EvidenceRoundTrip() {
  GroupRecord g;
  g.chunk.plan.key.chunk_id = 11;
  g.chunk.seal_revision = 4;
  g.last_decision_revision = 6;
  g.source_revision = 6;
  g.durable = {true, false, true};
  const auto key = RowCodec::Key({Table::Group, 11});
  const auto first = GroupParts::Encode(7, key, g);
  g.durable[1] = true;
  g.source_revision = g.NextDecision();
  auto second = GroupParts::Encode(7, key, g);
  assert(first.body == second.body && first.evidence != second.evidence);
  assert(RowCodec::Encode(7, key, second.Decode(7, key)) == RowCodec::Encode(7, key, g));
  const auto invalid = [&](const GroupParts& parts) {
    try {
      parts.Decode(7, key);
    } catch (const StoreFailure& e) {
      return e.status.code == KYTESTORE_CORRUPTION;
    }
    return false;
  };
  assert(invalid({first.body, {}}));
  second.evidence.back() ^= 1;
  assert(invalid(second));
  auto foreign = GroupParts::Encode(7, RowCodec::Key({Table::Group, 12}), g);
  assert(invalid({first.body, foreign.evidence}));
}

static void BatchDeadlines() {
  FdbCreateBatch queue;
  BlobCreateRows rows;
  std::promise<void> admitted, release;
  auto active = std::thread([&] {
    auto s = queue.Create({7, 5000000}, rows, [&](auto batch) {
      admitted.set_value();
      release.get_future().wait();
      assert(batch.size() == 1);
      batch.front()->result = Status{};
    });
    assert(s && s->ok());
  });
  admitted.get_future().wait();
  auto timed_out = queue.Create({7, 1000}, rows, [](auto) { assert(false); });
  assert(timed_out && timed_out->code == KYTESTORE_DEADLINE_EXCEEDED);
  release.set_value();
  active.join();
  auto unknown = queue.Create({7, 1000000}, rows, [](auto) { throw std::runtime_error("lost reply"); });
  assert(unknown && unknown->code == KYTESTORE_OUTCOME_UNKNOWN);
  auto collision = queue.Create({7, 1000000}, rows, [](auto batch) { batch.front()->result.reset(); });
  assert(!collision);
}

static void SnapshotBoundaries() {
  const auto now = FdbCreateSnapshot::Clock::now();
  const auto name = RowCodec::Key({Table::Name, 0, 0, "held"});
  const auto op = RowCodec::Key({Table::Operation, 0, 11, "7"});
  FdbCreateSnapshot partial(now);
  assert(partial.Add(name, FdbCreateSnapshot::kMaxScanBytes));
  assert(!partial.Add(op, 1));
  partial.Finish(42);
  assert(!partial.AbsentAt("new", "other"));
  FdbCreateSnapshot snapshot(now);
  assert(snapshot.Add(name, 50) && snapshot.Add(op, 80));
  assert(!snapshot.AbsentAt("new", "other"));
  snapshot.Finish(42);
  assert(!snapshot.Add("another", 7));
  assert(!snapshot.AbsentAt(name, "other") && !snapshot.AbsentAt("new", op));
  assert(snapshot.AbsentAt("new", "other") == 42);
  assert(snapshot.Current(now) && !snapshot.Current(now + std::chrono::seconds(3)));
  FdbCreateSnapshot empty(now);
  empty.Finish(17);
  assert(empty.AbsentAt(name, op) == 17);
  FdbCreateSnapshot many(now);
  for (size_t i = 0; i < FdbCreateSnapshot::kMaxKeys; ++i) assert(many.Add(name, 1));
  assert(!many.Add(op, 1));
  many.Finish(42);
  assert(!many.AbsentAt("new", "other"));
}

int Entry(int, char**) {
  EvidenceRoundTrip();
  BatchDeadlines();
  SnapshotBoundaries();
  return 0;
}
}  // namespace kytestore::tests::metastore_benchmark_models
