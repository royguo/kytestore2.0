#include "sdk/core/blob_recovery_read_planner.h"

#include <cassert>

#include "protocol/read_sources.h"
#include "protocol/uaw_redo.h"
#include "sdk/core/blob_replica_read.h"

namespace kytestore::tests::blob_recovery_read_planner {
using kyte::meta::ReadSlice;
using kyte::protocol::ReadSources;
using Planner = blob::BlobRecoveryReadPlanner;
using Mode = Planner::Mode;
using Action = Planner::Action;
static constexpr size_t kKiB = 1024;

static void CheckReplicaFailures() {
  using blob::ReplicaReadErrors;
  // Exactly one bad copy and two unreachable ones. Physical order is an affinity decision.
  for (size_t bad : {0, 1, 2}) {
    ReplicaReadErrors errors;
    Status last;
    for (size_t i = 0; i != 3; ++i) {
      last = {i == bad ? KYTESTORE_CRC_FAILED : KYTESTORE_IO_TIMEOUT};
      errors.Observe(last.code);
    }
    auto mixed = errors.Finish(last);
    assert(mixed.code == KYTESTORE_UNAVAILABLE && mixed.cause_code == KYTESTORE_IO_TIMEOUT);
  }
  for (auto hard : {KYTESTORE_CHUNK_DELETED, KYTESTORE_CHUNK_BROKEN, KYTESTORE_INVALID_PAGE, KYTESTORE_CORRUPTION,
                    KYTESTORE_READ_PAST_END, KYTESTORE_NOT_FOUND, KYTESTORE_CRC_FAILED}) {
    ReplicaReadErrors errors;
    errors.Observe(hard);
    assert(errors.Finish({hard}).code == hard);
    errors.Observe(hard, true);  // The cooling copy never answered this request.
    auto skipped = errors.Finish({hard});
    assert(skipped.code == KYTESTORE_UNAVAILABLE && skipped.cause_code == KYTESTORE_UNAVAILABLE);
    assert(!ReplicaReadErrors::RefreshCause(KYTESTORE_UNAVAILABLE, KYTESTORE_OK, hard));
    assert(ReplicaReadErrors::RefreshCause(hard, KYTESTORE_OK, KYTESTORE_IO_TIMEOUT) == KYTESTORE_IO_TIMEOUT);
  }
  ReplicaReadErrors stalled;
  stalled.Observe(KYTESTORE_IO_TIMEOUT);
  stalled.Observe(KYTESTORE_IO_TIMEOUT);
  assert(stalled.Finish({KYTESTORE_IO_TIMEOUT}).code == KYTESTORE_IO_TIMEOUT);
  ReplicaReadErrors cold;
  cold.Observe(KYTESTORE_CRC_FAILED, true);
  assert(cold.Finish({KYTESTORE_CRC_FAILED}).code == KYTESTORE_UNAVAILABLE);
  assert(!cold.Finish({KYTESTORE_UNAVAILABLE, {}, KYTESTORE_CRC_FAILED}).cause_code);
  cold.Observe(KYTESTORE_CRC_FAILED);
  cold.Observe(KYTESTORE_DEADLINE_EXCEEDED);
  auto pending = cold.Finish({KYTESTORE_DEADLINE_EXCEEDED});
  assert(pending.code == KYTESTORE_UNAVAILABLE && pending.cause_code == KYTESTORE_DEADLINE_EXCEEDED);
}

static void CheckReplicaAndFormal() {
  Planner::Plan plan;
  ReadSlice slice;
  slice.offset = 57;
  slice.length = 4096;
  slice.eligible_slots = ReadSources::Bit(0) | ReadSources::Bit(63);
  assert(Planner::Classify(ReplicaType::Replica, slice, 57) == Mode::Replica);
  // The affinity-selected primary can be slot 63. Slot zero must remain a searchable copy in that case.
  assert(Planner::Build(ReplicaType::Replica, {}, slice, 57, ~ReadSources::Bit(63), UINT64_MAX, plan).ok());
  const auto copy = plan.Range(0);
  assert(plan.candidates == 1 && plan.local_rows == 0 && plan.Required() == 1 && !copy.redo &&
         copy.offset == slice.offset && copy.length == slice.length);
  assert(Planner::Next(plan, {1, 1}, 8, true, false).action == Action::Wait);
  assert(Planner::Build(ReplicaType::Replica, {}, slice, 57, 0, 0, plan).code == KYTESTORE_UNAVAILABLE);

  constexpr EcLayout ec{4, 2, 256 * kKiB};
  slice.slot = 1;
  slice.eligible_slots = ~ReadSources::Bit(3);
  slice.tail.emplace().parity_prefix = ec.stripe_size_bytes;
  for (auto type : {ReplicaType::EcAw, ReplicaType::EcUaw}) {
    const auto mode = Planner::Classify(type, slice, 64 * kKiB + 57);
    assert(mode == Mode::FormalEc);
    const auto verified = ReadSources::Mask(2) | ReadSources::Bit(3) | ReadSources::Bit(5);
    assert(Planner::Build(type, ec, slice, 64 * kKiB + 57, UINT64_MAX, verified, plan).ok());
    assert(plan.Required() == 4 && plan.local_rows == 1 && !plan.tail);
    assert(plan.candidates == (ReadSources::Bit(2) | ReadSources::Bit(4) | ReadSources::Bit(5)));
    const auto parity = plan.Range(4);
    assert(parity.row == 4 && parity.slot == 4 && parity.offset == 57 && parity.length == 4096 && !parity.redo);
    assert(Planner::Build(type, ec, slice, 64 * kKiB + 57, ReadSources::Bit(4), verified, plan).code ==
           KYTESTORE_UNAVAILABLE);
  }
  slice.slot = 0;
  slice.eligible_slots = UINT64_MAX;
  assert(Planner::Build(ReplicaType::EcAw, {63, 1, 63 * 4096}, slice, 0, UINT64_MAX, 0, plan).ok());
  assert(plan.candidates == ~uint64_t{1} && plan.Range(63).row == 63);
  // The same geometry cannot fit the extra UAW redo slots even when the requested extent is in the formal prefix.
  assert(Planner::Build(ReplicaType::EcUaw, {63, 1, 63 * 4096}, slice, 0, UINT64_MAX, 0, plan).code ==
         KYTESTORE_CORRUPTION);
  assert(Planner::Build(ReplicaType::EcAw, {}, slice, 0, UINT64_MAX, 0, plan).code == KYTESTORE_CORRUPTION);
}

static void CheckTail() {
  constexpr EcLayout ec{4, 2, 256 * kKiB};
  constexpr size_t packet = ec.stripe_size_bytes / ec.data_units;
  ReadSlice slice;
  slice.length = 4096;
  auto& cut = slice.tail.emplace();
  cut.parity_prefix = 2 * ec.stripe_size_bytes;
  cut.protected_end = cut.parity_prefix + packet + 4096;
  cut.redo_start = 13 * kKiB;
  cut.redo_end = cut.redo_start + 2 * packet;
  slice.eligible_slots = ~ReadSources::Bit(7);
  assert(Planner::Classify(ReplicaType::EcUaw, slice, cut.parity_prefix - 1) == Mode::FormalEc);
  assert(Planner::Classify(ReplicaType::EcUaw, slice, cut.parity_prefix) == Mode::UawTail);
  Planner::Plan plan;
  // Missing D0. D1 has 4 KiB, D2 and D3 are implied zero. R0 can complete the quorum. R1 is isolated by MS.
  assert(Planner::Build(ReplicaType::EcUaw, ec, slice, cut.parity_prefix, UINT64_MAX, UINT64_MAX, plan).ok());
  assert(plan.tail == &cut && plan.local_rows == (ReadSources::Bit(2) | ReadSources::Bit(3)) &&
         plan.candidates == (ReadSources::Bit(1) | ReadSources::Bit(6)));
  const auto data = plan.Range(1), redo = plan.Range(6);
  assert(data.row == 1 && data.slot == 1 && !data.redo && data.offset == 2 * packet && data.length == 4096);
  assert(redo.row == 4 && redo.slot == 6 && redo.redo && redo.offset == cut.redo_start && redo.length == 2 * packet);
  assert(
      Planner::Build(ReplicaType::EcUaw, ec, slice, cut.parity_prefix, ~ReadSources::Bit(6), UINT64_MAX, plan).code ==
      KYTESTORE_UNAVAILABLE);
  assert(Planner::Build(ReplicaType::EcUaw, ec, slice, cut.protected_end - 1, UINT64_MAX, 0, plan).code ==
         KYTESTORE_CORRUPTION);
  cut.redo_end = cut.redo_start + kyte::protocol::UawRedo::WindowLimit(ec) + 1;
  assert(Planner::Build(ReplicaType::EcUaw, ec, slice, cut.parity_prefix, UINT64_MAX, 0, plan).code ==
         KYTESTORE_CORRUPTION);
  // At maximum UAW width the last physical slot must still map to the last independent parity equation.
  constexpr EcLayout wide{32, 16, 32 * 4096};
  cut.redo_end = cut.redo_start + 1024;
  cut.protected_end = cut.parity_prefix + 4096;
  slice.eligible_slots = ReadSources::Bit(63);
  assert(Planner::Build(ReplicaType::EcUaw, wide, slice, cut.parity_prefix, UINT64_MAX, 0, plan).ok());
  assert(plan.candidates == ReadSources::Bit(63) && plan.Range(63).row == 47);
}

static void CheckDispatch() {
  Planner::Plan plan;
  plan.mode = Mode::UawTail;
  plan.ec = {4, 2, 256 * kKiB};
  plan.candidates = ReadSources::Mask(4);
  // Two implied rows, two donors needed. An early wake cannot start a spare; expiration of the timer can.
  auto wave = Planner::Next(plan, {UINT64_MAX, 0, 2}, 3, false, false);
  assert(wave.action == Action::Issue && wave.choices == plan.candidates);
  wave = Planner::Next(plan, {0b1110, 1, 2}, 3, false, false);
  assert(wave.action == Action::Issue && wave.choices == 0b1110);
  assert(Planner::Next(plan, {0b1100, 2, 2}, 3, false, false).action == Action::WaitForSpare);
  assert(Planner::Next(plan, {0b1100, 2, 2}, 3, true, false).action == Action::Issue);
  assert(Planner::Next(plan, {0b1000, 3, 2}, 3, true, false).action == Action::Wait);
  assert(Planner::Next(plan, {0, 1, 3}, 3, false, false).action == Action::Wait);
  assert(Planner::Next(plan, {0, 0, 3}, 3, false, false).action == Action::Exhausted);
  assert(Planner::Next(plan, {1, 1, 4}, 3, false, false).action == Action::UseVerified);
  // A rejected quorum cannot be tried twice. A pending spare or one new read can supply the next combination.
  assert(Planner::Next(plan, {1, 0, 4, 4}, 3, false, false).action == Action::Issue);
  assert(Planner::Next(plan, {0, 1, 4, 4}, 3, false, false).action == Action::Wait);
  assert(Planner::Next(plan, {0, 0, 4, 4}, 3, false, false).action == Action::Exhausted);
  assert(Planner::Next(plan, {0, 0, 5, 4}, 3, false, false).action == Action::UseVerified);
  assert(Planner::Next(plan, {1, 0, 4, 4}, 3, true, true).action == Action::Expired);
  assert(Planner::Next(plan, {0, 0, 5, 4}, 3, false, true).action == Action::Expired);
}

int Entry(int, char**) {
  CheckReplicaFailures();
  CheckReplicaAndFormal();
  CheckTail();
  CheckDispatch();
  return 0;
}
}  // namespace kytestore::tests::blob_recovery_read_planner
