#pragma once

#include <cstdint>

namespace kytestore::benchmarks {
// Group events use (group ID, logical offset), physical events use (unit Chunk ID, unit offset).
// Issue links the two. Queue events carry the process-local dispatcher identity, active disk
// lanes, occupied SDK permits and pending disk requests. PermitOut only reads the atomic permit count.
enum class AppendProbeStage : uint32_t {
  Encode,     // Group starts preparing parity and fragment descriptors.
  Fanout,     // Group starts scheduling the unit jobs.
  Issue,      // Unit enters its client. Arguments carry group ID, group offset, slot and bytes.
  Returned,   // Unit returned to the SDK. Argument 0 is the status.
  Joined,     // All jobs have returned. Arguments carry status and touched unit count.
  Queued,     // Unit entered its target queue.
  PermitIn,   // An idle lane is attempting to acquire a global permit.
  PermitOut,  // The attempt returned. The original queue head may have changed.
  Selected,   // A group claimed a lane. Occupancy is sampled after the claim.
  Released,   // A group released its lane. Occupancy is sampled after release.
  Sending,    // Frame preparation is complete and the socket send is about to begin.
  Sent,       // The local TCP stream has accepted all request bytes.
  Header,     // The complete RPC response header is available.
};

#ifdef KYTE_TRACE_APPEND_DISPATCH
// Only the explicitly instrumented benchmark executable supplies a sink.
extern "C" __attribute__((weak, visibility("default"))) void kyte_bench_append_event(AppendProbeStage stage,
                                                                                     uint64_t id, uint64_t offset,
                                                                                     uint64_t a, uint64_t b, uint64_t c,
                                                                                     uint64_t d) noexcept;
#define KYTE_APPEND_PROBE(condition, stage, ...)                                                                       \
  do {                                                                                                                 \
    if (::kytestore::benchmarks::kyte_bench_append_event && (condition))                                               \
      ::kytestore::benchmarks::kyte_bench_append_event(::kytestore::benchmarks::AppendProbeStage::stage, __VA_ARGS__); \
  } while (false)
#else
#define KYTE_APPEND_PROBE(...) ((void)0)
#endif
}  // namespace kytestore::benchmarks
