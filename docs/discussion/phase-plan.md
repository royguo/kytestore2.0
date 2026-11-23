# Staged implementation plan

## Phase 1 — foundation completed

C++20 source organization, independent RootServer/MetaServer/ChunkServer/SDK targets,
shared status/config/lifecycle, bad-config and lifecycle tests. Preserve prior
experiments in isolation. No production data format, FDB schema, RPC or IO backend
is selected here.

## Phase 2 — original decision gate

Evaluate RPC, IO and thread models before building the data path. Compare Photon
and viable alternatives using exact versions and actual platform capabilities.
Acceptance requires same owning OS thread across coroutine request processing,
submit/reap and response, including error and cancellation paths. RDMA must be
validated on appropriate hardware, not inferred from TCP benchmark results.
FoundationDB callbacks must not silently migrate user request continuations.

Photon TCP/native-AIO is now the runnable single-node path; see
[the Chunk model](chunk-model.md) for implementation and limits.
The gate above is retained as the original evaluation requirement, not a claim
that RDMA or distributed IO has been completed.

## Required allocation constraint

Candidates should be obtained in batches and held in a local pool so foreground IO
need not wait synchronously for FoundationDB per request. The original phase-1 SDK skeleton modeled pool capacity and refill batch.
The published single-node Chunk SDK has no candidate pool. Distributed allocation
belongs to the future Blob layer. Phase 2/3 must specify pool-exhaustion behavior, stale candidates,
epoch/fencing, lease expiration, duplicate ownership, refill backpressure and crash
recovery. A cache hit does not eliminate the need for a safe durable commit protocol.
Do not lock the interface into a per-IO FoundationDB round trip.

## Later gates (not phase-1 completion claims)

1. FDB Root/Meta schema and ownership, fenced batch candidate allocation, recovery.
2. One ChunkServer process/port per disk, with explicit IO and lifecycle guarantees;
   separate journal and distributed repair design before durable service guarantees.
3. Per-extent protection metadata and production-tested foreground EC/replication.
4. C++ SDK with real network placement and read/write/commit protocols.
5. Automatic repair on surviving nodes, limits, stale-generation rejection and GC.
6. Fault injection, power/crash recovery and distributed performance qualification.

The current user API is append-only, with physical tail-page overwrite and a
clean-tail LRU. There is no per-Chunk sidecar or durability barrier on the current
single-node hot path. Existing experimental COW code is not an approved production choice. Existing code and tests remain evidence, not a finished
RPC, IO, metadata or distributed-consistency implementation.
