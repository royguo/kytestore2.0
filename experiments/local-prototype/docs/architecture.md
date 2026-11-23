# Proposed architecture and acceptance gates

Status: initial proposal accompanying the local persistence milestone. Not a claim
that the interfaces or algorithms are finalized or deployed.

## Separation

- RootServer: FoundationDB-backed topology, node/disk identity, failure domains,
  membership epochs and repair ownership. Do not put heartbeat payloads on the
  foreground IO path.
- MetaServer: FoundationDB-backed logical chunk capacity, committed generations,
  extent maps, per-extent protection and placement, pending write intents, fencing
  and repair leases. FoundationDB is the backing transactional service, not the
  data-plane daemon. A production plan must avoid an FDB transaction per 4KiB IO.
- ChunkServer: separately built multi-disk engine, immutable fragment persistence,
  checksums, disk scheduling and repair execution. No inode, key, S3 namespace,
  bucket, or object generation knowledge.
- C++ SDK: logical chunk offsets, per-write EC(k,m) or replication policy. Physical
  fragment placement and reconstruction remain hidden from protocol users.

Same-process deployment is permitted; target dependencies must remain one-way.
No S3 or FS interface is added to this milestone.

## SSD write decision

Propose logically random 4KiB-aligned overwrites, physically immutable new extents,
then atomic version-map publication. Do not perform in-place EC parity updates in
version one: partial failures create a write hole. Tail-overwrite is not an exception
to generation checking and atomic publication. Old extents require reclamation, so
this approach does not pretend to eliminate GC. Evaluate metadata overhead and
write amplification before finalizing chunk layout; a per-fragment file is only a
local test vehicle, not the proposed production on-disk organization.

Chunk capacity is independent from IO/stripe size, with uint64 offsets allowing
GiB-sized chunks. One write policy is persisted on each extent, not on an entire
chunk; readers and repair must never infer policy from current defaults. Full range
replacement, overlapping writes and partial old extents require an atomic interval
map update. Initially expose version/CAS conflicts rather than silently lose writes.

For 4KiB fragment pages, RS(8,3) on a 4KiB input occupies 11 * 4KiB = 44KiB;
RS(4,2) on a 16KiB input occupies 24KiB; triple replication occupies 12KiB on a
4KiB input. These are layout arithmetic, not measured performance. SDK caller can
choose policy explicitly; no silent conversion to replication. EC legality, supported
codec versions and alignment must be validated before any IO occurs.

## Commit, fencing and repair requirements

1. Obtain a placement/generation/epoch-fenced write intent and stable request ID.
2. Encode new data and durably persist fragments under a unique write ID.
3. Confirm the requested fault budget: k durable shards alone reconstruct data but
   do not preserve the requested m additional failures. Initially require all k+m
   acknowledgments for full EC protection, with any relaxed mode explicit.
4. Atomically publish extent map and durable idempotency result. Ambiguous timeout
   must query the request result, not assume failure or blindly duplicate writes.
5. Retain old extents until readers/recovery no longer need them. Later GC needs
   both committed reference checking and reconciliation of uncommitted intents.

ChunkServers execute repair in background with bounded IO/network budgets. A dead
server cannot repair itself: Root/Meta must assign a surviving target with a fenced
lease. Reconstruct from verified same-generation shards, persist replacement, then
CAS the mapping. Epoch changes, concurrent overwrite, lease expiry and stale repair
must not resurrect older data. Separate metadata service availability from shard
availability and requested fault-domain tolerance.

## Runtime evaluation gate

Evaluate PhotonLibOS against alternative RPC runtimes before choosing. The invariant
is user-space request processing stays on one owning OS thread, including IO submit
and completion reaping, with cooperative yielding; it is not a promise that NIC or
kernel work occurs on that thread. Each owner needs its own polling/submission
resources; FDB callbacks must enqueue a wakeup to the owner, not execute request
continuations arbitrarily. RDMA capability must be proven in the selected version
and tested on actual hardware. TCP fallback must not silently be called RDMA.

## Next acceptance gates

1. Linux isolated local-store target: direct/asynchronous IO, CRC32C, disk-full,
   short IO, corrupt/truncated header, process crash and reboot recovery tests.
2. Reference EC codec now reconstructs every k-subset for (2,1)/(4,2)/(8,3) in
   unit tests; remaining work is SIMD/ISA-L production integration, persisted codec
   metadata, independent test vectors, actual distributed shards and
   exhaustive recoverable erasure sets on further geometries and
   representative RS(4,2)/(8,3), corruption localization and padding tests.
3. FDB-backed Root/Meta with epoch/fencing, transaction retries, idempotency and
   version-map recovery; no in-memory mock counted as completed integration.
4. Same-thread coroutine TCP RPC plus thread-ID instrumentation across suspension,
   submit, reap, response and failure paths. Then actual RDMA integration and tests.
5. SDK multi-node replicated and EC writes, overlapping overwrite/CAS, read repair,
   killed writer/reader/server, restart, topology change and concurrent repair.
6. Production layout and performance tests: 4KiB through MiB IO, chunk capacities
   tens of MiB through GiB, latency distribution, CPU, SSD/network amplification,
   metadata volume and rebuild impact. No throughput claims until measured.

## Review fixes

Disk directory creation now synchronizes each new directory and its parent. This
is a syscall-ordering fix, not power-cut verification. Fragment headers bind the
exact disk ID and fragment ID; whole-file substitution under another ID is rejected.
Distributed metadata adds node ID, shard index, checksum algorithm/value, placement
epoch and codec/version; these remain in-memory contracts, not a persisted wire ABI.
