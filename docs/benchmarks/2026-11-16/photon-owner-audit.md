# Photon request ownership audit

## Purpose and scope

RTC means the server's request processing, local IO submission, completion reaping,
and resumed request stay on one OS owner thread. It does **not** mean zero OS
scheduling switches or zero cooperative Photon coroutine switches.

`kyte_photon_owner_audit` is a correctness-only diagnostic executable. It runs the
real TCP/native-AIO chain tests, including same-Chunk concurrent append conflicts,
CRC failure, truncated IO, connection lifecycle and timeout cases. GNU linker
wrappers intercept `io_submit`, `io_getevents`, `libaio_pread`, and `libaio_pwrite`.
They are never linked into production or benchmark executables.

For every accepted IOCB submission, the audit records owner TID, submitting Photon
fiber and user-data pointer. Every actual `io_getevents` completion must match a
pending IOCB on the same TID and preserve the request-fiber user data. Each
`libaio_pread/pwrite` return must execute on the original fiber and owner. Pending
IO must be empty at the end and submit/reap/return counts must match. The ordinary
chain's disk and RPC trace also checks TID; in this workload neither 4096-event
trace cap is reached.

This closes the gap between application pre/post-IO tracing and actual CQ
reaping. It validates this tested path and Photon build, not every future path,
configuration, or conceivable failure. In particular, SPDK and io_uring are not
covered. The kernel's own disk worker execution is outside the user-space RTC
contract.

## Observed run, 2026-11-16

Independent Release build, cloud environment, existing pinned Photon/libaio:

| Counter | Observation |
|---|---:|
| Owner TID | 10 (process-local value, changes between runs) |
| Accepted IO submissions | 378 |
| CQ completions | 378 |
| Returns on original request fiber | 378 |
| CQ completions on a distinct Photon polling fiber | 378 |
| Disk trace events | 756 |
| RPC trace events | 663 |
| Photon coroutine switches | 3151 |
| Owner OS voluntary scheduling switches | 24 |
| Owner OS involuntary scheduling switches | 2 |

All submissions, actual CQ reaping and request resumes remained on the owner TID.
CQ is processed by another **coroutine**, not another OS thread. OS switch counts
come from `getrusage(RUSAGE_THREAD)` and coroutine counts from Photon vCPU
`switch_count`. These are diagnostic workload totals, not per-request overhead or
performance results; instrumentation itself changes timing.

The independently built full Release CTest suite passed **9/9**, including this
new audit. Earlier core LocalKV checks also passed C++20 strict warnings and UBSan.
Re-run after changing IO wrappers, threading, scheduling, or request lifetime:

```sh
cmake --build BUILD_DIR --target kyte_photon_owner_audit
ctest --test-dir BUILD_DIR -R photon_owner_audit -V
ctest --test-dir BUILD_DIR --output-on-failure
```

The diagnostic target requires the matching `libaio.h`; CMake searches the system
and the `../include` directory relative to configured `LIBAIO_LIBRARY`.

## Tool limitations

`strace` exists but the cloud denies ptrace (`PTRACE_TRACEME: Operation not
permitted`). `perf` is not installed; `perf_event_paranoid` is 2. No kernel tracing
or cycle attribution was obtained. Do not claim these results prove zero blocking
inside native AIO's submission or filesystem paths.

## Candidate bottlenecks, not yet measured attribution

At the time of this audit:

- CRC32C is bit-at-a-time software on the owner. Hardware-assisted CRC with
  runtime capability detection and identical test vectors is a high-priority
  controlled comparison.
- Multi-page operations submit and await one page at a time. A 4096-byte logical
  IO usually spans two physical pages under the 4090-byte payload layout.
  Contiguous-page batching could reduce submissions and cooperative wakeups;
  preserve the layout and CRC semantics.
- The active per-Chunk lock table allocates and destroys a shared mutex and hash
  node for isolated requests. Stable per-record locks or a bounded reuse strategy
  could avoid that allocator work, with explicit lifetime handling.
- Photon mutex defaults to cooperative yield retries before queueing. A measured
  comparison with zero retries is useful for hot-Chunk contention; this is not
  OS mutex blocking or cross-thread migration.
- Checkpoint batch handoff wakes an OS worker and owner polls at 1ms. This is
  background coordination, not foreground request migration. A bounded pipelined
  queue could reduce artificial per-batch waits; measure disk contention and p99.
- Startup scan, create/open, and some filesystem metadata operations are
  synchronous. Existing-Chunk data IO has no per-append fsync or metadata sync,
  but Linux native AIO does not guarantee `io_submit` can never block internally.
- Directory expansion, memory allocations, checksum work, and large loops consume
  owner CPU even without blocking. Event-loop lag is a useful next metric.

Benchmark these one at a time with the same workload and without simultaneous
builds/tests. Re-run the ownership audit after each change. None of the candidate
items above is an experimentally established dominant bottleneck yet.

## Follow-up: CRC dispatch review

After replacing bit-at-a-time CRC with a constexpr byte table plus runtime-gated
x86 SSE4.2, the independent Release suite passed **11/11**, including the actual
CQ owner audit. Both the normal-dispatch and forced-portable CRC tests now start
with eight OS threads synchronized at a barrier before the first CRC/feature call.
They verify concurrent first-use initialization, known vectors, arbitrary finalized
seeds, streaming extension, unaligned inputs, and comparison against the original
bitwise reference.

SSE4.2 is confined to a function target attribute, not a global compiler ISA flag.
The dispatcher checks CPU support before calling it; other architectures and
unsupported compilers use the portable table. `memcpy` loads avoid alignment and
aliasing violations. The checkpoint rolling-CRC adapter preserves the original
unfinalized internal state by complementing at the Extend API boundary. C++ local
static initialization serializes first selection without a per-call OS mutex.
Actual non-x86 execution has not been tested; forced-portable testing is not an ARM
build. The performance effect is reported separately by the controlled benchmark.

## Follow-up: concurrent readers during append

The independent Release suite passed **12/12** after read-side snapshots were
introduced, including the actual CQ audit. Server reads no longer acquire the
per-Chunk writer mutex; creates/appends remain serialized by that mutex.

The concurrency review checked these owner-thread invariants:

- A read captures published length and, if its range touches the mutable tail,
  copies that tail before yielding on any historical full-page IO.
- Before physical tail overwrite, a writer retains the old published page in
  `pending_tails_`. New readers use it without waiting for the writer. Outstanding
  tail disk reads must drain before the writer overwrites that page; only the
  writer waits. Readers arriving while the writer loads its old tail can perform
  their own tail reads rather than acquire a writer lock.
- Until all append IO completes, reads remain bounded by the old published
  length. Publication of new length, tail-cache update and pending-tail removal
  contain no cooperative yield, so readers cannot mix old length with new tail.
- On a failed read/write, fencing takes the latest directory state instead of
  regressing to a reader's old length. In-flight reads check fencing after IO and
  before success; in-flight writes cannot publish success after another read has
  fenced the Chunk. A read already logically completed before a later fence is
  not retroactively revoked, including while its network response is being sent.
- Tail-cache and LRU references do not survive IO yield. Readers hold local Page
  copies; active tail reads and pending writer-tail entries use scope guards.
  Writer mutex handles remain owned across yields and are reclaimed only after
  the final operation releases them.

Deterministic gated-IO tests cover a writer paused after replacing the disk tail,
pre-existing tail readers, reader progress while a writer loads its tail, copying
tail before a full-page read yield, read-error fencing during a write, a failed
write invalidating a pending reader, preserving new length when an older reader
fails, and 16 concurrent same-Chunk RPC readers. Multi-page append and empty/full
tail cases also remain covered by the local and real-file chain tests.

These are correctness and interleaving tests, not a latency guarantee. Blocking
inside filesystem calls can still prevent the owner from scheduling anyone; see
[submission latency investigation](aio-submit-investigation.md). They do not test
all allocation failures or provide durable ACK/automatic reconciliation semantics.
