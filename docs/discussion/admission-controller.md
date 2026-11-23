# ChunkServer request admission

The standalone `kyte_admission` library does not depend on Photon, RPC, storage,
threads, system clocks or external libraries. A service owns one controller on its
Photon owner. It provides monotonic microseconds and stable-address tickets.
Admission and completion do not allocate, lock, block, yield or change threads.
The caller must complete every accepted ticket exactly once, including errors;
a timeout must not release resources while the underlying operation still runs.

## Configuration and scope

| Field | Default | Meaning |
|---|---:|---|
| max_qps | 200,000 | accepted RPCs per rolling second, shared by SDK and internal requests on this owner |
| max_inflight | 4,096 in the controller | hard reservation count, bounded by the standalone server's connection budget |
| max_inflight_bytes | 256 MiB | hard reservation budget shared by in-flight requests |
| sample_window_us | 10,000,000 | observation window for successful RPC latency |

The fixed QPS limit controls request rate. Independently, the server reserves a
request slot and the estimated bytes for the lifetime of each accepted RPC.
Exhausting a temporary budget returns `Busy`. A single request that exceeds
the entire byte budget returns `RequestTooLarge`. A QPS refusal returns
`Busy` with the message `server QPS limit reached`. Rejected requests consume
no QPS credit and perform no Chunk operation.

Mean, variance, histogram P99, P99/mean and the age of the oldest request are
diagnostics. A slow or failed request occupies its own reservation until completion.
Other Chunks can read and append whenever QPS credit and hard budgets are available.
Failed and neutral outcomes have separate counters. Successful completions feed
ten rotating latency subwindows.

### Hard QPS proof and hot updates

For rates >1,000/s the token bucket has burst B=max(1,Q/1000) and refill R=Q-B.
For any one-second interval, admissions are bounded by B+R=Q. Thus it retains a
small burst without the usual Q+B overshoot. Default sustainable refill is
199,800/s (0.1% conservative loss), with 200 initial burst tokens. For <=1,000/s,
admissions are additionally paced at ceil(1,000,000/Q) microseconds; any half-open
rolling one-second interval then contains at most Q requests. Tests include
cross-window boundaries and 1/3/1000/1001/200000 QPS. These limits count accepted
requests, not all received traffic, and assume monotonic timestamps.

Validation and owner-local update are atomic without yields. Reducing a rate
pauses new admission for one second to drain the prior rate history; previously
accepted requests cannot be retroactively made compliant with the lower limit.
Increasing or repeating configuration does not replenish tokens. Lowering memory
or count limits leaves existing reservations intact and blocks further work until
usage falls. Window-size changes clear only the statistical history, not active
tickets, counters, or rate credit. Parameters are process-wide only if there is
one owner; independent controllers are not automatically a global shared quota.

## Build and standalone evaluation

```
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target kytestore_ut kyte_admission_bench
./build/kytestore_ut --filter admission
./build/kyte_admission_bench
```

Tests cover the rolling rate ceiling, hot updates, exact hard budgets, ticket
lifetime and slow writes alongside reads and appends to another Chunk. The
current simulation compares unlimited arrivals, 64 outstanding requests and a
12,000 QPS limit with the default hard budgets under the same offered load.

### Historical adaptive-controller result from 2026-11-16

The following measurements were collected before the switch to fixed QPS.

Open arrival simulation: 20,000 requests/s for 30 seconds, 16 parallel service
slots; individual service cost is 1 ms for 0–10 s, 4 ms for 10–20 s, then 1 ms.
The first phase itself exceeds its 16,000/s capacity. Results include drain after
arrival stops. This is an intentionally overloaded deterministic queue model,
**not actual Photon, SSD, CPU contention, memory-pressure, or SDK performance**.

| Mode | Accepted | Rejected | Mean | P99 | Peak outstanding |
|---|---:|---:|---:|---:|---:|
| Unlimited | 600,000 | 0 | 22.50 s | 44.926 s | 330,016 |
| Fixed 64 in-flight | 359,904 | 240,096 | 5.334 ms | 16.000 ms | 64 |
| Adaptive | 360,025 | 239,975 | 4.627 ms | 24.100 ms | 98 |

Five reductions and 22 increases occurred. The mean meets the 10-ms target in
aggregate, but P99 still spikes during the capacity change. This proves neither
an SLO guarantee nor maximal throughput. Fixed-64 actually has a better P99
than this adaptive policy in this model, while adaptive has a lower mean and
almost identical throughput. Its growth before the slowdown allows 98 outstanding
requests and worsens the transient tail. Further parameter/model evaluation is
needed; this is not evidence that adaptive always beats a well-chosen fixed cap.
Next compare more fixed settings and real interfering-process workloads.

Three pure-module 5M-iteration admit+complete runs measured 24.62/17.75/17.78 ns
per pair with GCC -O3 in the shared cloud environment before strict-rate refinements.
After strict-rate refinements, a run measured 26.36 ns/pair (CMake run 28.43 ns/pair);
a later run during concurrent integration builds measured 107.80 ns/pair. No CPU
isolation was applied, so these wall-time observations are not a stable cost bound. This excludes clock reads,
networking, scheduling and storage. Wall-time noise makes it unsuitable as a
production latency claim. C++20 -Wall -Wextra -Werror tests pass. ASan+UBSan pass
with leak detection disabled; LeakSanitizer cannot execute under this executor's
ptrace environment. Integration validation is separate from this standalone gate.
