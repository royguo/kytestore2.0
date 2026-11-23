# ChunkServer observability on SPDK AIO

Five alternating pairs ran on November 23, 2026, from 18:53:30 to 18:54:13 Beijing time. Both Release builds used Clang 16 and libc++ and included the same single-disk directory changes on top of `e835c57`. The second build made RTC event recording opt-in for tests, reused request timing and correlation data, parked the idle metrics helper and suppressed inactive log details. The server binaries, common Client and driver are identified by SHA-256. [Manifest](../../../tests/benchmarks/results/2026-11-23-observability/run.json)

| SDK workload | Before MiB/s | After MiB/s | Before p50 / p99 µs | After p50 / p99 µs |
|---|---:|---:|---:|---:|
| 4 KiB Append, one caller | 7.53 | 8.18 | 499 / 996 | 466 / 991 |
| 4 KiB Read, one caller | 10.29 | 12.38 | 376 / 797 | 307 / 694 |
| 64 KiB Append, four callers | 237.87 | 257.99 | 984 / 2,084 | 906 / 1,762 |
| 64 KiB Read, four callers | 267.64 | 279.80 | 879 / 1,645 | 868 / 1,605 |

Each cell is the median of five runs for that variant. The SDK verified each Read against the payload written at that offset. Business, service and transport error deltas were zero. Device and scheduling variation was visible in individual runs. These timings show the end-to-end behavior for two workloads; they cannot isolate a per-request nanosecond cost for tracing. [All trials](../../../tests/benchmarks/results/2026-11-23-observability/trials.csv)

Two independent observations measure work removed directly:

- With Remote Write unset and a 30-second reporting period, the metrics thread made 49–50 voluntary context switches during a one-second idle window before the change and zero in each of five windows afterward. The measurement uses the metrics thread's Linux `status` counters after the startup snapshot has been processed.
- With a one-second reporting period and no SDK traffic, three successive complete summaries had 39 lines each before the change and 14, 13 and 13 after it. Each former window included 13 inactive operation rows and seven inactive queue rows. Each new window contained zero rows of either kind. [Idle windows](../../../tests/benchmarks/results/2026-11-23-observability/run.json)

## Workload and reproduction

Use the same Client driver and library for both servers. The workload used a fresh 192 MiB preallocated SPDK AIO image on ext4 backed by a guest virtio disk. The owner ran on CPU 8, helpers on 16 and 17, and the SDK on 9–12. Each server opened an ephemeral port and formatted its own image. The fixture verified the data writer's `O_DIRECT` flag. Production defaults included IO metrics sampling at 1/64, no Remote Write destination and no explicit trace ID.

Use `make_target`, `service`, `direct` and `drive` from the benchmark fixture, or run the client in the order below against each ready server. Reverse variant order on alternate pairs. The fixture's stats and idle measurements sit outside the timed phases. Each invocation appends, then reads and verifies every payload. In the raw CSV the server CPU ticks cover both phases of a client invocation and the idle sample covers the server instance. [Service fixture](../../../tests/benchmarks/chunk_io_engines.py) · [SDK driver](../../../tests/benchmarks/chunk_io_engine_client.cc)

```sh
taskset -c 9-12 "$CLIENT" "$PORT" 1 128 4096 1 run
taskset -c 9-12 "$CLIENT" "$PORT" 1 1536 4096 100 run
taskset -c 9-12 "$CLIENT" "$PORT" 4 192 65536 200 run
```

Separate correctness checks covered explicit tracing with metrics sampling disabled, interleaved connections on one Photon owner, a forced report, delayed headers, a backpressured send, protected trace fields, as well as trace propagation to repair donors and journal work. The full unit suite exercised metric export retries, sparse logs, callback placement and request errors. [Trace fixture](../../../tests/chaos/rpc_trace.py) · [Metrics fixture](../../../tests/ut/run_metrics_process.py)
