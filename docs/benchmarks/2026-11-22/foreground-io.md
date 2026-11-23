# Foreground IO, completion polling and scrub on SPDK AIO

On November 22, 2026 we compared the baseline, the optimized default and the optimized event-driven configuration. The builds came from local `main` at `bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63`. The baseline already scheduled maintenance independently and checked the sealed source revision before pinning it. Both optimized configurations remove redundant Client dispatcher wakeups, borrow socket vector descriptors, lend immutable cached tail pages to Reads and reduce the default healthy scan from 32 pages to eight per 10 ms tick. The default polls outstanding IO on the disk owner. `--spdk-aio-interrupts` waits for completion events on that same owner. The Release builds use GCC 12.2, libstdc++, jemalloc and hardware CRC32C with fault injection disabled. The host had 32 logical CPUs on an Intel Xeon Platinum 8582C. All data IO used separate direct-IO images on `/data00`, backed by ext4 on virtio `/dev/vdb`. [Binary fingerprints, environment and results](../../../tests/benchmarks/results/2026-11-22-foreground-io/summary.json)

## Foreground comparison

Each cell lists **baseline / optimized default polling / optimized completion events**. Six blocks covered all six orderings of the three configurations. The benchmark used one connection per synchronous producer, 3,000 operations per producer at 4 KiB QD1, 640 at 64 KiB QD1, 800 at 4 KiB with four producers, and 1,024 at 512 B QD1, for each of Append and Read. Rows are medians of the six trial results. P99 is the median of the within-trial P99s. CPU is process user plus system time divided by completed calls. Unit tests, fault injection and sampling profilers were stopped for the whole series. [Individual trial CSV](../../../tests/benchmarks/results/2026-11-22-foreground-io/trials.csv) · [Aggregate stage times and copy counters](../../../tests/benchmarks/results/2026-11-22-foreground-io/stages.csv)

| Payload | Producers | Operation | Throughput MiB/s | P50 µs | P99 µs | CPU µs per call |
|---|---:|---|---:|---:|---:|---:|
| 4 KiB | 1 | Append | 9.3 / 8.9 / 8.9 | 378.3 / 333.5 / 310.7 | 892.3 / 905.9 / 1,068.0 | 387.0 / 377.5 / 68.4 |
| 4 KiB | 1 | Read | 13.3 / 13.3 / 16.2 | 210.1 / 177.9 / 190.4 | 728.2 / 770.5 / 768.9 | 261.0 / 229.1 / 53.4 |
| 64 KiB | 1 | Append | 107.8 / 101.2 / 78.6 | 519.2 / 565.7 / 816.3 | 1,186.2 / 1,250.5 / 1,525.3 | 544.0 / 540.4 / 141.9 |
| 64 KiB | 1 | Read | 89.1 / 111.4 / 83.3 | 760.2 / 573.2 / 813.9 | 1,399.5 / 1,091.5 / 1,586.3 | 514.0 / 433.6 / 159.4 |
| 4 KiB | 4 | Append | 22.9 / 23.1 / 31.3 | 629.1 / 585.1 / 378.5 | 1,313.1 / 1,301.7 / 1,065.8 | 206.5 / 202.3 / 46.4 |
| 4 KiB | 4 | Read | 33.8 / 35.1 / 44.0 | 368.3 / 357.8 / 292.5 | 987.3 / 980.3 / 917.2 | 145.4 / 139.2 / 41.0 |
| 512 B | 1 | Append | 1.2 / 1.2 / 1.0 | 305.4 / 339.0 / 395.7 | 839.5 / 882.6 / 942.1 | 364.2 / 352.5 / 59.8 |
| 512 B | 1 | Read | 1.8 / 1.8 / 1.3 | 176.9 / 166.6 / 290.9 | 705.2 / 720.0 / 764.4 | 237.6 / 223.3 / 53.3 |

With default polling, the measured 4 KiB QD1 changes relative to the baseline were Append -11.8% at P50 and +1.5% at P99, Read -15.3% at P50 and +5.8% at P99.

At 64 KiB QD1, default Append throughput fell from 107.8 to 101.2 MiB/s and P99 rose 5.4%. The sampled mean page work per request changed from 4.35 to 4.45 µs and the median of the trial means for submission through callback moved from 450 to 424 µs. Sampling at 1/64 does not identify the cause of the P99 difference. [Stage measurements](../../../tests/benchmarks/results/2026-11-22-foreground-io/stages.csv)

On the same final binaries, enabling completion events changed 4 KiB QD1 CPU per operation from Append 377.5 to 68.4 µs, Read 229.1 to 53.4 µs. The primary series ran on a shared KVM host, and the disk completion latency varied across runs. The differences are measured for that host. Native NVMe passthrough requires separate measurements.

Across 82,080 optimized default operations of 4 KiB and 64 KiB, the runner recorded one business RPC and one SPDK data submission per operation and zero admission retries. With 1,024 successive 512-byte Appends, copying into the tail cache fell from 2,083,860 to 503,680 bytes per trial (75.8% less). Across the optimized Reads the page-copy counter stayed at zero. A partial-page Append still copies its published first-page prefix. TCP kernel copies are outside these counters.

## Single-request latency

In each configuration one producer on one TCP connection issued an Append, then later a Read of the same 4 KiB range. One call per operation carried `force_log=1`. The other calls used ordinary timing. The measurements below are individual calls. The client measurement includes the SDK bridge, TCP, server, caller resumption and benchmark verification of the Read. The server starts at the first header bytes and logs just before sending its reply. Nested server stages overlap. [SDK and server lines with matching IDs](../../../tests/benchmarks/results/2026-11-22-foreground-io/single-request.log)

| Owner mode | Operation | Trace ID | Client µs | Server µs | Device submission through callback µs | IO queue µs | Resume µs | Page work µs |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Default polling | Append | 201 | 301.7 | 227 | 218 | 0 | 1 | 1 |
| Default polling | Read | 601 | 971.8 | 867 | 861 | 0 | 1 | 1 |
| Completion events | Append | 201 | 341.0 | 249 | 239 | 0 | 2 | 1 |
| Completion events | Read | 601 | 188.8 | 137 | 131 | 0 | 1 | 1 |

## CPU flame graphs

Linux `perf` sampled user CPU at 999 Hz with 8 KiB DWARF stacks. Each process appended and read 12,000 × 4 KiB with QD1, the owner on CPU 8 and clients on CPUs 9–11. The graphs include the SDK, server and process initialization. Their widths show shares within each recording. The baseline had 2,387 self samples in `photon::thread_yield`, 1,521 in `photon::idler` and 1,330 in `spdk_get_ticks`, together 65.3% of user samples. Those same functions accounted for 65.0% with optimized default polling. With completion events the entire run recorded 749 user samples. Hardware CRC32C across the Client and Server binaries accounted for 49 (6.5%). All three recordings reported zero lost samples. Kernel work and disk waits do not appear on these graphs. [Baseline flame graph](../../../tests/benchmarks/results/2026-11-22-foreground-io/cpu-before.svg) · [Optimized default flame graph](../../../tests/benchmarks/results/2026-11-22-foreground-io/cpu-default.svg) · [Completion events flame graph](../../../tests/benchmarks/results/2026-11-22-foreground-io/cpu-events.svg)

The first event-driven build lowered CPU use but raised median QD1 4 KiB Append latency from 281 to 312 µs on this host. Sampled submission-to-callback time rose from 267 to 345 µs. After removing extra submission and dispatcher wakeups, a second five-pair comparison still measured a QD1 latency penalty at 4 KiB, alongside better four-channel throughput. This led to retaining polling as the default and making completion events a startup option. [First event-driven trials](../../../tests/benchmarks/results/2026-11-22-foreground-io/first-event-trials.csv) · [Second event-driven comparison](../../../tests/benchmarks/results/2026-11-22-foreground-io/event-comparison.json)

## Healthy scan and repair

The scrub test uses a standalone production server, a 32 MiB sealed scan target, a foreground 4 KiB Read on another Chunk and a 4 KiB Append on a third. Each worker has one outstanding request. The runner checks returned data and reads back every acknowledged Append. Within each pair it alternates four seconds with the sweep disabled and four seconds with the sweep enabled. It records the number of pages inspected during that interval.

In the baseline with 32 pages per 10 ms tick, enabling scrub raised foreground Read P99 from 1,022 to 1,224 µs and Append P99 from 998 to 1,219 µs across five pairs. A three-pair scan-quantum comparison on the same event-driven binary reduced the minimum completed sweep work per four-second interval from 11,486 to 2,991 pages. With eight pages the owner schedules up to 32 KiB per tick. At that rate an 8 TB decimal disk containing only live data would require at least 28 days for a full healthy sweep. Known damage is selected independently of completing that sweep. [Original five pairs](../../../tests/benchmarks/results/2026-11-22-foreground-io/scrub-baseline-32.json) · [32-page run](../../../tests/benchmarks/results/2026-11-22-foreground-io/scrub-event-32.json) · [8-page run](../../../tests/benchmarks/results/2026-11-22-foreground-io/scrub-event-8.json)

On the final default binary, five on/off pairs measured Read P99 1,078 → 1,174 µs (+8.9%), Append P99 1,057 → 1,142 µs (+8.1%), and combined IOPS 3,801 → 3,646. Enabled intervals scanned 2,951–3,000 pages per four seconds with 0 bandwidth deferrals. These are medians across five pairs on shared storage. [Final default scrub pairs](../../../tests/benchmarks/results/2026-11-22-foreground-io/scrub-default.json)

Repair bandwidth covers donor IO and transfer, target IO, verification and scrub. It defaults to 128 MiB/s per process. EC reconstruction yields between bounded batches and each target disk admits one repair at a time. Repair control and pinned source reads have their own admission accounting. They share CPU, disk queue and DMA with foreground IO. The foreground benchmark above measures a healthy sweep. The separate repair benchmark exercises mirror and EC work. [Repair and scrub limits](../../publish/replica-repair.md) · [Repair performance](replica-repair.md)

### Foreground traffic during an active repair

Separate production target and source processes used CPUs 13 and 12. Each pair of measurements timed a 4 KiB foreground Read on an independent target Chunk for a 350 ms baseline and then for the duration of a full replacement. A mirror provided 128 MiB + 19 B. For EC(6,3), the target reconstructed 8 MiB + 19 B from six shards. Source and target verified the repair, including the final bytes and the selected instance after restart. The target budget includes receive, write and verification. The source used its default 128 MiB/s budget. Each row is one trial. [Repair samples, CPU placement and binary hashes](../../../tests/benchmarks/results/2026-11-22-foreground-io/active-repair.json)

| Target budget MiB/s | Window pages | Repair | Repair seconds | Foreground Read P99 alone → during repair, µs |
|---:|---:|---|---:|---:|
| 128 | 1024 | Mirror, 128 MiB + 19 B | 4.73 | 1,142 → 1,603 |
| 128 | 1024 | EC(6,3), 8 MiB + 19 B | 1.41 | 1,185 → 1,452 |
| 64 | 1024 | Mirror, 128 MiB + 19 B | 6.65 | 1,165 → 1,530 |
| 64 | 1024 | EC(6,3), 8 MiB + 19 B | 1.23 | 1,224 → 1,440 |
| 128 | 16 | Mirror, 128 MiB + 19 B | 3.47 | 1,037 → 2,351 |
| 128 | 16 | EC(6,3), 8 MiB + 19 B | 0.84 | 1,344 → 1,992 |

An active whole repair increased foreground tail latency in the default configuration. The bandwidth ceiling controls aggregate traffic. Disk queueing and EC work still share the owner with foreground requests. The eight-page scan step and the per-disk limit of one active repair bound the amount of work the maintainer starts at once. An earlier test harness run skipped the mirror measurement. The runner now checks that every configured mirror, EC and crash scenario completed. The table uses the reruns with all requested cases present.

## Reproduction

Run the baseline and optimized binaries in alternating order using a fresh output directory for each trial. The use of one private Chunk per worker keeps offsets deterministic. Each read compares its payload with the original bytes. The native benchmark uses a volatile lifecycle fixture. The scrub comparison uses a separate production server and its persistent journal.

```sh
taskset -c 12-15 python3 tests/benchmarks/run.py chunkserver \
  --build-dir "$build" --backend spdk-aio --data-dir /data00/tmp \
  --mode chunks --bytes 4096 --threads 1 --channels 1 --iterations 3000 \
  --trials 1 --warmup 0 --output "$trial"

taskset -c 12-15 python3 tests/benchmarks/run.py chunkserver \
  --build-dir "$build" --backend spdk-aio --data-dir /data00/tmp \
  --mode scrub --scrub-pages 8 --trials 5 --warmup 1 --output "$scrub_trial"

taskset -c 8-11 python3 tests/benchmarks/run.py chunkserver \
  --build-dir "$build" --backend spdk-aio --data-dir /data00/tmp \
  --bytes 4096 --threads 1 --channels 1 --iterations 400 \
  --force-trace-one --trials 1 --warmup 0 --output "$trace_trial"
```

To repeat the repair measurements, set `--mode repair --repair-mib 128 --ec-shard-mib 8 --repair-foreground read --trials 1 --warmup 0` and use the target rate and window from the table with `--repair-io-mib-per-second` and `--repair-window-pages`. The archived run with foreground Append used smaller replicas and read back every successful foreground write.

To reproduce the graphs, create an empty image directory for each binary and use the same Client library as that binary. The FlameGraph script revision is recorded with the results.

```sh
taskset -c 8-11 perf record -e cpu-clock:u -F 999 --call-graph dwarf,8192 \
  -o "$trial/perf.data" -- "$build/chunkserver_bench" --directory "$empty_disk" \
  --backend spdk-aio --mode chunks --channels 1 --threads 1 --bytes 4096 \
  --iterations 12000 --metrics-output "$trial/stages.csv"
perf script -i "$trial/perf.data" | "$flamegraph/stackcollapse-perf.pl" \
  | "$flamegraph/flamegraph.pl" > "$trial/cpu.svg"
```
