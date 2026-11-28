# Large EC Append packing

Physical RPC count, completion latency and competing small reads. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| d9baad1 working trees | [Sending adjacent EC stripe fragments in one physical Append](#ec-append-packing) | 2026-11-27 |

<a id="ec-append-packing"></a>

## d9baad1 working trees · Sending adjacent EC stripe fragments in one physical Append

Measured on 2026-11-27.

The measurements below compare the original single-stripe writer and experimental fixed-width variants.
The integrated SDK exposes a logical byte limit. [Integrated results](#ec-append-packing--integrated-sdk-byte-limit) · [SDK configuration](../publish/sdk.md#blob-interface)

On November 27, 2026 we tested whether an SDK writer can complete a large application Append in fewer
round trips by grouping its fragments in physical Chunk order. At 8+3 with a 512 KiB stripe, a 4 MiB
application call already contains eight complete stripes. Each data or parity Chunk receives eight consecutive
64 KiB fragments. The original writer sends eleven requests concurrently, verifies all eleven receipts, then
starts the next stripe. The four-stripe experiment sends eleven 256 KiB requests twice. The two-stripe
experiment sends eleven 128 KiB requests four times. [SDK writer](../../src/sdk/blob_io.cc) ·
[Isolated experimental patch](../../tests/experiments/ec_append_packing.patch)

### Admission and ownership

The experimental planner uses bytes already available to the current writer operation. An existing group of ready
asynchronous requests keeps its original admission rules.
It accepts complete stripes at a stripe boundary, with a clear UAW tail. It limits each physical request
to 256 KiB and all parity payloads in a wave to 2 MiB. It reduces the width when the SDK cannot reserve the
workspace. An Append that first completes an existing tail uses the current encoder for that step, can pack
whole interior stripes, then uses the current redo window for any remaining tail. Replication, reads and
one-stripe writes keep their original fanout. A geometry with 256 KiB packets selects a single stripe.

Each physical Append borrows the application data views or owned parity views and sends them as one ordered vectored request through
the existing Chunk Client. Chunk ID, UID, expected offset, destination and receipt fields cover the entire
physical range. The writer keeps the buffers alive through every receipt. It advances the logical and per-unit
ends only after every participating Chunk acknowledges the wave. The shipping SDK and the experimental SDKs
use the same CS binary, page format, EC matrix and redo encoding. [Scatter/gather transport](../../src/client/chunkserver_client.cc) ·
[Stripe encoder](../../src/sdk/stripe_encoder.cc)

### Measurement

The baseline was the working source at `d9baad1e8351` including pre-existing SDK and transport changes. The
SHA-256 of `git diff -- src include` was `02f9a3d49a5dd4d78e23a072b127b0b5eb6208c710fcd5010fb5dfdb684b0912`.
The source manifest in the sample archive also covers untracked source files. The experiment relinked the modified SDK and physical Client objects against the same release objects.
The guarded build recompiled all thirteen SDK objects because the instance layout changed, and loaded the same
physical Client as the fixed-width builds. Every timed public probe checked the mapped paths of both shared libraries. The sample bundle identifies each build
by its SHA-256. All runs used Clang 16, libc++, ISA-L, real TCP connections, private MySQL 8.4.13, one RS,
two MS processes and fourteen CS processes. They shared one 32-vCPU Linux VM and one ext4 virtual disk.
Each CS had its own SPDK AIO file. Physical Chunks had the normal 64 MiB capacity except for the specified
group-rotation test. SDK settings retained the two default I/O threads and the 300 ms request send deadline.

For the broad comparison, four pairs alternated SDK order, reversed the workload order on alternate pairs
and used the same input bytes within each pair. Allocation, warmup, Sync, Close and readback were outside the
Append timer. Each ordinary write verified its public receipt, published its EOF, reopened a reader and
compared every byte with a seeded oracle. The asynchronous test timed completion of eight adjacent queued
calls and verified each receipt. Read control timings include the comparison with the oracle. Fresh OpenMetrics
snapshots bracketed the first pair on every CS. Page bytes count the CS data-page write path. They exclude
SPDK internal metadata, filesystem bookkeeping and SSD-internal writes. [Probe](../../tests/experiments/ec_append_packing_probe.cc) ·
[Experiment driver](../../tests/experiments/ec_append_packing.py)

### Results

Rates are medians of per-run application throughput. P50, P95 and P99 use nearest-rank percentiles of pooled calls.
Time per MiB is SDK process CPU, summed across all of its threads. The public timer excludes publication and verification after Append.

#### 4 MiB Append, six counterbalanced three-way runs

| 8+3 layout | Stripes per wave | CS Appends per call | MiB/s | P50 ms | P95 ms | P99 ms | SDK CPU ms/MiB |
|---|---|---|---|---|---|---|---|
| UAW | 1 | 88 | 274.8 | 10.29 | 40.08 | 41.56 | 2.17 |
| UAW | 2 | 44 | 305.8 | 7.39 | 38.52 | 42.44 | 1.47 |
| UAW | 4 | 22 | 339.7 | 5.95 | 36.93 | 37.55 | 0.99 |
| AW | 1 | 88 | 276.0 | 10.25 | 40.48 | 48.53 | 2.15 |
| AW | 2 | 44 | 312.3 | 7.32 | 38.64 | 41.76 | 1.46 |
| AW | 4 | 22 | 310.8 | 6.17 | 37.00 | 41.62 | 0.98 |

Each layout has 72 full-size public Appends per variant. The six orders cover all permutations of the three SDKs.
In the separate four-pair sweep with six 4 MiB calls per writer, four-stripe UAW improved from 316.9 to 460.5 MiB/s,
while pooled P95 moved from 18.27 to 23.69 ms. Sample size, the position of the call in the stream, and run duration affect the percentiles.
In the longer six-pair comparison, most calls above 25 ms occurred near the end of a twelve-call stream in all three builds.
Attributing those outliers requires correlated server and device timings.

From an empty Blob, the matched 4 MiB UAW Append sent 5,767,168 protection and data bytes in both builds.
The CS reported 6,127,616 data-page write bytes at width one and 5,857,280 at width four, a 4.4% reduction.
The 75% drop in RPCs reduces the number of exchanges and serial receipt barriers. Ten other UAW workloads had identical RPC counts,
transport payloads and page bytes across 4 KiB, 5 KiB, 64 KiB, crossed boundaries, a one-byte tail, one full stripe
and four different small-write/geometry combinations.

#### Other geometries and regular workload controls

| Workload | Baseline / four-stripe MiB/s | Baseline / four-stripe P95 ms | CS requests, baseline / four stripes (one run) |
|---|---|---|---|
| 8+3 UAW, 1 MiB | 330.9 / 557.0 | 4.44 / 2.71 | 264 / 132 |
| 8+3 UAW, 2 MiB | 408.9 / 688.1 | 6.07 / 3.49 | 352 / 88 |
| 4+2 UAW, 2 MiB | 205.7 / 402.9 | 12.62 / 14.96 | 384 / 96 |
| 2+1 AW, 1 MiB | 70.3 / 203.0 | 18.54 / 6.19 | 384 / 96 |
| 8+3 UAW, 5 KiB seed and 3 MiB + 5 KiB per call | 323.5 / 428.4 | 12.57 / 9.98 | 420 / 222 |
| UAW, 4 KiB | 4.9 / 5.1 | 1.27 / 1.20 | 512 / 512 |
| UAW, 5 KiB | 6.0 / 6.9 | 1.40 / 1.20 | 523 / 523 |
| UAW, 64 KiB | 57.7 / 55.0 | 1.75 / 1.89 | 256 / 256 |
| UAW, one 512 KiB stripe | 392.0 / 393.0 | 1.97 / 2.12 | 308 / 308 |
| 4+2 AW, 256 KiB packets | 430.6 / 456.2 | 10.54 / 9.59 | 120 / 120 |
| Three replicas, 1 MiB | 192.2 / 191.2 | 6.12 / 6.28 | 36 / 36 |
| Three replicas, 4 KiB | 6.3 / 5.4 | 1.21 / 1.25 | 384 / 384 |
| UAW, eight asynchronous 4 KiB Appends | 30.0 / 27.3 | 2.10 / 2.21 | 64 / 64 |
| 4 KiB PRead | 6.6 / 7.1 | 1.11 / 1.09 | 133 / 133 |
| 1 MiB PRead | 420.5 / 418.2 | 3.24 / 3.13 | 128 / 128 |
| Four 4 KiB ranges per MultiPRead | 18.8 / 19.8 | 1.43 / 1.38 | 271 / 271 |

The first sweep put replicated 4 KiB writes 14% behind by paired rate. The longer, separately hosted six-pair
rerun recorded 5.5 / 5.5 / 5.9 MiB/s at widths one / two / four, with P95 of 1.215 / 1.208 / 1.218 ms.
The corresponding asynchronous small-write rates were 27.8 / 27.8 / 26.1 MiB/s. The 512 application calls
still made 256 physical Appends for each variant. The asynchronous timings measure a whole group of eight callbacks.

#### Foreground latency while another handle writes

| Foreground 4 KiB operation | Width | P50 ms | P95 ms | P99 ms | Background mean ms per 4 MiB Append |
|---|---|---|---|---|---|
| PRead | 1 | 0.594 | 1.331 | 1.965 | 12.03 |
| PRead | 2 | 0.602 | 1.383 | 1.974 | 7.80 |
| PRead | 4 | 0.622 | 1.543 | 2.844 | 6.81 |
| PRead | Guarded | 0.627 | 1.417 | 1.965 | 12.89 |
| Append | 1 | 0.858 | 1.744 | 2.356 | 12.90 |
| Append | 2 | 0.831 | 1.771 | 2.439 | 8.22 |
| Append | 4 | 0.816 | 1.829 | 3.221 | 6.30 |
| Append | Guarded | 0.866 | 1.634 | 2.257 | 12.84 |

Two application threads shared one SDK, its disk connections and its global in-flight limit. One thread offered
a 4 MiB Append every 60 ms. The other issued one 4 KiB operation every 1.5 ms. Each row covers 1,920 foreground
operations. These are per-operation latencies. The offered throughput is fixed by the workload arrival schedule. In an independent
six-pair baseline/four-stripe run, foreground read P99 was 1.830 / 2.532 ms and foreground write P99 was
2.511 / 3.186 ms. P50 changed by 0.004 ms and 0.030 ms respectively. Faster background completion is compatible
with a longer foreground wait on an occupied disk connection.

The guarded planner counts live Blob handle states at construction and release. It reads this counter once per eligible
multi-stripe wave. An otherwise eligible writer uses width one when another state exists in the same SDK.
An idle open handle also triggers this conservative decision. A second handle arriving after a wave is submitted
can share the disk only after any already-issued physical Append completes.
The eight four-way cycles rotate the build order and reverse it halfway through. Each isolated writer still
has a six-call 4 MiB control in these cycles. Its results are shown below. A separate, earlier three-way mixed
run filled a 256 MiB fixture before the last baseline case. Its incomplete timing series is excluded.

| Width | Isolated writer MiB/s | Isolated writer P50 ms | Competing background Appends for six calls during PRead |
|---|---|---|---|
| 1 | 357.5 | 10.01 | 528 |
| 2 | 497.2 | 6.99 | 264 |
| 4 | 592.0 | 5.69 | 132 |
| Guarded | 592.9 | 5.80 | 528 |

All nine single 16, 32 and 64 MiB calls completed under the default 300 ms send deadline and passed readback.
For 64 MiB, the one-, two- and four-stripe writers issued 1,408 / 704 / 352 physical Appends, all carrying
88 MiB. Their individual durations were 214 / 189 / 177 ms. Each combination has one sample.

#### Foreground and background in separate SDK instances

Two independently initialized SDKs in one process targeted the same fourteen CS processes. Each SDK had one
open handle, its own runtime, connections and in-flight limit. Process-wide executor pools and the device
remained shared. The guarded writer therefore selected width four for each competing background call.
Six counterbalanced runs covered 1,440 foreground operations per row and width.

| Foreground operation | P95 ms, widths 1 / 2 / 4 | P99 ms, widths 1 / 2 / 4 |
|---|---|---|
| 4 KiB PRead | 1.188 / 1.270 / 1.308 | 1.588 / 1.627 / 1.861 |
| 4 KiB Append | 1.421 / 1.404 / 1.548 | 1.872 / 1.831 / 1.985 |

### Decision for review

Use a two-stripe ceiling for the first integration. Select width one for a single available stripe, a partial
tail, a restrictive geometry or a tight memory budget. This reuses the existing read planner, asynchronous
batching, queue fairness and redo window. It introduces no waiting to accumulate requests and needs no user
configuration. At 8+3 with 64 KiB packets, this cuts the physical RPC count of a 4 MiB Append from 88 to 44.
Across the two long-stream EC layouts, SDK CPU fell from 2.15–2.17 to 1.46–1.47 ms/MiB. With a competing small
foreground operation, width two kept P99 within 3.6% of baseline in the measured shared- and separate-SDK runs.

Width four made the isolated writer faster. It increased small-read P99 by 45% and small-write P99 by 37%
when another handle shared its connections. Limiting width four to a single live handle removed that increase
in the shared-SDK trial, but raised small-read P99 by 17% when a second SDK used the same disks. A future
four-stripe policy needs evidence about contention at the physical target. The real multi-host and native
NVMe latency distributions remain unmeasured. The feature patches are opt-in experiment inputs pending review.

### Failed writes and recovery

Both the original and the four-stripe SDK reconstructed a packed 4 MiB Blob byte for byte with two UAW
data disks offline or one aligned-EC data disk offline. Separate tests stopped a data or parity CS during
Append, and intercepted a successful physical receipt after the device write. The public Append returned
`OutcomeUnknown`, offset `UINT64_MAX` and length zero. A subsequent Append and Sync on the original handle
reported the same uncertainty. After the disk returned, a new writer opened the Blob, appended a marker at
the adopted EOF, and a fresh reader checked every byte through the marker.

In the lost-receipt test, both layouts had a previously acknowledged 512 KiB prefix, followed by a 4 MiB
application Append. The test discarded one success reply at physical offset 320 KiB after four more complete
logical stripes had already finished. The baseline's missing receipt covered 64 KiB on one disk. Its successor
adopted an absolute EOF of 3 MiB. The four-stripe writer's missing receipt covered 256 KiB on one disk. Its
successor adopted 4.5 MiB. Both outcomes satisfied the public contract. Replaying an ambiguous Append without
resolving the adopted EOF can duplicate data. [Receipt-loss fixture](../../tests/experiments/ec_append_receipt_shim.c)

The small-group fixture limited each unit to 128 KiB, leaving two stripes per 8+3 group. Two 4 MiB calls used
176 physical Appends in the baseline and 88 in the candidate. Both published and read back 8 MiB across eight groups.
With a 4 MiB packed body followed by a 508 KiB UAW tail, readers reconstructed every byte after two data disks
went offline. A suspended data CS exercised the real write timeout. The successor verified the adopted prefix.

The pressure fixture opened the writer first, then held real read handles in the same SDK to consume its shared
budget. With target headroom of 544 / 704 / 896 / 2,048 KiB free, each 4 MiB Append used 88 / 44 / 44 / 22 physical RPCs.
All completed Sync, Close and an independent byte-for-byte readback. Applying the tight cap before opening
the fourteen-disk writer also produced a clean OutOfMemory in the baseline during connection setup.
That case measures initial admission separately from the packing decision.

After withholding the same successful aligned-EC receipt, the two-stripe successor adopted 3.5 MiB, between
the one-stripe and four-stripe results. The corresponding missing physical receipt sizes were 64, 128 and 256 KiB. The guarded SDK also passed the offline-Append recovery and the two-disk reconstruction
of a packed UAW body followed by a partial tail. Independent planner assertions exercised 7,560 combinations
of stripe geometry, available bytes and distance to the next stripe, including per-unit and parity limits.

The complete baseline Clang/libc++ unit binary passed all 71 cases in a separate run with private MySQL
and a fresh ext4 unit-test volume. A preceding run shared storage with a formatting fixture and had two MySQL
timeouts and a file-backend write refused at its 90% disk watermark. The timed cluster trials used their own
SPDK AIO images throughout. Candidate validation used the public SDK probes and the targeted fault tests above.

<a id="ec-append-packing--integrated-sdk-byte-limit"></a>

### Integrated SDK byte limit

On November 27, 2026 we tested the working tree based on `d9baad1e8351` with Blob SDK ABI 13.
The Release build used Clang 16, libc++, ISA-L and fault injection. One RS, two MS processes, private MySQL
and fourteen CS processes exchanged real TCP traffic on one 32-vCPU VM. Each CS owned a separate SPDK AIO
file on the same ext4 virtual disk. Each successful write test checked the public Append receipt, called Sync
and Close, reopened a reader and compared the complete Blob with the original input. The archive includes both
library hashes, CS counters, individual timings and fault outcomes. The bundle SHA-256 is
`9d65434787ecf6511dd631f0fdf62db30d5c457e0427a03c891552d27c731d04`. [Measured samples](samples/ec-append-packing/ec-append-byte-limits-samples.zip)

| Layout | Logical stripe | Logical batch ceiling | Observed CS Appends for one aligned 4 MiB call |
|---|---:|---:|---:|
| EC_UAW 8+3 | 512 KiB | 1 byte or 1 MiB minus 1 byte | 88 |
| EC_UAW 8+3 | 512 KiB | Default or explicit zero (1 MiB) | 44 |
| EC_UAW 8+3 | 512 KiB | 1.5 / 2 / 4 MiB | 33 / 22 / 11 |
| EC_AW 4+2 | 256 KiB | 1 MiB | 24 |
| EC_UAW 2+1 | 64 KiB | 1 MiB | 12 |
| EC_AW 2+1 | 16 KiB | 2 MiB | 12 (64 scatter segments per RPC) |
| EC_AW 4+2 | 2 MiB | 1 / 4 MiB | 12 / 6 |
| Three replicas | N/A | 4 MiB | 3 |

All 16 counter checks matched. The 8+3 full-stripe cases transferred 5.5 MiB per application call at every
ceiling. A 5 KiB initial UAW tail followed by a 4 MiB Append took 59 RPCs, including the trailing redo.
Under the default ceiling, 544 KiB of target SDK headroom reduced the batch to one stripe (88 RPCs per 4 MiB).
With 704 KiB of headroom the same operation used 44 RPCs. A separate fixture limited each group to 1 MiB
and set a 4 MiB batch ceiling. Both EC modes used 44 RPCs per 4 MiB call across four groups.

Four pairs alternated the one-byte ceiling and the 1 MiB default within each workload. Throughput is the median
of run-level rates. P95 uses all timed calls per setting. The send timeout was 300 ms. Source input preparation,
group warmup, Sync, Close and readback were outside the timing window.

| EC_UAW workload | Calls per setting | MiB/s, 1 byte / 1 MiB | P95 ms, 1 byte / 1 MiB |
|---|---:|---:|---:|
| 8+3, 512 KiB stripe, 4 MiB Append | 24 | 362.8 / 552.1 | 12.567 / 9.419 |
| 2+1, 64 KiB stripe, 1 MiB Append | 32 | 77.1 / 335.4 | 15.543 / 4.287 |
| 8+3, 512 KiB stripe, serial 4 KiB Append | 384 | 5.1 / 5.1 | 1.280 / 1.236 |

All eight fault cases passed, including missing data and parity disks, a paused CS, lost successful receipts
and degraded reads of formal stripes and a partial UAW tail. With one successful 128 KiB physical receipt
suppressed, each EC mode returned `OutcomeUnknown` and a successor writer verified its adopted prefix before appending.
The final Clang/libc++ build passed all 71 unit-suite cases, the installed C and C++ consumer tests and the ABI checks.

Reproduce the 16 counter checks with one build and a fresh output directory. For an individual timing run,
use a unique Blob name and set `BATCH_BYTES` to 1 or 1048576. The probe prints one latency per application call.

```bash
python3 -B tests/experiments/ec_append_packing.py --suite limits --build "$BUILD" \
  --probe "$BUILD/ec_append_packing_probe" --mysqld "$MYSQLD" --data-dir "$AIO_DIR" --output "$OUT/limits"
printf 'continue\n' | "$BUILD/ec_append_packing_probe" "$RS" "$NAME" 10512 uaw 8 3 \
  524288 524288 4194304 6 append 0 "$BATCH_BYTES"
```

### Reproducing the fixed-width experiments

Use two separate source trees containing the pre-integration working revision recorded under Measurement and the same dependency versions. In the second
tree apply `tests/experiments/ec_append_packing.patch` with `git apply`. For the optional third build, change
only `BlobWritePlanner::kMaxStripes` from four to two in a third copy of the patched tree. To reproduce the
guarded version, apply the [handle-count patch](../../tests/experiments/ec_append_packing_guard.patch) on top
of the four-stripe patch in a separate tree. Build the baseline
servers, SDK and probes with `KYTE_BUILD_EXPERIMENTS=ON`, Photon, SPDK, ISA-L and MySQL support. Build both
`kytestore_sdk_cpp` and `kytestore_client` in each experimental tree. The normal fault-enabled test build
provides the `cluster_binding_probe` used to resolve a Blob slot to its private disk.

```bash
cmake --build "$BASE" --target ec_append_packing_probe ec_append_receipt_shim uaw_scenario_probe
common=(--build "$BASE" --probe "$BASE/ec_append_packing_probe" --candidate "$FOUR"
        --mysqld "$MYSQLD" --data-dir "$AIO_DIR")
python3 -B tests/experiments/ec_append_packing.py "${common[@]}" --suite perf --pairs 4 --output "$OUT/broad"
python3 -B tests/experiments/ec_append_packing.py "${common[@]}" --suite repeat --narrow "$TWO" --pairs 6 --output "$OUT/repeat"
python3 -B tests/experiments/ec_append_packing.py "${common[@]}" --suite mixed --pairs 6 --output "$OUT/mixed"
python3 -B tests/experiments/ec_append_packing.py "${common[@]}" --suite peers --candidate "$GUARD" --narrow "$TWO" \
  --pairs 6 --output "$OUT/separate-instances"
python3 -B tests/experiments/ec_append_packing.py "${common[@]}" --suite isolation --narrow "$TWO" --guard "$GUARD" \
  --pairs 8 --bindings "$BINDINGS" --output "$OUT/guarded"
python3 -B tests/experiments/ec_append_packing.py "${common[@]}" --suite rotation --pairs 1 --output "$OUT/rotation"
python3 -B tests/experiments/ec_append_packing.py "${common[@]}" --suite budget --pairs 1 --output "$OUT/budget"
python3 -B tests/experiments/ec_append_packing.py "${common[@]}" --suite large --narrow "$TWO" --pairs 1 --output "$OUT/large"
python3 -B tests/experiments/ec_append_packing.py "${common[@]}" --suite faults --bindings "$BINDINGS" \
  --receipt-shim "$BASE/libec_append_receipt_shim.so" --output "$OUT/faults"
python3 -B tests/experiments/uaw_scenarios.py --suite writes --build "$BASE" --probe "$BASE/uaw_scenario_probe" \
  --compare-sdk "$FOUR" --mysqld "$MYSQLD" --data-dir "$AIO_DIR" --output "$OUT/redo"
```

Use fresh output directories and run one performance suite at a time. Formatting the fourteen private images
can take longer than launching the service processes. An initial attempt with 1.5 GiB images reached the
fixture's 40 s registration timeout during formatting. All reported samples use ready, registered disks.

The [sanitized sample archive](samples/ec-append-packing/ec-append-packing-samples.zip) contains the individual timings, physical counters,
failure outcomes, build hashes, planner checks and unit-suite results. SHA-256 is
`125730f1cc7ae5c5f4a9f49f841c6216b9c1036d20092bb95c44bb104f93c5a0`.
