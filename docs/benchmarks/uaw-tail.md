# UAW redo and tail recovery

Redo window geometry, physical writes and read fan-out across healthy and degraded layouts. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| d9baad1 reference and donor-order experiment | [UAW tail read amplification and multi-stripe Append](#uaw-io-amplification) | 2026-11-27 |
| d9baad1 fixed and geometry-derived windows | [Geometry-derived UAW redo window](#uaw-redo-window) | 2026-11-27 |
| d9baad1 write and recovery planner variants | [UAW write amplification and recovery-source trials](#uaw-scenario-matrix) | 2026-11-27 |

<a id="uaw-io-amplification"></a>

## d9baad1 reference and donor-order experiment · UAW tail read amplification and multi-stripe Append

Measured on 2026-11-27.

A six-pair public SDK experiment measured how much data the surviving ChunkServers supplied for a 4 KiB read.
The current SDK requested an average of 1.63 MiB when the data disk for a nearly full UAW tail was offline.
An experimental reader that changed only the order of recovery sources reduced this to 0.95 MiB. All reads
matched the original application bytes. The production reader still uses its existing source order.

### A missing data disk

The writer made 127 acknowledged 4 KiB Appends to the same 8+3 Blob, then closed it. This published a 508 KiB
tail in a 512 KiB stripe with 64 KiB fragments. Each reader opened the Blob and warmed a read against D0.
In each degraded trial the controller identified the disk from both readers' sockets and stopped that CS.
The readers took turns issuing 104 serial 4 KiB PReads across the 16 offsets of D0. Healthy trials used the
same offsets and Blob. The controller alternated both reader order and healthy/degraded order across pairs.

| Mode and reader | Completed CS reads per PRead | Redo reads per PRead | CS payload / application bytes | P50 | P99 |
|---|---:|---:|---:|---:|---:|
| Healthy, current | 1.00 | 0.00 | 1.0× | 0.266 ms | 0.930 ms |
| Healthy, experimental | 1.00 | 0.00 | 1.0× | 0.278 ms | 0.944 ms |
| D0 offline, current | 8.23 | 2.50 | 417.6× | 5.838 ms | 13.310 ms |
| D0 offline, experimental | 8.01 | 1.01 | 242.9× | 4.040 ms | 4.973 ms |

Counts cover 624 application reads per row. Fresh OpenMetrics snapshots from every live CS bracket each batch.
The byte counter counts successful read payloads. Wire headers, connection failures before a request reaches
a CS and device-level I/O are outside that counter. A redo read in this workload is recognizable by its exact
535,305-byte length. The latency percentiles pool 600 verified calls per row after excluding the first four calls
per batch. Each of the six degraded pairs showed lower bytes, P50 and P99 with the experimental order. [Counter definition](../../src/transport/photon_chunk_server.cc) · [Workload](../../tests/experiments/uaw_read_amplification.py)

An ordinary data donor supplies at most 64 KiB. Each redo donor supplies the whole live window, which contains
127 records of 4,096 payload bytes and a 119-byte trailer apiece. The current reader ranks all eligible sources
by connection reuse and disk affinity. The experiment schedules the minimum necessary redo rows in the first
wave, then the available data rows, keeping extra redo rows for errors or slow responses. It applies this order
only to a partial stripe whose redo window exceeds a data fragment. The same decoder verifies the reconstructed
tail against the digest in the MS read map. [Current source selection](../../src/sdk/blob_reader.cc) · [Experimental change](../../tests/experiments/uaw_donor_order.patch) · [Tail verification](../../src/common/uaw_tail.cc)

With D0 missing, six full data rows, one 60 KiB row and one redo window total 989,961 bytes, or 241.7 times
the requested length. This explains why the experimental reader still moved almost 1 MiB. The SDK verifies
508 KiB, copies the requested 4 KiB, and releases the reconstructed tail. Reusing that verified result has a
separate benefit when a handle reads the same published tail again. This experiment used fresh reconstruction
for every call. Multiple unavailable donors, a slow required source, integrity failures and changing MS views
remain validation cases for adopting the experimental order.

<a id="uaw-io-amplification--healthy-aligned-append"></a>

### Healthy aligned Append

Six rounds used 18 fresh UAW 8+3 Blobs and rotated the order of three application call sizes. Each Blob contained
16 MiB in the same 512 KiB stripe geometry. The driver verified each receipt and reopened and compared the full
Blob. Each run produced exactly 352 successful physical Appends and 22 MiB of CS Append payload. The driver
excluded the first complete call from latency and throughput. Throughput is the median of the six process
results. Latency is the median over all timed calls for that size. [Append driver](../../tests/benchmarks/blob_append_bench.cc)

| Application Append | Timed calls | CS Appends per application call | Sequential receipt rounds | P50 | Useful MiB/s |
|---|---:|---:|---:|---:|---:|
| 512 KiB | 186 | 11 | 1 | 1.336 ms | 353.2 |
| 1 MiB | 90 | 22 | 2 | 2.760 ms | 349.9 |
| 4 MiB | 18 | 88 | 8 | 10.371 ms | 378.7 |

The SDK splits the public call at each stripe boundary and waits for the touched units' receipts before starting
the next stripe. The CS counters confirm the physical request counts. The round counts follow from the SDK loop.
A trial combining consecutive full-stripe fragments per physical Chunk could reduce the number of round trips.
Its throughput gain and its behavior on partial receipts require a separate comparison. [Writer](../../src/sdk/blob_io.cc)

### Environment and reproduction

The November 27, 2026 runs used one 32-vCPU Xeon Platinum 8582C KVM host, loopback TCP, one RS, two MS
processes backed by MySQL, and fourteen CS processes. Each CS used a private 256 MiB SPDK AIO image on a
shared ext4 virtual block device. Absolute latencies describe this single-host setup. Counts and payload sizes
describe work done by the SDK and CS for this workload.

Both SDKs used Clang 16, libc++, Release, ISA-L and the working tree based on `d9baad1e8351`. Production SDK
SHA-256 was `372fd8aace17dc6eb56eefe0c4f21aedbe690b9e09647b13769805065a9811c0`. The experimental SDK was
`721ebaa54548a7633719ddf8c11932b30efc2435a915826b5fdaee7704186a4f`. Both used physical Client
`c3ba05be077b1415463e1a0bfa788b82b02ce884137b8b44a2096209d26b040f`.

Build the normal servers, `uaw_window_probe` and `blob_append_bench`. In a separate checkout apply the experimental
patch and build the SDK. The read driver uses the normal writer and servers for both readers. Use a new result
directory and a scratch directory on a filesystem supporting direct I/O.

```sh
python3 tests/experiments/uaw_read_amplification.py --build "$BUILD" --mysqld "$MYSQLD" \
  --compare-sdk "$EXPERIMENTAL_SDK_LIB_DIR" --data-dir "$AIO_DATA" --output "$RESULTS" --pairs 6
"$BUILD/blob_append_bench" "$RS_ENDPOINT" "$NEW_BLOB_NAME" 4194304 32
```

Use 524288, 1048576 and 4194304 bytes with a new name for each Append run. The [raw observations](samples/uaw-tail/uaw-io-amplification-samples.zip)
include CS counter deltas, per-call timings and a separately labelled three-pair preliminary read campaign.
Archive SHA-256 is `d1f5533f0dc84d7286461eab3bad2d87b06bd994ca4da23a90ef7eb72cc8e34a`.

<a id="uaw-redo-window"></a>

## d9baad1 fixed and geometry-derived windows · Geometry-derived UAW redo window

Measured on 2026-11-27.

A single writer appended 4 KiB at a time to an 8+3 UAW Blob with 64 KiB fragments and a 512 KiB stripe. The previous build capped each live redo stream at 131,191 bytes. The new build allows 539,520 bytes for this geometry. Both used the same ISA-L writer. The encoder emitted 6 snapshots per stripe in the previous build and zero in the new one. Total payload sent to all data, parity and redo units fell from 3,432,731 to 2,326,811 bytes per stripe. These counts exclude RPC headers, CS page framing and device writes. [Encoder evidence](ec-encoding.md#isa-l-encoder--redo-window-size-and-tail-recovery) · [Window policy](../discussion/uaw-tail-encoding.md)

| Public SDK operation | Samples per build | Two-fragment window | Geometry-derived window |
|---|---:|---:|---:|
| Healthy 4 KiB Append, P50 / P99 | 1,152 | 0.759 / 1.630 ms | 0.673 / 1.323 ms |
| Degraded 4 KiB PRead at a 508 KiB tail, P50 / P99 | 300 | 3.166 / 4.415 ms | 6.140 / 14.748 ms |
| Acquire the successor writer, minimum–maximum | 3 | 4.900–5.017 s | 4.346–4.850 s |

Percentiles pool timed calls and use nearest rank for P99. In two of three pairs healthy Append P50 fell, and in all three its P99 fell. Degraded read P50 and P99 rose in every pair. At this cut, applying the record lengths gives 128,880 versus 535,305 bytes in the live window on each redo source. The three takeover observations per build establish completion at the correct offset. They cannot resolve a change in takeover P99 or separate lease expiry from verification time. Every successful read was checked against the input. [Per-call samples, gzipped CSV](samples/uaw-tail/uaw-window-samples.csv.gz)

### Method

The November 27, 2026 experiment compared two Release builds on the same 32-vCPU Xeon Platinum 8582C KVM host. Both used Clang 16, libc++, ISA-L and disabled fault injection. The before build was the ISA-L working tree based on `d9baad1`. The after build added the geometry-derived window. The public SDK SHA-256 fingerprints were `0d5c1271c5ca490e5a7e9092a0bc62e0561241781ac34a1986c25ab3625c1b9e` and `372fd8aace17dc6eb56eefe0c4f21aedbe690b9e09647b13769805065a9811c0`, respectively.

Each trial started a fresh MySQL database, one RS, two MS processes and fourteen CS processes. Each CS used a 256 MiB SPDK AIO image. All images shared one ext4-backed virtual block device. The SDK used loopback TCP. Each trial ran matching SDK, MS and CS binaries because the read-map protocol changed. Three pairs alternated the cluster build order.

- **Healthy Append.** The public SDK synchronously wrote four stripes, verified each receipt, closed, reopened and verified all bytes. The first stripe warmed the group, connections and allocations.
- **Degraded PRead.** A separate Blob closed at 508 KiB after 127 acknowledged Appends. A fresh reader warmed a 4 KiB read, and the controller identified its data disk from the actual socket and killed that CS. The reader issued 104 synchronous 4 KiB reads within the missing data unit and verified every byte. The timing summary excludes the first four reads after failure. Each subsequent request still recovered the partial stripe from surviving sources. The reader had a three-second request budget.
- **Writer takeover.** A third writer received acknowledgements for the same 508 KiB prefix and was killed before Close. The successor polled Open for the writer every 20 ms on Busy. The measured wall time includes expiry of the four-second lease, maintenance scheduling and fencing. The successor then verified its Append started at exactly 508 KiB, closed the Blob and verified the full stripe from a fresh reader. The takeover observations include three elapsed times per build.

### Reproduction

Both build directories must contain their respective servers, SDK libraries and `blob_append_bench`. Build `uaw_window_probe` in the candidate tree with experiments enabled. Use an empty output path and a volume that supports direct I/O.

```sh
python3 tests/experiments/uaw_window_compare.py \
  --before "$BASELINE_BUILD" --after "$CANDIDATE_BUILD" --mysqld "$MYSQLD" \
  --data-dir "$AIO_DATA" --output "$RESULTS" --pairs 3
```

The driver selects the build's shared libraries for every process and uses disposable MySQL databases. The public probe returns failure on any unexpected status, offset, length or byte. [Cluster comparison](../../tests/experiments/uaw_window_compare.py) · [Public SDK probe](../../tests/experiments/uaw_window_probe.cc)

The compressed samples have SHA-256 `572b608917231757f45ca98c8ef54d6d0aa2c9642ccfc5cfc8c52d53e3cc6914`. The data contains pair number, build, phase, index or logical offset, and elapsed microseconds.

### Fault coverage

The complete Clang/libc++ unit suite passed all 71 cases. The live Blob case covered long-window degraded reads, sealed-unit replacement, a killed writer, a missing redo disk and MS restart during takeover. The SDK and MS chaos runs passed 40 and 160 trials respectively across seeds 17001 and 17002. The seven-disk cluster matrix covered a stalled Append, acknowledged-writer loss, submitted-writer loss and a missing disk during takeover on each of the three layouts. One run concurrent with the unit suite returned `OutcomeUnknown` in EC_AW successor allocation following a CS Create timeout. The isolated repeat with the same seed (1127) passed all twelve trials, including readback. The timing dependency of that timeout remains unresolved. [Unit coverage](../../tests/ut/blob_cluster_test.cc) · [Cluster fault scenarios](../../tests/chaos/cluster_chaos.py)

<a id="uaw-scenario-matrix"></a>

## d9baad1 write and recovery planner variants · UAW write amplification and recovery-source trials

Measured on 2026-11-27.

Three SDK variants ran the same eleven write patterns through the public Blob API. The geometry-derived redo window
reduced the 8+3 serial 4 KiB workload's CS payload by 32.2% and its SPDK data-page write bytes by 20.0%.
Changing only recovery-source order produced identical write counts and byte totals in every workload.

### Write measurements

The baseline used a two-fragment redo window with matching servers. The current SDK used the geometry-derived window.
The experimental SDK added only the [recovery-source ordering patch](../../tests/experiments/uaw_donor_order.patch)
to the current SDK. Each writer checked every Append receipt, closed the Blob, reopened it and compared the entire
Blob against its input. The two current-protocol SDKs alternated execution order across workloads. [Writer probe](../../tests/experiments/uaw_scenario_probe.cc)

Both ratios below use acknowledged application bytes as the denominator. The CS counts successful Append payloads
across all data, parity and redo units. The SPDK column counts bytes in the data-page writes submitted on behalf of
these Appends. A 4,096-byte page carries 4,082 application bytes and a partial tail page can be rewritten. Creation,
sealing, journals, checkpoints, filesystem metadata and SSD-internal NAND writes have separate accounting.
[CS counters](../../src/service/metrics_encoder.cc) · [SPDK submissions](../../src/chunkserver/spdk_chunk.cc) · [Page layout](../../include/kytestore/protocol/chunk_pages.h)

| Geometry and serial Append size | Logical bytes | Physical Appends | CS payload / logical, old → current | SPDK data-page writes / logical, old → current |
|---|---:|---:|---:|---:|
| 8+3, 4 KiB | 524,288 | 512 | 6.547× → 4.438× | 10.555× → 8.445× |
| 8+3, 5 KiB | 2,621,440 | 2,092 | 6.778× → 6.363× | 10.062× → 9.645× |
| 8+3, 64 KiB | 1,048,576 | 64 | 4.005× → 4.005× | 4.262× → 4.262× |
| 8+3, mixed sizes crossing fragments and stripes | 1,048,593 | 82 | 2.842× → 2.842× | 3.160× → 3.160× |
| 8+3, full stripe then one byte | 524,289 | 15 | 1.376× → 1.376× | 1.492× → 1.492× |
| 8+3, 512 KiB | 1,048,576 | 22 | 1.375× → 1.375× | 1.461× → 1.461× |
| 8+3, 4 MiB | 4,194,304 | 88 | 1.375× → 1.375× | 1.461× → 1.461× |
| 4+2, 4 KiB | 262,144 | 192 | 4.463× → 3.526× | 7.469× → 6.531× |
| 4+2, 5 KiB | 1,310,720 | 792 | 4.813× → 4.629× | 7.294× → 7.112× |
| 2+1, 4 KiB | 65,536 | 32 | 2.465× → 2.465× | 4.438× → 4.438× |
| 6+2, 4 KiB | 393,216 | 288 | 4.620× → 3.370× | 7.625× → 6.375× |
| All input bytes in this test mix | 13,041,682 | 4,179 | 3.509× → 3.266× | 4.826× → 4.583× |

Each SDK completed 1,108 public Appends. The current and candidate each sent exactly 42,595,011 payload bytes and
submitted 59,768,832 data-page bytes. The totals represent the byte mix in this table. A deployment dominated by
small aligned writes will have different weights. The 5 KiB cases span five full stripes, covering a complete
alignment cycle. The mixed case repeated 4, 5, 63, 68 and 256 KiB calls and shortened the last call at EOF.
The 2+1 layout used 32 KiB fragments. All other layouts used 64 KiB fragments. A long sequence of aligned 4 KiB
writes benefits most from avoiding repeated redo snapshots. Crossing a fragment boundary can still produce a
snapshot. A complete stripe written in one call needs only its data and formal parity. [Encoder](../../src/sdk/stripe_encoder.cc) · [Redo window policy](../discussion/uaw-tail-encoding.md)

### Recovery-source results

The candidate orders the minimum apparently necessary redo sources first, followed by ordinary data sources and
then spare redo sources, when a partial stripe's redo window exceeds one fragment. A full stripe and a short redo
window retain the existing ordering. Both readers keep alternate equations, the existing 2 ms spare timer, and
the MS digest check. An apparently eligible disk can still be offline or slow when its request is sent.
[Recovery loop](../../src/sdk/blob_reader.cc) · [Spare timing](../../src/sdk/blob_read_batch.cc) · [Source-order experiment](../../tests/experiments/uaw_donor_order.patch)

The following rows give **KiB of successful CS read payload per public PRead** and end-to-end median latency including
the first call on each handle. The 8+3 near-full fixture used a 508 KiB tail of a 512 KiB stripe. Each PRead asked for
4 KiB unless indicated otherwise. The four-pair rows used independently placed groups and fresh SDK handles.

| Read workload | Calls per SDK | CS KiB, current → candidate | Median ms, current → candidate |
|---|---:|---:|---:|
| Healthy near-full tail | 24 | 4.0 → 4.0 | 0.287 → 0.260 |
| D0 offline | 96 | 1,882.0 → 972.2 | 6.116 → 4.491 |
| D0 and D1 offline | 96 | 1,844.3 → 1,648.8 | 7.382 → 7.079 |
| Three data units offline; all three redo units required | 96 | 1,884.3 → 1,884.3 | 7.417 → 7.282 |
| D0 offline, another data source stalled throughout the workload | 96 | 1,660.3 → 1,921.0 | 9.624 → 10.670 |
| D0 offline, one redo source stalled throughout the workload | 96 | 1,348.2 → 1,081.1 | 8.970 → 4.831 |
| D0 offline, another data donor rejecting a page CRC | 120 | 1,815.4 → 1,625.9 | 6.133 → 6.576 |
| D0 offline, CRC-valid wrong data donor, independent spares available | 96 | 1,702.9 → 2,006.8 | 8.881 → 13.088 |
| D0 offline, published 508 KiB using 5 KiB Appends | 96 | 627.0 → 567.5 | 3.570 → 3.204 |
| D0 offline, published 508 KiB in one Append | 96 | 510.3 → 508.1 | 3.173 → 2.699 |
| D0 offline, published 4 KiB tail | 24 | 4.1 → 4.1 | 0.751 → 0.405 |
| D0 offline, full stripe using formal parity | 24 | 32.0 → 32.0 | 1.355 → 1.516 |
| 16 KiB crossing two fragments, D0 offline | 24 | 1,901.6 → 978.8 | 7.239 → 4.859 |

The near-full fixture retained 535,305 bytes per redo stream. With only D0 offline, six full 64 KiB data rows, one
60 KiB row and one redo suffice, totaling 966.8 KiB. With three full data rows missing, the only complete set has
four 64 KiB rows, one 60 KiB row and three redo streams, totaling 1,884.3 KiB. Both readers reached exactly this
latter floor. A four-KiB request still verifies the complete adopted tail when reconstruction is necessary.

With D0 missing and the other units responsive, the candidate saved bytes in each of the four pairs. With two
missing data units, one of the four pairs transferred 1.3% more. The sustained slow-data case and the CRC-valid
wrong donor transferred more bytes under the candidate in **each** of their four pairs. The latter triggered 96
digest mismatches across 96 candidate reads and 72 across the 96 current reads. All 192 reads returned the correct
application bytes using spare equations. When the same wrong donor was indispensable, all 64 calls across the two
SDKs returned `CrcFailed` and zero bytes. A failure of the reconstructed digest identifies a bad combination;
individual donor identity alone cannot assign blame. [Tail digest verification](../../src/common/uaw_tail.cc)

Across 26 scenarios and 61 matched pairs, 2,456 successful PReads matched the original bytes. The remaining
88 calls returned `Unavailable` and 64 returned `CrcFailed`, all with zero returned length. This includes the
expected failures before the original disk rejoined. CS counters recorded zero foreground Append payload and zero
Append data-page writes during the read measurement windows. In the four-data-offline case, both SDKs returned
`Unavailable` in all five pairs. The first reader to exercise that fault fetched 3,413 KiB per failed call in
every pair. The second fetched 228–1,593 KiB. Reversing reader order reversed which SDK paid the first cost.
This case measures fault discovery and possible map refresh as well as source ordering.

Retain the current production order pending a narrower experiment. A follow-up could prefer the cheaper sources
for a long window and one missing data disk, then switch ordering when another data source stalls or the digest
rejects a combination. Remembering a previously verified combination for the same group and published tail proof
is another way to avoid paying the same reconstruction cost on every call. This trial introduced no tail cache.

### What runs in parallel on a large Append

The read planner splits PRead and MultiPRead by group, column and physical extent. The writer has a separate
fan-out for all nonempty fragments in one stripe step. Each worker validates the physical Chunk identity, the
assigned offset, request length and resulting EOF. After the join, the SDK advances the per-unit valid ends and
the acknowledged stripe proof. Its enclosing loop can then submit the next stripe. The physical Client also
allows one outstanding mutation per Chunk. [Read planner](../../src/sdk/blob_read_planner.h) · [Writer](../../src/sdk/blob_io.cc) · [Executor join](../../src/sdk/blob_executor.h) · [Chunk queue](../../src/client/chunk_rpc_queue.h)

```text
One public 4 MiB Append, stripe aligned, one 8+3 group, 512 KiB stripes

round 1   D0..D7 + P0..P2   11 x 64 KiB to different Chunks   -> join 11 receipts
round 2   D0..D7 + P0..P2   same Chunks, next 64 KiB offsets -> join 11 receipts
   ...
round 8   D0..D7 + P0..P2   same Chunks, next 64 KiB offsets -> join 11 receipts
application receives one result
```

This trial counted 88 physical Appends and 5,767,168 CS payload bytes for each 4 MiB public Append. The eight
successive joins follow from the writer loop. Contiguous per-Chunk packing of four complete stripes would reduce
this particular workload to two rounds of eleven 256 KiB Appends, with the same encoded payload. That is an
untested design estimate. It would need bounded temporary memory, ordered per-unit receipts, and tests for an
interrupted batch before adoption. [Previous large-call timing measurements](#uaw-io-amplification--healthy-aligned-append)

### Read trial method

Each reader opened the same published Blob and warmed a one-byte direct read before the controller changed any disk.
The controller used physical slots from the MS group map, then stopped the selected CS processes, paused a donor, or
changed one data page in a stopped CS's private image. Each pair shared the same fault and read map at admission.
The short stall lasted 80 ms starting with the first call from each SDK. A sustained stall lasted until that SDK
finished its calls. All measured PReads used the SDK's default 300 ms deadline. Fresh CS OpenMetrics snapshots
bracketed each SDK's workload and included successful bytes from spare reads, even if a different source satisfied
the application. Calls were serial and each successful result was compared with independently generated original
bytes. The error oracle required zero returned length. [Scenario controller](../../tests/experiments/uaw_read_scenarios.py)

The CRC experiment flipped a payload bit after verifying the original page's Chunk ID, UID, page index and CRC. A
separate experiment recomputed the local CRC for the altered data donor while retaining the original tail digest at
MS. The latter forces verification of a reconstructed tail from locally readable sources. The controller restored
the original page after the pair. In an exploratory run the normal background scrub detected a bad page and repaired
it before the second SDK completed. The reported read campaigns paused the scrub scheduler on their private disks so
both SDKs saw the specified fault. The write campaigns used the normal scrub setting.

For the rejoin case the controller brought back D0 on its original image, kept all three redo units offline, and
waited out the default five-second source cooldown. Both already-open handles then read the correct bytes directly.
For the map-refresh case a separate writer appended and closed after both readers had pinned the old EOF. Each
reader then requested an 8 KiB range crossing the old EOF and verified bytes from both groups.

### Environment and reproduction

Runs on November 27, 2026 used Clang 16, libc++, ISA-L and a Release build based on working tree `d9baad1e8351`.
One 32-vCPU Xeon Platinum 8582C KVM guest hosted MySQL, one RS, two MS instances and fourteen separate CS processes
over loopback. Each CS used a private 256 MiB SPDK AIO image on a shared ext4 virtual block device. No raw NVMe or
SSD media counters were available. The controller verified the mapped SDK library in every reader and writer.
Baseline SDK SHA-256 was `0d5c1271c5ca490e5a7e9092a0bc62e0561241781ac34a1986c25ab3625c1b9e`. Current and
candidate SDK hashes were `372fd8aace17dc6eb56eefe0c4f21aedbe690b9e09647b13769805065a9811c0` and
`721ebaa54548a7633719ddf8c11932b30efc2435a915826b5fdaee7704186a4f`. Both used the same physical Client.
An earlier concurrent launch of two test clusters returned a writer-session conflict at Open on the historical
baseline. No Append was measured in that attempt. All eleven baseline workloads completed on the isolated rerun.
The full Clang/libc++ unit suite passed all 71 cases, including the real multi-process Blob integration test.

Build the servers and `uaw_scenario_probe` with experiments enabled and `cluster_binding_probe` with chaos enabled.
Use the matching server and client build for the previous window protocol. The archived donor patch applies to
the pre-refactor `BlobIo::Recover` used in this experiment. The current SDK implements source policy in
[BlobRecoveryReadPlanner](../../src/sdk/blob_recovery_read_planner.cc). Give each command a fresh result directory
and a scratch filesystem supporting direct I/O.

```bash
common=(--mysqld "$MYSQLD" --probe "$BUILD/uaw_scenario_probe" --data-dir "$AIO_DATA")
python3 tests/experiments/uaw_scenarios.py "${common[@]}" --suite writes --build "$OLD_BUILD" --output "$OLD_WRITES"
python3 tests/experiments/uaw_scenarios.py "${common[@]}" --suite writes --build "$BUILD" \
  --compare-sdk "$CANDIDATE_LIB" --output "$WRITES"
python3 tests/experiments/uaw_scenarios.py "${common[@]}" --suite reads --build "$BUILD" \
  --bindings "$CHAOS_BUILD/cluster_binding_probe" --compare-sdk "$CANDIDATE_LIB" --output "$READS"
```

To repeat selected read cases, add `--case NAME` for each case, `--pairs N`, and select a fresh output directory.
The first campaign ran all 26 cases once. Three additional pairs covered each of nine cases spanning one to three
missing data units, sustained data or redo stalls, digest rejection with and without spares, and a tail written
with 5 KiB calls or one large Append. Four missing data units and the CRC-failing data donor each ran four additional pairs.
The archive includes the per-call outcomes, per-slot CS counter deltas, digest counts, writer counters and
per-pair summaries. Slot numbers for the map-growth case refer to the initial group. Archive SHA-256 is
`63f8ffc7fb3ab40934339aade39a851699cdb9be774122bb8b607febcdb0abb3`. [Raw measurements](samples/uaw-tail/uaw-scenario-samples.zip)

### Foreground recovery read planner regression check

On November 27, 2026, the refactored and pre-refactor SDKs ran the same 26 paired read scenarios on the single-host
14-CS SPDK AIO setup described above. Both used the same physical Client and the production source ordering.
The controller labels the refactored SDK `current` and the pre-refactor SDK `candidate` in this archive. The
working tree was based on `d9baad1e8351`. The archive includes the SHA-256 of each library and the raw counters.

| Check | Pre-refactor SDK | Refactored SDK |
|---|---:|---:|
| Reads returning the expected bytes | 556 | 556 |
| Reads returning `Unavailable`, zero bytes | 12 | 12 |
| Reads returning `CrcFailed`, zero bytes | 8 | 8 |
| CS reads for 24 healthy 4 KiB requests | 24 | 24 |
| CS payload for those healthy requests | 96 KiB | 96 KiB |
| CS Append payload and data-page bytes during all read windows | 0 | 0 |

Each paired call matched on primary status and length. With four data units offline, one paired call differed
on the optional underlying cause. Three additional pairs alternated SDK order. All 48 calls returned
`Unavailable` and zero bytes. Both builds sometimes attached an underlying cause. The primary result is the
stable signal for a reader in this case.

The final Clang/libc++ run passed all 72 unit and integration cases. An earlier run overlapping another integration
suite hit the default 300 ms deadline once on a PRead crossing the cached EOF. The isolated rerun passed with the
same deadline. Two SDK chaos rounds covered 20 fault sites in 40 trials. The shared virtual disk supports
comparison of behavior and RPC counts here. Production-device latency needs a separate measurement. Archive
SHA-256 is `02477d1b5ab49ba6bf8e1e33609d57d6e9258f050a6b11d44e4e2b377bb9862f`. [Planner samples](samples/uaw-tail/recovery-read-planner-samples.zip)
