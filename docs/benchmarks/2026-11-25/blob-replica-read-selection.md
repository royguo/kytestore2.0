# Blob read distribution and degraded reads

On November 25, 2026, eight independent SDK instances in one process read the same three-copy Blob. Across the two workloads and two rounds, the current SDK sent all 49,152 Chunk reads to one disk. An experimental SDK divided the same requests equally among the three eligible disks. In a separate EC test, remembering a timed-out disk for the duration of one `PRead` let the SDK reconstruct a 256 KiB range before its deadline.

## Setup

- The baseline used the working tree based on `0dc0c5a3c6d1`, including configurable replication. The Git blob IDs for `blob_reader.cc`, `blob_io.cc` and `blob_read_map.cc` began with `9308b5c5`, `345e6c03` and `ffb0e50c`, respectively. Both SDKs used Clang 16.0.6, libc++ and a release build.
- One x86-64 Linux host ran one RS, one MS, MySQL 8.4.13 and 14 ChunkServer processes on loopback. Each CS had its own node identity and private 64 MiB SPDK AIO image on the same ext4 virtual block device. The two SDKs used the same live services, data, mappings and disks throughout each alternating pair. The experiment measured software routing and caller latency on this host. Independent SSD bandwidth requires a separate measurement. [Cluster fixture](../../../tests/ut/run_blob_cluster.py)
- The prototype changed SDK read selection. For replicated ranges, a relaxed process-local counter advanced through the set bits of the group's eligible-slot mask. It issued one read to the selected copy and retained the UID check on secondary copies. For EC it remembered a primary timeout for the current group until that `PRead` ended. The CS binaries, wire format, metadata and three-second public deadline were identical in both runs. [Range mapping](../../../src/common/blob_read_map.cc) · [Read and reconstruction](../../../src/sdk/blob_reader.cc)

## Healthy three-copy reads

The writer appended 384 KiB of deterministic data and closed the Blob. The test verified three consecutive 128 KiB groups. Each group had copies on the same three disks. Eight callers opened independent read handles and performed twelve warm-up reads each. Each caller issued one synchronous request at a time. The execution order was baseline, prototype, baseline, prototype. Each successful call had to return the full requested length and match the original bytes.

| Workload per round | Application calls | Chunk reads | Baseline reads by slot 0 / 1 / 2 | Prototype reads by slot 0 / 1 / 2 |
|---|---:|---:|---|---|
| Repeated 4 KiB at offset zero | 12,288 | 12,288 | 12,288 / 0 / 0 | 4,096 / 4,096 / 4,096 |
| 8 KiB straddling a group boundary, alternating the two boundaries | 6,144 | 12,288 | 12,288 / 0 / 0 | 4,096 / 4,096 / 4,096 |

Both rounds gave the same counts. Measurements are per-disk deltas of `kytestore_chunkserver_requests_total{operation="read"}` between completed metrics snapshots. The eleven disks outside the published placement received zero reads. Each cross-group request generated one RPC per group in both builds. [CS counter](../../../src/service/metrics_encoder.cc)

| Workload | Round | Baseline elapsed (ms) | Prototype elapsed (ms) | Baseline p50 / p99 (µs) | Prototype p50 / p99 (µs) |
|---|---:|---:|---:|---|---|
| 4 KiB hot range | 1 | 971.7 | 786.5 | 604 / 1,054 | 476 / 970 |
| 4 KiB hot range | 2 | 905.9 | 783.7 | 543 / 1,033 | 464 / 1,049 |
| 8 KiB across groups | 1 | 855.2 | 794.0 | 1,052 / 1,747 | 912 / 1,684 |
| 8 KiB across groups | 2 | 937.9 | 659.0 | 1,117 / 1,981 | 809 / 1,440 |

Elapsed time covers the complete workload with eight callers. Percentiles cover individual SDK calls. The hot-range median improved in both rounds. Its p99 improved in the first round and increased by 16 µs in the second. In a short preliminary run with one warm-up read per handle, the first rotated batch reached a p99 of 22.0 ms. The steady runs above exercised all three replica routes during warm-up. These measurements leave cold connection costs and sustained independent-disk throughput open.

## EC with a stalled data disk

The writer appended 256 KiB to a 4+2 EC AW group with 16 KiB stripes and closed it. A read-only handle verified the range with all units present. The fixture paused the CS serving data column zero and kept it paused for the entire request. Five formal units remained responsive. The request crossed sixteen stripes. The fixture resumed the CS after each attempt and verified the complete range again.

| SDK | Public result, rounds 1 / 2 | Returned bytes, each round | Elapsed (ms), rounds 1 / 2 |
|---|---|---:|---|
| Baseline | `IoTimeout` / `IoTimeout` | 0 | 3,000 / 3,000 |
| Prototype | `OK` / `OK`, full byte comparison passed | 262,144 | 1,541 / 1,542 |

The baseline reserved half the remaining deadline for the direct data unit each time the range revisited that column. The prototype paid the first timeout once, then used the remaining units. A separate baseline probe with the same geometry read 97 bytes correctly in 1,501 ms during the stall. A short degraded read and a whole-range degraded read therefore exercise different deadline behavior. [SDK read loop](../../../src/sdk/blob_io.cc) · [Per-unit deadlines](../../../src/sdk/blob_reader.cc)

## Implications for routing

The read map already identifies each logical group, its eligible slots and their local UIDs. A replicated range can choose any eligible full copy. A normal EC read maps to a particular data column. Other data columns, parity and UAW redo contribute to reconstruction according to the layout and published tail proof. A request crossing a group boundary must locate each range independently. Matching payload bytes in two distinct groups do not establish interchangeable ownership. [Read map types](../../../include/kyte/meta/types.h)

A production replica selector can start each handle at a dispersed position and rotate on successive reads, including repeats of the same offset. A per-request set of stalled targets can suppress repeated waits. A donor UID mismatch can trigger one map refresh from MS under the original deadline. These decisions can stay in the SDK and preserve the single-RPC healthy path for each contiguous replicated extent. The experiment measured replica selection and timeout suppression. Parallel scheduling of distinct group extents and completing EC recovery as soon as sufficient verified donors arrive are separate optimizations.
