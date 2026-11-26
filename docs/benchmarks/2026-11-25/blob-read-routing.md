# Blob read routing, degraded EC and repair under load

## Environment and method

The November 25, 2026 measurements used a Release build of the working tree based on `0dc0c5a3c6d1661d608319ef95335abc3501ca51`, with Clang 16.0.6 and libc++. One x86-64 Linux 5.15 VM ran MySQL 8.4, RS, MS and 14 CS processes over TCP loopback. Each CS had an independent identity and a private 64 MiB SPDK AIO image. All images shared one ext4 virtual block device. The measurements cover software routing, timeouts and latency on that host. [Cluster fixture](../../../tests/ut/run_blob_cluster.py)

| Built artifact | SHA-256 |
|---|---|
| `libkytestore_sdk.so` | `031a19b8f08303534b0ea43ac211739e2d17cb233a593291aee644963a610ad1` |
| `libkytestore_client.so` | `50c787f97f2c5ebfe0781d0c2f67228e73361a4d50b33721eb4d4c1cefc08310` |
| `kytestore_chunkserver` | `19fdd056b0a1aa7f64201f696172aa9e368f085b1f08389beee2c11d45f4737d` |
| `kytestore_metaserver` | `b9ee88dfe3b68ef5c2f623ccdb8d616d002e5f7cc08f63172949299b5715aadd` |
| `kytestore_rootserver` | `b185df28b8de4c353f751868444a4ce6eac03ff4320297bca18a2253cdff4d55` |

The SDK wrote and closed 384 KiB in three 128 KiB replicated groups with the same three target disks. Eight independent SDK instances each opened a reader. Cold latency covers the first 4 KiB `PRead` after Open. After twelve additional warm-up reads per handle, each caller issued one synchronous request at a time. Every successful read had to match the original bytes. Per-disk deltas come from `kytestore_chunkserver_requests_total{operation="read"}` at the boundaries of each workload. The eight callers repeated the workload twice. [Previous baseline and prototype](blob-replica-read-selection.md)

For EC AW the fixture wrote and closed a 256 KiB Blob with 4 data units, 2 parity units and 16 KiB stripes. After a successful read it paused the process serving data column zero throughout a second read. That request crossed sixteen stripes under one three-second deadline. It compared the entire result with the input, resumed the process and read it again. The cluster correctness test also exercises two stalled units and UAW tail verification. [Live SDK tests](../../../tests/ut/blob_cluster_test.cc)

## SDK reads

The routing run took place at 17:23–17:24 UTC+08. All 49,152 counted CS reads went to the three published disks. The other eleven disks received zero. Each single-group read issued one CS Read RPC and each cross-group read issued two. These are application-protocol counters at the CS entrance. Device command counts require separate instrumentation.

| Workload | Round | SDK calls | CS reads by slot 0 / 1 / 2 | SDK p50 / p99 (µs) | Round elapsed (ms) |
|---|---:|---:|---|---|---:|
| 4 KiB hot range | 1 | 12,288 | 4,096 / 4,096 / 4,096 | 473 / 1,000 | 767.5 |
| 4 KiB hot range | 2 | 12,288 | 4,096 / 4,096 / 4,096 | 492 / 1,224 | 849.7 |
| 8 KiB across a group boundary | 1 | 6,144 | 4,096 / 4,096 / 4,096 | 935 / 2,004 | 884.5 |
| 8 KiB across a group boundary | 2 | 6,144 | 4,096 / 4,096 / 4,096 | 865 / 1,682 | 744.4 |

The first 4 KiB read on each fresh SDK had a median of 844 µs in round one and 1,331 µs in round two. The maxima across eight callers were 1,752 and 1,865 µs. With EC data column zero paused, both 256 KiB reads matched all 262,144 bytes. They took 1,553 and 1,539 ms. The first direct attempt can consume half the public deadline before reconstruction begins. Remembering the stalled disk prevents later stripes in this request from spending that allowance again. The earlier baseline reached the three-second deadline in both of its trials. [Historical baseline](blob-replica-read-selection.md)

### Consecutive requests during one disk stall

At 17:34 UTC+08 a fresh cluster used the same five binaries and the same SPDK AIO setup. For each layout, the SDK wrote and closed one Blob, opened one read handle and warmed it with three reads. With the CS for slot zero paused throughout, the same handle issued consecutive 4 KiB reads at offset zero, each with a three-second deadline. Every call returned all 4,096 original bytes. The fixture resumed that CS after the final timed call and verified the range again.

| Layout and contents | Latency of consecutive calls in order (ms) | Observed fallback |
|---|---|---|
| Three replicas, 16 KiB | 1,501.508 / 0.783 / 0.547 / 1,501.016 / 0.433 / 0.187 | Two calls used another copy after the first choice stalled. |
| EC AW 4+2, one full 16 KiB stripe | 1,501.040 / 1,501.549 / 1,501.330 | All three calls reconstructed from formal shards. |
| EC UAW 4+2, 7,907 bytes of a 16 KiB stripe | 1,502.082 / 1,502.123 / 1,501.770 | All three calls reconstructed with the published tail proof. |

The SDK reported two alternate-copy reads, three full-stripe reconstructions, three tail reconstructions and zero map refreshes. In that build each public `PRead` started a new failure record. A repeated EC read at the same offset therefore tried its mapped data column again while that process was still paused. [Per-request lifetime](../../../src/sdk/blob_io.cc) · [Source selection](../../../src/sdk/blob_reader.cc)

### Per-source timeout and cooldown shared by readers

At 18:13 UTC+08 the same host and cluster fixture ran a second comparison on the working tree based on `0dc0c5a3c6d1661d608319ef95335abc3501ca51`. The SHA-256 digests were `a30b86d1eada3e168c8680dcce61ffc642e6d3f9615d9074a7a36f0bcc160922` for `libkytestore_sdk.so.9` and `e378d5db0bbff02476279672a0837f488e98bd89041a80c8d95ee2c9397a11dc` for the CS. The Chunk Client, MS and RS had the digests in the environment table above.

Each layout and timeout combination used a fresh SDK, a three-second public deadline, a five-second cooldown and two open read handles. The first handle warmed up with three reads. The fixture then paused the first disk, read the same 4 KiB at offset zero, switched to the second handle halfway through the timed sequence, and resumed the disk after the final call. Every one of the 24 timed calls returned the full original bytes. No timed call refreshed the MS map. The times include SDK scheduling, source RPCs and any EC reconstruction.

| Layout | Default 500 ms source limit, consecutive calls (ms) | Configured 125 ms source limit, consecutive calls (ms) |
|---|---|---|
| Three replicas, 16 KiB | 501.854 / 0.435 / 0.914 / 0.209 / 0.935 / 0.995 | 126.373 / 0.531 / 0.615 / 0.432 / 0.471 / 0.214 |
| EC AW 4+2, full 16 KiB stripe | 501.652 / 0.818 / 1.488 | 126.495 / 1.187 / 1.009 |
| EC UAW 4+2, 7,907 bytes of a 16 KiB stripe | 501.097 / 0.458 / 0.315 | 126.169 / 0.876 / 0.986 |

Replica rotation reached the paused disk once per trial. Each EC layout encountered it on the first call. Later calls, including those on the second handle, avoided the stall. The SDK recorded cooldown skips in every trial, including skips by the second handle. The counters include one verification read immediately after resume. These are individual observations from a virtual block device. The sample establishes when fallback occurred and verifies the returned bytes. It does not estimate production SSD latency percentiles. [Cluster coverage](../../../tests/ut/blob_cluster_test.cc) · [SDK timeout options](../../publish/sdk.md#read-routing)

A separate SPDK AIO run configured 1 MiB/s in each direction. It accepted a 256 KiB Append, refused the next Append with a bandwidth-specific Busy, then served a 256 KiB Read and refused the next Read. Live changes to -1 and zero removed the respective limits and the retry produced the expected bytes at the original offset. With a 1-QPS write limit, the rejected Append left its offset reusable and reads continued. While a foreground permit was occupied, the scrubber checked 2,972 pages. Three pinned donor connections charged 6,303,744 bytes in 1.6213 seconds under a separate 4 MiB/s repair limit. [RPC admission tests](../../../tests/ut/photon_admission_test.cc) · [SPDK AIO reliability fixture](../../../tests/chaos/aio.py)

A deterministic controller test offered one 4 KiB read and one 4 KiB write every two microseconds for one simulated second. It admitted 1,612,218,368 read bytes and 524,808,192 write bytes with the default limits. Each direction stayed within its nominal byte rate plus its initial one-millisecond credit. These figures exercise the admission algorithm independently of device speed. [Rate test](../../../tests/ut/admission_test.cc)

## Concurrent repair

Within the 14-CS fixture, a single SDK reader repeatedly read the same 4 KiB range. Its idle p50/p99 was 372/1,032 µs across 2,048 calls. During the replacement of another 128 KiB unit in the same placement, p50/p99 was 287/777 µs across 590 calls. This short window includes setup and publication. The sustained target measurements below give the more relevant latency comparison.

At 17:24 UTC+08 two real CS processes on different virtual CPUs shared the same SPDK AIO backing device. The target ran a synchronous 4 KiB Chunk read workload at queue depth one while replacing a sealed unit. It used 256-page copy windows and a separate 8 MiB/s process budget for repair I/O. The fixture checked copied bytes, reopened the target after process death and checked the installed data again. Logical throughput is the verified replacement size divided by repair time. Receive, local writes and verification consume separate repair credits. [Repair benchmark](../../../tests/benchmarks/replica_repair.py)

| Sealed repair | Repair time | Logical throughput | Foreground idle calls / p50 / p99 (µs) | Foreground calls during repair / p50 / p99 (µs) |
|---|---:|---:|---|---|
| Replica, 8 MiB + 19 B | 2.999 s | 2.67 MiB/s | 866 / 358 / 1,019 | 4,854 / 617 / 1,245 |
| EC 6+3, 2 MiB + 19 B output, six input shards | 1.988 s | 1.01 MiB/s | 555 / 589 / 1,121 | 3,231 / 593 / 1,324 |

The target's foreground p99 increased by 226 µs for replica repair and 203 µs for EC repair in this run. The SDK rotation and two-process repair workloads measure different scopes. The latter includes sustained physical I/O on the same target as the foreground reader.

A separate donor test set a 4 MiB/s process limit. Three concurrent pinned sessions read 1 MiB each. The donor served correct bytes, charged 6,303,744 bytes for reads and sends, and took 1.6216 s. The measured charge fits the configured rate times the measurement interval plus the one-quantum burst of 256 KiB. The same run checked live changes to the rate, successful installation after restart and continued scrubbing while the foreground admission permit was occupied. [Budget test](../../../tests/chaos/replica_faults.py) · [Token bucket](../../../src/chunkserver/repair_bandwidth.cc)

A repeat at 17:34 UTC+08 held the only foreground permit with an incomplete Append. An ordinary GetInfo returned `Busy`, a pinned repair read returned the expected page and the scrubber checked 3,124 pages during that interval. The three-connection donor check charged 6,303,744 bytes in 1.6193 s, or 3.71 MiB/s. The ordinary SDK reads used to reconstruct a foreground EC request take the standard CS admission path. [CS request admission](../../../src/transport/photon_chunk_server.cc) · [SDK shard reads](../../../src/sdk/blob_reader.cc)

Run the sustained repair measurement with a Release build and a disposable data directory on a filesystem that supports direct I/O.

```sh
python3 tests/benchmarks/replica_repair.py --build-dir "$BUILD_DIR" \
  --data-dir "$SCRATCH_DIR" --output "$SCRATCH_DIR/repair-load.json" \
  --mib 8 --ec-mib 2 --rounds 1 --window-pages 256 --io-mib-per-second 8 --foreground read
```

### Disk connection reuse across handles

At 18:47 and 18:52 UTC+08 the same Clang/libc++ toolchain and 14-disk SPDK AIO fixture tested SDK affinity on a working tree based on `0dc0c5a3c6d1661d608319ef95335abc3501ca51`. Each run used a fresh cluster. The writer closed a 4 KiB Blob with three replicas. Sixty fresh SDK instances then opened two read handles each. Each instance alternated eight synchronous 4 KiB reads between its handles, verified every byte and closed both handles before the next instance started.

| Time (UTC+08) | SDK instances | Read handles | PReads | New CS connections | Instances per replica in placement order |
|---|---:|---:|---:|---:|---|
| 18:47 | 60 | 120 | 480 | 60 | 18 / 19 / 23 |
| 18:52 | 60 | 120 | 480 | 60 | 17 / 25 / 18 |

For each instance the driver compared the SDK disk-connection counter with the change in connected TCP sockets to the three placement endpoints using `getpeername`. Every instance added exactly one socket. The counts describe placement and connection reuse for these two runs. This experiment measured routing and socket reuse. The cluster UT additionally checks connection sharing on concurrent cold reads. [Regression tests](../../../tests/ut/blob_cluster_test.cc)

| Artifact in the 18:47 run | SHA-256 |
|---|---|
| `libkytestore_sdk.so.10` | `9fa33d02bf536f70ecde2c19af5d3f6156eccdb7c2269b2f626cfc5f387f2c20` |
| `libkytestore_client.so.7` | `50c787f97f2c5ebfe0781d0c2f67228e73361a4d50b33721eb4d4c1cefc08310` |
| `kytestore_chunkserver` | `278fc6ececa28a5b4bea3951cdd2ea37eddbaeb342968dba4ea299dacf30db30` |
| `kytestore_metaserver` | `fa3a1c1821798023756c42b7784930702cfc070775954cf951fd0f226351420b` |
| `kytestore_rootserver` | `b185df28b8de4c353f751868444a4ce6eac03ff4320297bca18a2253cdff4d55` |

The 18:52 run used the final SDK (`724084e955d4735c6b9c01e66a8247f5280b8119d886c002ee52e3bbd822b7b7`) and CS (`2d727fb832cea129c8bbc3d35edcf0b6317973bfc425dc0dc32b0a736cf5f30f`). Both runs used the same Chunk Client, MS and RS binaries.
