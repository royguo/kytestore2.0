# Real-process Blob chaos campaign

## Workload and verification

On December 2, 2026, the cluster campaign exercised the three MetaServer reclamation changes merged
at `d9cfdf6`. The changes affect retirement scheduling, physical Delete receipts and exact-key catalog
deletion. Both the directed scenarios and the timed workload use TCP, real service processes and SPDK
AIO files. PostgreSQL 15.19 runs on private tmpfs with WAL and synchronous commit enabled.
[Reclamation measurements](../benchmarks/metaserver.md#reclaim-pipeline) · [Test instructions](../../tests/README.md#independent-chaos-suites)

| Scenario | Processes and geometry | What constitutes a pass |
|---|---|---|
| Directed fault campaign | One RS, two MS processes, seven CS processes, separate SDK applications. Four replicas, EC_AW 2+2 and EC_UAW 2+2, with 8 KiB EC stripes. | Kill writers before or after a receipt, hold individual disks across takeover and resize, restore connectivity, and compare every adopted range with the application's original payload. A separate case crosses the default 64 MiB Chunk boundary. |
| Concurrent mixed workload | One RS, two MS processes, nine CS processes with 1 GiB images. Three applications each run a writer SDK and an independent observer SDK. Replica 3, EC_AW 4+2 and EC_UAW 4+2 use 128 KiB data Chunks, with 64 KiB EC stripes to exercise Group boundaries frequently. | Randomize append sizes and the order of namespace changes, sparse reads, truncations and offset reuse. Validate bytes, absolute EOF, retained start, name-to-ID bindings and pagination against an independent model. Every layout must successfully exercise the same 23 API cases. |
| Cold restart and reclamation | Stop all applications after their last publication. Kill every service, crash-restart PostgreSQL and start the services in shuffled order using their original storage. | Fresh applications read the saved model by ID, verify name bindings, then delete the Blobs. Each disk must return to its empty baseline for logical and physical bytes, free capacity, Chunk metadata, pending reclamation and native allocation locators. The current gate requires zero runnable or parked physical tickets. The December 2 runs measured unbound probes separately. |

The controller stops RS, either MS, individual CS processes and the private PG primary, suspends a
live disk process to delay replies, and brings disconnected disks back. During the timed run these
faults alternate while the same clients continue issuing operations. The overlapping variant runs six
applications and also holds a second disk or one MS while another service is impaired. The directed suite exercises
simultaneous data-path loss and abandoned writers. Its larger placement fixture represents 8,192 nodes
and 131,072 disk rows in the RS catalog. The data planes run on one host.

## Timed results

Each row represents a fresh cluster. The seed fixes input selection and the planned fault order.
Process and device scheduling determine which requests encounter each fault. The call count includes
successful SDK results and verification calls, including expected EOF reads. The cold byte count
covers the final surviving Blobs. Earlier acknowledged contents are verified throughout the workload
before the applications truncate or delete them. The uncertain Append count includes both synchronous
and asynchronous calls.

| Build and run | Seed | Mixed time | Blob lifecycles | Successful SDK calls | Recovered fault windows | Uncertain Appends | Cold verified bytes | Remaining disk objects |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| Rolling fixes, first run | 6181202 | 60 min | 4,621 | 515,630 | 167 | 227 | 757,004 | 1 zero-byte locator |
| Rolling fixes, second run | 6181229 | 60 min | 4,521 | 503,119 | 165 | 192 | 933,825 | 2 zero-byte locators |
| Pinned services at `b46e6c6` | 6181251 | 60 min | 4,776 | 533,064 | 164 | 172 | 835,005 | 2 zero-byte locators |
| Installed Release, before empty-object fix | 6181377 | 10 min | 762 | 84,845 | 29 | 26 | 927,541 | 1 locator with 1 MiB allocated |
| Installed Release at `ba7eaf4`, same seed with strict disk checks | 6181377 | 60 min | 5,889 | 656,259 | 169 | 136 | 736,365 | 0 across nine disks |
| Installed Release at `ba7eaf4`, six applications with overlapping faults | 6181437 | 20 min | 2,964 | 329,903 | 59 | 101 | 1,484,191 | 0 across nine disks |

The first three runs met their original byte and free-capacity criteria. Re-reading their final CS
snapshots exposed thin allocation locators even on disks that had recovered every data byte. The
10-minute run explicitly failed its physical-space criterion. Both conditions are visible to the
current acceptance check. These timed runs overlap in wall-clock time.

In the two final Release runs, 8,853 Blob lifecycles completed. All three layouts exercised all
23 API cases. The six-application run included 29 overlapping fault windows. In each run, fresh
applications verified their published bytes and name bindings after the cluster cold restart. All
nine disks returned to 1,068,498,944 free bytes each, with zero Chunk records, provisional records
and native locators. MS had retired every UID-bound physical ticket. It retained 317 unbound creation
probes after the hour and 195 after the overlapping run. [Probe retention](../todos/metastore-retention.md#unbound-private-create-probes)

During the final hour, independent clients also queried previously deleted names and IDs 780 times.
They observed 762 `NotFound` results and 18 `Unavailable` results during outages. Across 264 process
samples the SDK applications used 15,948–18,652 KiB RSS, 30 threads and 105–114 file descriptors
each. These observations describe this workload on one host. Cross-host partitions and host power
loss require a separate physical cluster campaign.

## Findings from the first runs

1. With an acknowledged prefix and one disk still offline, EC_AW writer takeover reached physical
   creation of the next Group and returned `Unavailable`. The old chaos driver retried only `Busy` on
   this path. The driver now shares the unit fixture's bounded writer-open retry policy. No application
   bytes are submitted by this retry. The driver records per-Group ticket generations and errors during
   takeover. Six isolated repetitions passed on the original service binaries.
2. One EC_UAW application finished readback and printed its Blob ID, then exited with SIGSEGV. A
   controlled exit reproduced the race in `kytestore_io_post`. A late unit worker reported a disk
   timeout after the request worker pool had been destroyed. The SDK now closes admission to both
   pools and joins their workers before releasing either pool or the native transport. A unit regression
   holds a late unit through process exit. The previously failing exit schedule passed 100 consecutive
   times after the fix. [Worker ownership](../../src/client/shared_sdk_workers.cc) · [Regression](../../tests/ut/sdk_worker_shutdown_test.cc)
3. With a four-second test writer lease, a control outage interrupted writer Close after a successful
   Sync and an independent read. The old writer received `Conflict` when it retried Close. The workload
   now reacquires writer authority and validates the complete previously acknowledged range before
   publishing again. An uncertain Append follows a separate path that compares every adopted byte
   and submits only its missing suffix. [Application model](../../tests/chaos/cluster_soak_client.cc) · [Lease and Sync regression](../../tests/ut/metaserver_service_test.cc)
4. During private writer recovery, a disk durably froze its Chunk, but MS missed the reply that
   contained its UID. Other disks allowed the Group to retire. MS later discovered the UID and
   scheduled an ordinary Delete, which the frozen Chunk rejected. One ticket reached 107 claims.
   UID discovery now schedules cleanup with the original writer epoch, freeze operation, final length
   and seal revision. A worker that encounters an already queued ordinary Delete transfers its decision
   once. The new ticket owns physical completion. In a rolling run, three pre-existing Delete tickets
   and one pre-existing cleanup ticket disappeared from the catalog through ordinary maintenance.
   Direct CS inspection confirmed all four original units were absent. A different UID or freeze
   token protects a new incarnation. [MS lifecycle](../../src/metaserver/lifecycle.cc) · [Worker regression](../../tests/ut/metaserver_private_group_test.cc)
5. A short frozen Chunk can retain the authorized Seal decision and report `SealNeedsRepair`. A
   deleted Blob still needs to release that physical space. CS now permits UID-bound deletion of this
   damaged incarnation, and its journal reader applies the same transition. An intermediate build
   accepted the deletion online but rejected it during startup. On the retained 1 GiB AIO disk, both
   checkpoints failed at journal sequence 37,815. After the correction, both replayed through 38,301
   to the same 41 records. A copy of those files started successfully and reported the retired unit
   absent. An undecided frozen Chunk still rejects Delete. [CS lifecycle](../../src/chunkserver/local_chunk.cc) · [Replay regression](../../tests/ut/chunk_journal_test.cc)
6. A release-build run returned every acknowledged byte but retained 1 MiB on one disk after final
   deletion. CS had zero logical records and one native mapping. Offline inspection of the retained
   SPDK image found a valid identity xattr, one extent and 256 all-zero 4 KiB pages, including the
   header. A process exit can persist a private Create allocation before its header. At `ba7eaf4`,
   CS can reclaim this object after a complete inventory, matching locator checks, a scan of every
   allocated page including the footer, and a final check that no current owner references it.
   A damaged nonzero header or a single nonzero data page still keeps the object. Starting this
   build on a copy of the original disk returned its free capacity to exactly 1,068,498,944 bytes.
   Thin objects can also retain a native locator while consuming zero data bytes. The final soak
   checks both locator and metadata counts against the empty-disk baseline.
   [SPDK verification](../../src/chunkserver/spdk_chunk.cc) · [Thin and thick regression](../../tests/ut/spdk_recovery_test.cc)

## Private Create reconciliation

The December 3 campaign added a catalog check to the cold-restart gate. With every disk back online,
the test requires zero runnable physical tickets and zero parked creation probes, in addition to the
existing capacity, native locator and byte-model checks. The test uses a two-second inventory interval
and parks a probe after three failed executions. Production defaults are one day and ten failures.

Seed 17076 exposed a missing EC identity field during a 210-second run. One disk retained a zero-length
Chunk with 1 MiB allocated. Its checkpoint and operation journal agreed on its UID and Create tag.
The physical header identified EC_UAW slot 5 of Group 3002557. Catalog GC had already removed the
reverse mapping for physical ID 3002563. After a CS restart, the in-memory profile defaulted to Replica,
so inventory checked that tag against Group 3002563 and kept the object. Reclamation correctly failed
the test even though the SDK byte checks had passed.

CS metadata format 18 preserves the opaque layout tag and shard ordinal alongside the range count in
the existing control record. The memory directory can report those values without loading physical
headers on each inventory. The 4 KiB journal record and 256-byte checkpoint record retain their sizes.
The SPDK process regression abruptly exits after writing two tagged EC units, then checks the profile,
UID and tag of both through the inventory interface. One unit is recovered from a checkpoint and the
other from journal replay. [Recovery regression](../../tests/ut/spdk_recovery_test.cc) · [Encoding](../../include/kyte/protocol/metadata_encoding.h)

The following runs use pinned format-18 binaries, private PostgreSQL, two MS processes and nine SPDK AIO disks.
Each application keeps an independent byte model. The fault window count includes forced process restarts,
temporary disk loss and delayed replies. Cold readback covers the surviving Blobs before their final deletion.

| Seed | SDK applications | Mixed duration | Blob lifecycles | Successful SDK calls | Recovered fault windows | Cold verified bytes | Disk and MS reclamation |
|---|---:|---:|---:|---:|---:|---:|---|
| 17076 | 3 | 210 s | 296 | 33,310 | 10 | 834,224 | All nine disks at their initial free capacity, zero locators and zero pending physical tickets |
| 17120 | 6 | 240 s | 850 | 94,677 | 11 | 1,543,561 | All nine disks at their initial free capacity, zero locators and zero pending physical tickets |

Both cold restarts also ended with zero directory records and zero parked probes. Twelve of the
21 fault windows combined two service or disk faults. Each of the three layouts exercised all
23 workload API cases in both runs.

The full Clang 16/libc++ suite with PostgreSQL on tmpfs passed all 73 cases in 333.47 seconds.
In an earlier overlapping run, the C client in `rootserver_process` timed out while two other
nine-disk fixtures were formatting on the same host. The final suite and timed campaigns ran
sequentially with the same request deadlines. The independent MS campaign (seeds 17120–17122)
passed 90 trials with 2,817 injected failures across all 14 fault sites, including inventory RPCs.
Its 8,192 nodes and 131,072 disks are modeled placements. The timed campaigns above used real
processes on one host. The separate single-disk SPDK AIO smoke test at seed 17001 recovered every
acknowledged byte in three abrupt exits and verified all six pages after a three-page repair.
[MS fault harness](../../tests/chaos/metaserver_chaos.cc) · [CS fault harness](../../tests/chaos/aio.py)

## Directed verification

With the SDK, MS and CS fixes at `b46e6c6`, seed `6181333` passed all 57 combinations of 19 faults
and three layouts. Each Blob was reopened and verified again after the later faults in its round.
The default-capacity case read back both sides of 64 MiB and confirmed distinct Group IDs. The
directory test loaded all 131,072 disk rows after losing one page of a previous refresh.

With the installed Release binaries at `ba7eaf4`, seed `6181473` held a disk offline for 52.20
seconds in each of the three protection layouts. While the original writer remained alive, MS
withdrew the slot and a reader verified the acknowledged prefix. After the disk returned within
the 60-second grace interval, MS restored the same binding and local UID. The original handle
appended a marker and a fresh reader verified it in all three cases.

The retry storm held a disk offline for eight seconds per layout. In those windows the application
retried the unresolved handle 579,160 times for EC_AW, 589,466 times for EC_UAW and 564,838 times for
Replica. Each handle requested one writer-map refresh and produced zero SDK warning or error log
lines. Recovery adopted the complete 25,826-byte suffix for the Replica writer. The EC writers
adopted zero bytes and resubmitted precisely 24,576 and 25,183 bytes, respectively. Fresh readers
verified each final payload and its trailing marker.

In a separate two-MS namespace run, pairs of independent `blob_tool` processes competed to create
one name and link two different Blob IDs to a shared alias. Across 100 rounds and 34 MS restarts,
the 200 races each produced one success and one `AlreadyExists`. Independent lookup identified
the owner. Unlink through the losing ID was rejected, link counts remained correct, and rename,
unlink and Delete left the prefix empty. [Namespace regression](../../tests/ut/metaserver_service_test.cc)

The complete Clang/libc++ PostgreSQL suite at `ba7eaf4` passed all 73 cases in 355.91 seconds.
An earlier run while both timed clusters were active exceeded the deadlines of the Blob integration
case and the metrics fixture's C client. The successful rerun used the same binaries and deadlines
after the overlapping workload finished. The installed Release C and C++ examples each passed
synchronous and asynchronous writes and reads, plus README random reads against both Blobs.

## Reproduction

Build the `cluster_chaos` target with the fault-enabled Clang/libc++ configuration used in CI. Set
`KYTE_TEST_DATA` to a native filesystem with room for the private SPDK AIO images. Each invocation
takes a new output directory. Its manifest records binary digests, random seeds and the observed
fault sequence. Preserve the manifest, process logs and external byte models together when investigating
a failed run. [Build flags and invocation](../../tests/README.md#independent-chaos-suites)

The timed campaign also supports installed Release services. Place the three server executables,
the `cluster_soak_client` test application and the installed SDK and Client shared libraries in one
staging directory. Preserve the libraries' soname links. Verify with `ldd` that the application
resolves those installed libraries. The Python controller injects faults by suspending or restarting
its own processes. The Release services can keep internal fault injection disabled.

```sh
LD_LIBRARY_PATH="$KYTE_SOAK_BIN${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
  python3 tests/chaos/cluster_chaos.py --build-dir "$KYTE_SOAK_BIN" \
  --data-dir "$KYTE_TEST_DATA" --output "$KYTE_TEST_OUTPUT/overlap" \
  --seed 6181437 --soak-clients 6 --soak-seconds 1200 --soak-overlap
```
