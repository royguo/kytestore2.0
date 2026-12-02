# Real-process Blob chaos campaign

## Workload and verification

On December 2, 2026, the cluster campaign exercised the three MetaServer reclamation changes merged
at `d9cfdf6`. The changes affect retirement scheduling, physical Delete receipts and exact-key catalog
deletion. Both the directed scenarios and the timed workload use TCP, real service processes and SPDK
AIO files. PostgreSQL 15.19 runs on private tmpfs with WAL and synchronous commit enabled.
[Reclamation measurements](../benchmarks/metaserver.md#reclaim-pipeline) · [Test instructions](../../tests/README.md#independent-chaos-suites)

| Scenario | Processes and geometry | What constitutes a pass |
|---|---|---|
| Directed fault campaign | One RS, two MS processes, seven CS processes, separate SDK applications. Replica 3, EC_AW 4+2 and EC_UAW 4+2. | Kill writers before or after a receipt, hold individual disks across takeover and resize, restore connectivity, and compare every adopted range with the application's original payload. A separate case crosses the default 64 MiB Chunk boundary. |
| Concurrent mixed workload | One RS, two MS processes, nine CS processes with 1 GiB images. Each of three applications runs a writer SDK and an independent observer SDK. Use 128 KiB physical data Chunks and 64 KiB EC stripes to exercise Group boundaries frequently. | Randomize append sizes and the order of namespace changes, sparse reads, truncations and offset reuse. Validate bytes, absolute EOF, retained start, name-to-ID bindings and pagination against an independent model. Every layout must successfully exercise the same 23 API cases. |
| Cold restart and reclamation | Stop all applications after their last publication. Kill every service, crash-restart PostgreSQL and start the services in shuffled order using their original storage. | Fresh applications read the saved model by ID, verify name bindings, then delete the Blobs. Every disk must return to its initial logical usage, physical usage and free capacity. The MS must have zero outstanding UID-bound physical tickets. Count any pending unbound creation probes separately. |

The controller stops RS, either MS, individual CS processes and the private PG primary, suspends a
live disk process to delay replies, and brings disconnected disks back. During the timed run these
faults alternate while the same clients continue issuing operations. The directed suite also exercises
simultaneous data-path loss and abandoned writers. Its larger placement fixture represents 8,192 nodes
and 131,072 disk rows in the RS catalog. The data planes run on one host.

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

## Reproduction

Build the `cluster_chaos` target with the fault-enabled Clang/libc++ configuration used in CI. Set
`KYTE_TEST_DATA` to a native filesystem with room for the private SPDK AIO images. Each invocation
takes a new output directory. Its manifest records binary digests, random seeds and the observed
fault sequence. Preserve the manifest, process logs and external byte models together when investigating
a failed run. [Build flags and invocation](../../tests/README.md#independent-chaos-suites)
