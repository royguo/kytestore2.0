# Benchmark archive

Choose a test direction to compare revisions. Each report keeps measurements, methodology and artifact links together. A working-tree result identifies its base commit and, when available, the exact binaries tested.

| Test direction | Scope |
|---|---|
| [Blob Sync and the next Append](blob-sync.md) | Visibility barriers, CS flushes, MS decisions and synchronized partial pages. |
| [Blob read routing and EC read planning](blob-reads.md) | Replica selection, cross-group reads, EC planning and foreground reads during repair. |
| [SDK RPC admission and scheduling](sdk-rpc.md) | Queueing, fairness, contention and healthy requests sharing a runtime with stalled disks. |
| [Blob foreground I/O](blob-foreground.md) | Independent SDK processes, concurrent writers, Close and physical Seal delivery, layout, copies, CPU and frame compression. |
| [EC encoding and small Appends](ec-encoding.md) | CPU cost of encoding and end-to-end SDK Append latency. |
| [Large EC Append packing](ec-append-packing.md) | Physical RPC count, completion latency and competing small reads. |
| [UAW redo and tail recovery](uaw-tail.md) | Redo window geometry, physical writes and read fan-out across healthy and degraded layouts. |
| [MetaServer metadata access](metaserver.md) | Disk and tmpfs PostgreSQL capacity, Blob creation, typed ID ranges, group publication, backend transaction comparisons, routing snapshots, work claiming, GC interference and InnoDB index costs. |
| [Metastore backends](metastore.md) | Repeatable durable CreateBlob, name lookup, two-transaction Chunk Group rotation and map reads on MySQL, PostgreSQL and embedded RocksDB. |
| [RootServer topology](rootserver.md) | Directory size and enumeration across synthetic disk populations. |
| [ChunkServer foreground I/O](chunkserver-io.md) | End-to-end disk performance, request semantics, concurrency and historical build provenance. |
| [Disk and storage engines](storage-engines.md) | fio device baseline, SPDK AIO, native submission, io_uring and physical completion. |
| [ChunkServer repair and scrub](chunkserver-repair.md) | Source reads, verified replacement, lifecycle changes, inspection and foreground interference. |
| [Metrics and tracing overhead](observability.md) | Sampling cost, queue metrics, tracing and idle wakeups. |
| [ChunkServer memory and DMA](chunkserver-memory.md) | Allocation, buffer reuse, data copies and SPDK AIO comparisons. |
| [Checksum performance](checksums.md) | Isolated CRC kernels and RPC integrity overhead. |
| [LocalKV index and storage](local-kv.md) | Historical local index microbenchmarks and the corresponding file I/O baseline. |

## Recording a run

Add a version entry to the existing topic and link it from its version table. Record the Git SHA and variant, date and time zone, binary hashes for modified builds, device class, toolchain, topology, load, duration, warm-up, repetitions and read-back checks. Include individual trials, units and aggregation rules. When a revision is unknown, say which fingerprint or tool version survives.

Store small attachments under `samples/<topic>/` with unique version or build identifiers for new files. Preserve older filenames and digests. Keep raw runner output in the build directory or CI artifacts. Historical evidence is linked at its archived revision. Keep estimates, instrumented runs and direct measurements distinguishable. [Benchmark runners](../../tests/README.md) · [Raw benchmark results](https://github.com/royguo/kytestore2.0/tree/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results) · [Experiment results](https://github.com/royguo/kytestore2.0/tree/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results)
