# Development discussions

These notes preserve design decisions, investigations and proposals at the time they were written. The [published documentation](../publish/README.md) describes the current interfaces.

| Topic | Notes |
|---|---|
| MetaServer task storage | [Chunk lifecycle, catalog maintenance and GC task families, indexes and migration plan](metaserver-task-tables.md) |
| Cluster reliability | [Real-process Blob chaos campaign, data verification and SDK worker shutdown](cluster-chaos-soak.md) |
| Foreground performance | [SDK, RPC and ChunkServer bottlenecks, priorities and acceptance checks](blob-foreground-performance.md) |
| SDK and data operations | [Blob SDK v1 API contract](blob-sdk-api.md), [SDK completion order and acceptance checks](blob-sdk-completion.md), [Client library](client-library.md), [single-node API](single-node-api.md), [Chunk model](chunk-model.md), [request origins](request-sources.md), [trim](trim-discard.md) |
| Integrity, recovery and repair | [Lifecycle recovery](lifecycle-recovery.md), [metadata checkpoints](chunk-meta-checkpoint.md), [capacity and internal writes](chunk-pwrite.md), [replica repair](chunk-repair.md), [repair entry points and routing](chunkserver-local-closure.md) |
| Disk and I/O | [Photon and SPDK](phase2-spdk.md), [spdk blob allocation and tail writes](spdk-blob-writes.md), [shared DMA buffers](dma-zero-copy.md) |
| Capacity and operations | [Blob quota, truncation and disk reclamation](blob-capacity-and-reclamation.md), [admission](admission-controller.md), [memory budget](memory-budget.md), [metadata capacity](metadata-capacity.md), [startup configuration](server-configuration.md), [online parameters](online-parameters.md), [membership](chunkserver-membership.md), [distributed Chunk creation and reconciliation](chunk-creation-and-reconciliation.md) |
| Performance lab | [Alibaba Cloud ECS and GitHub Actions](alibaba-cloud-performance-lab.md) |
| Observability | [Metrics](chunkserver-metrics.md), [logging](logging.md), [AdminServer proposal](adminserver-metrics.md) |
| Operations tooling | [Chunk inspection, repair, backup and release bundle proposal](chunk-tools.md) |
| Distributed metadata | [MS background work ownership and review](metaserver-background-work.md), [Schema-11 MySQL scale review](metaserver-mysql-scale-review.md), [MS control authority, isolation and repair](metaserver-control-authority.md), [Direct Blob reads and appends, tail visibility and writer recovery](blob-sdk-and-metaserver.md), [MetaServer control APIs, MySQL indexes and transaction boundaries](metaserver-api-and-mysql.md), [MetaServer contracts for EC-UAW appends and group changes](metaserver-ec-uaw.md), [RootServer membership, consistency and startup](rootserver-metadata.md) |
| Control clients | [RS and MS endpoint selection, retry budgets and mutation replay](control-client-failover.md), [Blob recovery boundaries and internal coroutine scheduling](blob-recovery-and-coroutine-scheduling.md) |
| Distributed Blob data path | [Read routing and Chunk repair delivery plan](blob-read-routing-and-repair.md), [Common Create, Append and PRead design for replication, EC AW and EC UAW](blob-replication-and-ec-io.md), [Create, Append and PRead readiness and degraded-read plan](blob-io-readiness.md), [EC_UAW_8_3 Create and Append, SDK tail caching, failure handling and redo reclamation](blob-create-append-uaw-8-3.md), [EC encoding, MIX redo and early formal parity](uaw-tail-encoding.md) |
| Reviews and open decisions | [Current Blob correctness review](blob-correctness-review.md), [Blob stack audit and production gates](blob-stack-audit.md), [single-node reference audit](chunkserver-reference-audit.md), [single-node functional readiness](chunkserver-functional-readiness.md), [single-node hardening](single-node-hardening-plan.md), [scale](chunk-scale-hardening.md), [reliability](chunkserver-reliability.md), [append retries](append-retry-and-journal-status.md), [reference design decisions](chunkserver-reference-decisions.md) |
| Earlier designs | [Header layout V5](chunk-layout-v5.md), [page layout V6](chunk-layout-v6.md), [append part tracking](append-recovery-parts.md), [phase plan](phase-plan.md) |
| Project conventions and origins | [Code organization](code-organization.md), [repository migration](repository-migration.md) |
