# Development discussions

These notes preserve design decisions, investigations and proposals at the time they were written. The [published documentation](../publish/README.md) describes the current interfaces.

| Topic | Notes |
|---|---|
| SDK and data operations | [Blob SDK v1 API contract](blob-sdk-api.md), [Client library](client-library.md), [single-node API](single-node-api.md), [Chunk model](chunk-model.md), [request origins](request-sources.md), [trim](trim-discard.md) |
| Integrity, recovery and repair | [Lifecycle recovery](lifecycle-recovery.md), [metadata checkpoints](chunk-meta-checkpoint.md), [capacity and internal writes](chunk-pwrite.md), [replica repair](chunk-repair.md), [repair entry points and routing](chunkserver-local-closure.md) |
| Disk and I/O | [Photon and SPDK](phase2-spdk.md), [spdk blob allocation and tail writes](spdk-blob-writes.md), [shared DMA buffers](dma-zero-copy.md) |
| Capacity and operations | [Admission](admission-controller.md), [memory budget](memory-budget.md), [metadata capacity](metadata-capacity.md), [startup configuration](server-configuration.md), [online parameters](online-parameters.md), [membership](chunkserver-membership.md), [distributed Chunk creation and reconciliation](chunk-creation-and-reconciliation.md) |
| Observability | [Metrics](chunkserver-metrics.md), [logging](logging.md), [AdminServer proposal](adminserver-metrics.md) |
| Operations tooling | [Chunk inspection, repair, backup and release bundle proposal](chunk-tools.md) |
| Distributed metadata | [Direct Blob reads and appends, tail visibility and writer recovery](blob-sdk-and-metaserver.md), [MetaServer control APIs, MySQL indexes and transaction boundaries](metaserver-api-and-mysql.md), [RootServer membership storage and takeover](rootserver-metadata.md) |
| Reviews and open decisions | [Single-node reference audit](chunkserver-reference-audit.md), [single-node functional readiness](chunkserver-functional-readiness.md), [single-node hardening](single-node-hardening-plan.md), [scale](chunk-scale-hardening.md), [reliability](chunkserver-reliability.md), [append retries](append-retry-and-journal-status.md), [reference design decisions](chunkserver-reference-decisions.md) |
| Earlier designs | [Header layout V5](chunk-layout-v5.md), [page layout V6](chunk-layout-v6.md), [append part tracking](append-recovery-parts.md), [phase plan](phase-plan.md) |
| Project conventions and origins | [Code organization](code-organization.md), [repository migration](repository-migration.md) |
