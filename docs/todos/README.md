# Research and follow-up

Each row links to the working record for a decision. Update the record when evidence, scope or disposition changes. Keep measured values and raw artifacts in the versioned benchmark report.

| Topic | Status | What would justify another round? |
|---|---|---|
| [Blob Sync visibility](blob-sync.md) | Implemented on the experiment branch | Check published EOF, reuse of the active Group, one-way Close delivery and catch-up after disk outages. |
| [SDK writer lease renewal](sdk-writers.md#lease-renewal) | Deferred | Healthy writers lose leases at representative handle counts and configured lease durations. |
| [Preparing one successor group](sdk-writers.md#preparing-one-successor-group) | Deferred | The latency of a group-boundary Append matters to callers at the production Chunk size. |
| [Small reads from a degraded UAW tail](uaw-tail-read.md) | Deferred | Multi-host measurements show frequent degraded partial-tail reads, or a new plan reduces bytes without penalizing slow or inconsistent donors. |
| [Alibaba Cloud regression environment](alibaba-cloud-performance-lab.md) | Proposed | Approve a lab profile and verify creation, byte-readback and cleanup on actual ECS hosts. |
| [Blob correctness](blob-correctness.md) | Closed | Reopen if a valid retained range fails decoding or an unreachable disk prevents final removal after the writer loses authority. |
| [MS metadata garbage collection](metastore-retention.md) | Implemented | Monitor collection throughput and process log volume under production churn. Operation receipts still require an enforceable replay horizon. |
| [MS catalog contention](metaserver-contention.md) | First OpenWrite, batch Sync, Close and overlapping Seal receipts implemented | Qualify one MS for 100 storage nodes. Disk-local Seal batching is deferred. Next candidates are reclaim scheduling, healthy Delete receipts and large writer replay records. |

Use *proposed*, *investigating*, *deferred*, *verified* or *closed*. Give each topic its question, affected contract, dated evidence with the tested revision, decision and next validation. Record a verified fix with the implementing commit and regression case. A deferred topic has an explicit condition for reopening.
