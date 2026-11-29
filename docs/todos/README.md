# Research and follow-up

Each row links to the working record for a decision. Update the record when evidence, scope or disposition changes. Keep measured values and raw artifacts in the versioned benchmark report.

| Topic | Status | What would justify another round? |
|---|---|---|
| [First cross-group Sync](blob-sync.md) | Deferred | Production traces show that waiting for the MS worker to collect Seal receipts accounts for a material part of first-Sync latency. |
| [SDK writer lease renewal](sdk-writers.md#lease-renewal) | Deferred | Healthy writers lose leases at representative handle counts and configured lease durations. |
| [Preparing one successor group](sdk-writers.md#preparing-one-successor-group) | Deferred | The latency of a group-boundary Append matters to callers at the production Chunk size. |
| [Small reads from a degraded UAW tail](uaw-tail-read.md) | Deferred | Multi-host measurements show frequent degraded partial-tail reads, or a new plan reduces bytes without penalizing slow or inconsistent donors. |
| [Alibaba Cloud regression environment](alibaba-cloud-performance-lab.md) | Proposed | Approve a lab profile and verify creation, byte-readback and cleanup on actual ECS hosts. |
| [Blob correctness](blob-correctness.md) | Closed | Reopen if a valid retained range fails decoding or an unreachable disk prevents final removal after the writer loses authority. |
| [MS metadata garbage collection](metastore-retention.md) | Verified for schema 11 | Monitor sustained GC throughput and audit delivery under production churn. Operation receipts still require an enforceable replay horizon. |
| [MS catalog contention](metaserver-contention.md) | Investigating | Blob ID reservations are implemented. Compare creation latency and hot route lookups on the deployment primary. |

Use *proposed*, *investigating*, *deferred*, *verified* or *closed*. Give each topic its question, affected contract, dated evidence with the tested revision, decision and next validation. Record a verified fix with the implementing commit and regression case. A deferred topic has an explicit condition for reopening.
