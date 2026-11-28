# Research and follow-up

Each row links to the working record for a decision. Update the record when evidence, scope or disposition changes. Keep measured values and raw artifacts in the versioned benchmark report.

| Topic | Status | What would justify another round? |
|---|---|---|
| [Lightweight Sync and post-Sync Append](blob-sync.md) | Deferred | A trace from a representative deployment shows Sync or the next Append matters to the workload. |
| [Small reads from a degraded UAW tail](uaw-tail-read.md) | Deferred | Multi-host measurements show frequent degraded partial-tail reads, or a new plan reduces bytes without penalizing slow or inconsistent donors. |
| [Alibaba Cloud regression environment](alibaba-cloud-performance-lab.md) | Proposed | Approve a lab profile and verify creation, byte-readback and cleanup on actual ECS hosts. |
| [Blob correctness](blob-correctness.md) | Verified | Implement and test the two reproduced API edge cases. |
| [Metastore history retention](metastore-retention.md) | Investigating | Measure disk growth and define safe retention for replay and late work. |

Use *proposed*, *investigating*, *deferred*, *verified* or *closed*. Give each topic its question, affected contract, dated evidence with the tested revision, decision and next validation. Record a verified fix with the implementing commit and regression case. A deferred topic has an explicit condition for reopening.
