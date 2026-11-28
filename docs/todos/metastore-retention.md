# Metastore history retention

**Status** Investigating, 2026-11-28. A completed mutation receipt, a closed session, a completed work item and a retired group serve different replay or fencing purposes. Each needs a measured lifetime and retention rule. [Audit evidence](../discussion/blob-correctness-review.md#metadata-grows-after-reclamation)

| Progress | Observation |
|---|---|
| Reviewed storage paths | Maintenance drops ready and expiry index entries and removes retired Blob mappings. Corresponding decision, session, work and group records remain. |
| Measured a common request | The second healthy Sync trial recorded 32 new decisions for 32 repeated barriers. [Versioned Sync results](../benchmarks/blob-sync.md) |

Measure retention in a sustained MySQL run with a fixed live set. Track rows and bytes by record type, reclaim completion and the age of pending work. Before adding removal, define the safe replay window and verify late operation retries, late creation and cleanup results across MS restarts.
