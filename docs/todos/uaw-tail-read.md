# Small reads from a degraded UAW tail

**Status** Deferred, 2026-11-28. This concerns a short read from a partial stripe while its preferred data unit is unavailable. Healthy aligned reads and complete-stripe reconstruction have separate paths. [Versioned recovery trials](../benchmarks/uaw-tail.md#uaw-scenario-matrix) · [Read policy](../../src/sdk/blob_recovery_read_planner.cc)

| Progress | Observation or decision |
|---|---|
| Tested on the d9baad1 working tree | With 508 KiB written in 4 KiB calls on 8+3, changing donor order cut CS traffic for a verified 4 KiB read from 1,882 to about 972 KiB with D0 offline. With another slow data donor, traffic rose from 1,660 to 1,921 KiB. |
| Deferred after the scenario matrix | Keep the current production source order. An experimental donor order that wins for one missing disk has a measurable cost with a second slow or inconsistent source. |

Reopen when workload counters justify the combination of a partial stripe, unavailable data and small reads. Test healthy reads, one missing data unit, a second slow donor and an intact frame with content inconsistent with the published digest. Compare CS bytes, P99, deadline consumption and exact returned bytes on the same fixtures before proposing a policy change.
