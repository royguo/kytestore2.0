# Lightweight Blob Sync

**Status** Deferred, 2026-11-28. The public Sync and reader-visibility contract stays in force. The relevant cost is what the caller pays both at Sync and at its next Append. [Public contract](../publish/sdk.md) · [Versioned measurements](../benchmarks/blob-sync.md)

| Progress | Observation or decision |
|---|---|
| Measured on the d9baad1 working tree | For 4 KiB writes on 8+3 UAW, the first Sync sent 14 barriers for four nonempty units (P50 4.324 ms). An unchanged repeat sent zero CS requests and still took 3.760 ms. The next Append created 14 Chunks and took 25.790 ms versus 0.699 ms for the following Append. Two loopback clusters shared one virtual block device. |
| Deferred after measurement | Keep the present barriers, MS publication and group rotation. Measure call frequency and pair Sync with its following Append when profiling real clients. |

If reopened, first test a repeat at an already certified EOF with current lease fencing and correct reconciliation after a lost reply. Separately test deriving the exact nonempty barrier set on both SDK and MS. A synchronized partial physical page can be overwritten by a later Append on the same unit. Reusing it would require proving that the acknowledged prefix survives a torn later write across restart and takeover. Measure these alternatives separately with an independent reader verifying the published bytes.
