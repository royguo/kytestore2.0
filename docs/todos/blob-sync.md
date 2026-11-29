# Lightweight Blob Sync

**Status** Repeated Sync shipped on 2026-11-29. First-Sync scheduling and post-Sync Append remain under review. [Public contract](../publish/sdk.md) · [Versioned measurements](../benchmarks/blob-sync.md)

| Progress | Observation or decision |
|---|---|
| Measured on the d9baad1 working tree | For 4 KiB writes on 8+3 UAW, the first Sync sent 14 barriers for four nonempty units (P50 4.324 ms). An unchanged repeat sent zero CS requests and still took 3.760 ms. The next Append created 14 Chunks and took 25.790 ms versus 0.699 ms for the following Append. Two loopback clusters shared one virtual block device. |
| Deferred after measurement | Keep the present barriers, MS publication and group rotation. Measure call frequency and pair Sync with its following Append when profiling real clients. |
| Repeated Sync, `23a3552` | Once this handle has obtained a certificate, MS can confirm the same writer and boundary in one read-only transaction. A nonempty Append invalidates the local certificate. The first barrier and recovery from a lost acknowledgement use the full path. [SDK path measurements](../benchmarks/blob-foreground.md#accepted-sdk-paths) |

For the first cross-group Sync, evaluate earlier scheduling of pending Seal work against the latency of concurrent readers and writers. Separately test deriving the exact nonempty barrier set on both SDK and MS. A synchronized partial physical page can be overwritten by a later Append on the same unit. Reusing it would require proving that the acknowledged prefix survives a torn later write across restart and takeover. Verify published bytes with an independent reader.
