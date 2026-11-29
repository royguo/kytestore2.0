# Lightweight Blob Sync

**Status** First-Sync scheduling deferred on 2026-11-29. Repeated Sync shipped in `23a3552`. [Public contract](../publish/sdk.md) · [Versioned measurements](../benchmarks/blob-sync.md)

| Progress | Observation or decision |
|---|---|
| Measured on the d9baad1 working tree | For 4 KiB writes on 8+3 UAW, the first Sync sent 14 barriers for four nonempty units (P50 4.324 ms). An unchanged repeat sent zero CS requests and still took 3.760 ms. The next Append created 14 Chunks and took 25.790 ms versus 0.699 ms for the following Append. Two loopback clusters shared one virtual block device. |
| Deferred after measurement | Keep the present barriers, MS publication and group rotation. Measure call frequency and pair Sync with its following Append when profiling real clients. |
| Repeated Sync, `23a3552` | Once this handle has obtained a certificate, MS can confirm the same writer and boundary in one read-only transaction. A nonempty Append invalidates the local certificate. The first barrier and recovery from a lost acknowledgement use the full path. [SDK path measurements](../benchmarks/blob-foreground.md#accepted-sdk-paths) |
| First cross-group Sync, experimental `4390079` | When earlier groups lacked Seal receipts, a hint after the transaction woke the existing physical worker at most once per MS per 50 ms. After three rotations, first-Sync P50 fell from 408 to 227 ms and P95 from 932 to 411 ms. Waking on every rotation also increased boundary Append latency. [Experiment and samples](https://github.com/royguo/kytestore2.0/blob/68966c4f5c22b2fe528ac249c21f6613a6b14e0a/docs/benchmarks/blob-foreground.md#sdk-api-paths) |

Reopen the first-Sync change if deployment traces attribute a material part of first-Sync latency to the worker's polling delay. Compare concurrent read and Append tails at realistic rotation rates and keep the same required Seal receipts. The separate proposal to move successor creation out of a boundary Append is tracked under [SDK writers](sdk-writers.md#preparing-one-successor-group).

Another possible experiment is to derive the exact nonempty barrier set on both SDK and MS. A synchronized partial physical page can be overwritten by a later Append on the same unit. Reusing it would require proving that the acknowledged prefix survives a torn later write across restart and takeover. Verify published bytes with an independent reader.
