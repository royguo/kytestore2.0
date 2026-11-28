# EC encoding and UAW tail protection

## Current writer

The SDK splits an EC stripe into `k` equal data fragments of `f` bytes. For each of the `m` parity rows it uses the existing GF(256) Cauchy coefficients. In an ISA-L build the writer expands the coefficients once per geometry and keeps the table in its handle budget. The table takes `32*k*m` bytes, or 768 bytes for 8+3. A full stripe uses one multi-output encode. If the cached prefix ends inside a fragment, two contiguous column ranges let ISA-L borrow both input buffers. EC_AW and EC_UAW use this path. [Writer](../../src/sdk/stripe_encoder.cc) · [Cauchy coefficients](../../include/kyte/protocol/rs_field.h)

For an incomplete UAW stripe, a short Append within one fragment can duplicate its bytes into each redo unit. Crossing a fragment boundary or exceeding the retained redo window selects a snapshot. The snapshot accumulates the contributions of the visible input spans into zero-initialized parity. The reader can use this as a formal parity equation with zero contributions beyond the selected EOF. The SDK still requires the write receipts before advancing the acknowledged tail. Sealing, takeover, degraded reads and repair use the same version, digest and redo representation. [Writer acknowledgement](../../src/sdk/blob_io.cc) · [Redo record](../../include/kyte/protocol/uaw_redo.h) · [Tail verification](../../src/metaserver/tail_verification.cc)

## Candidate 1. MIX for a two-fragment Append

Suppose the Append supplies `a` bytes at the end of one data fragment and `b` at the beginning of the next. Pair the common `min(a,b)` bytes using a two-input MDS code with one output per redo unit. Duplicate the excess bytes from the longer fragment on every redo unit. Each redo body then takes `max(a,b)` bytes. For example, a 6 KiB Append starting at byte 61 KiB in a stripe with 64 KiB fragments adds 3 KiB to each of two fragments. Three current snapshot bodies total 192 KiB. Three MIX bodies would total 9 KiB, provided the previous redo window can be retained.

The proposed selection rule requires exactly two fragments, a smaller body than a snapshot, and enough space in the existing bounded redo window for the body and trailer. A snapshot resets the window when this test fails. MIX encodes two ranges at different column offsets, so a degraded reader must combine the surviving data spans and independent MIX rows for that record. The current reader turns a whole redo window into a single formal parity row. A MIX implementation needs a versioned record and a range-aware decoder shared by SDK degraded reads, MS takeover verification and sealed repair. Bind the record to the existing group, placement revision, writer epoch, version and tail digest. Reject gaps, invalid lengths and insufficient source rank before exposing bytes. [Current window decoder](../../include/kyte/protocol/uaw_tail.h)

The original experiment appended 21 MiB at each fixed request size with 8+3 UAW, 64 KiB fragments, a 512 KiB stripe, the two-fragment window and a 119-byte trailer. All six baseline redo totals matched that encoder. MIX totals model the proposed selection rule and assume the same trailer size.

| Append size | Baseline redo bytes | Proposed MIX redo bytes | Reduction in redo traffic |
|---|---:|---:|---:|
| 3 KiB | 139,190,394 | 122,847,354 | 11.74% |
| 4 KiB | 113,897,070 | 113,897,070 | 0% |
| 7 KiB | 124,423,074 | 109,437,858 | 12.04% |
| 16 KiB | 101,619,630 | 101,619,630 | 0% |
| 64 KiB | 57,907,710 | 57,907,710 | 0% |
| 512 KiB | 0 | 0 | No redo |

Run `python3 tests/experiments/uaw_redo_geometry.py --baseline-window` to reproduce the table. The default uses the current layout-derived window. The model counts redo payloads and trailers across all three redo units. Data writes, formal parity writes, CS page framing, RPC latency and device traffic have separate costs. Mixed request sizes and nonzero starting offsets change the rate of eligible crossings. [Experiment](../../tests/experiments/uaw_redo_geometry.py)

## Candidate 2. Early formal parity in the last data fragment

With `(k-1)*f+u` bytes present, where `0<u<f`, every data fragment has bytes in columns `[0,u)`. These columns are final and can be appended to the formal parity Chunks. The first `k-1` fragments still need redo protection for their suffix `[u,f)`. A last-unit (LU) redo record encodes those suffixes with a `(k-1)+m` code. A later Append writes only newly completed columns to formal parity. Skipping a new redo is safe only when the acknowledged window and the new formal prefix together cover the new tail under the stated failure budget.

For 8+3 and 64 KiB fragments, consider an empty stripe followed by Appends of 480 and 32 KiB. The current writer sends 192 KiB of snapshot bodies, then 192 KiB of formal parity. The proposed first step sends 96 KiB of formal parity and 96 KiB of LU redo. The second sends the remaining 96 KiB of formal parity. Total protection payload falls from 384 KiB to 288 KiB for that pair. The first step adds three formal-parity destinations to its fan-out. Extra small RPCs and page writes can outweigh the saved bytes. The opportunity is confined to the final data fragment of an incomplete stripe.

The current proof's `parity_prefix` identifies complete stripes in Blob order. An early formal prefix counts columns *within* the next stripe. Add an explicit byte count for that prefix to the versioned write proof and read cut. Publish a cut only after it proves enough independent sources for both column ranges at the same version. Reader reconstruction, Sync, Freeze/takeover, Seal, repair and redo reclamation must interpret those two ranges identically. A longer physical parity or redo unit after a lost acknowledgement is insufficient evidence to publish a longer cut. [Read and write proofs](../../include/kyte/meta/types.h) · [Freeze quorum](../../src/metaserver/frozen_quorum.cc) · [Read mapping](../../src/metaserver/read_map.cc)

## Decision

Defer MIX and retain the existing same-handle write coalescing. The window study uses a serial writer that waits for every acknowledgement. [Handle batching](../../src/sdk/blob_handle.h)

The following historical comparison starts at offset zero with 8+3 UAW, 64 KiB fragments, a 512 KiB stripe and a 119-byte trailer. Both the two-fragment and four-fragment limits include one additional trailer. Each full stripe contributes 512 KiB of data and 192 KiB of formal parity. Add the body and trailer of each record on all three redo streams, then divide by the application's bytes. These ratios describe SDK-to-CS payload and exclude RPC framing and device writes. [Encoder rule](../../src/sdk/stripe_encoder.cc) · [Baseline model](../../tests/experiments/uaw_redo_geometry.py)

| Serial workload | Fragment crossings that trigger a snapshot | Snapshots triggered solely by the window, two / four fragments | Total write ratio, two / four fragments |
|---|---:|---:|---:|
| 128 Appends of 4 KiB, one stripe | 0 | 6 / 2 | 6.55× / 5.14× |
| 512 Appends of 5 KiB, five stripes | 28 | 6 / 0 | 6.78× / 6.36× |

The 5 KiB run spans a full cycle of request and stripe boundaries. A larger window leaves the 28 crossing-triggered snapshots in place. It also increases the maximum redo bytes a degraded reader or successor writer may need from a source. The live comparison measures this trade-off on a nearly full tail with one missing data unit. [Live measurements](../benchmarks/uaw-tail.md#uaw-redo-window) [Degraded read](../../src/sdk/blob_reader.cc) · [Freeze probe](../../src/metaserver/chunk_control.cc) · [Repair source reads](../../src/client/repair_sources.cc)

Consider early formal parity when the workload frequently writes part of the final fragment and the saved redo justifies the extra parity RPCs. A protocol change needs byte-identical reconstruction at every supported failure count, including lost acknowledgements, stale epochs, takeover and readers pinned to the preceding cut.

### Layout-derived window for aligned Appends

Derive the per-redo-stream limit from the group's immutable UAW geometry. Let `S` be the logical stripe size, `F = S / k` the fragment size, `m` the number of redo streams and `T` the trailer length in bytes. Replicated and aligned EC groups have no redo window.

```text
baseline = 2 * F + T
target   = S + ceil(S / 4096) * T
window   = min(target, baseline + floor(2 MiB / m))
```

The target allows up to one trailer per 4 KiB of input. For a stripe starting at zero with a 4 KiB-aligned fragment size, serial 4 KiB requests can reach stripe closure entirely with deltas when the recovery budget permits. Each incomplete Append still writes its data and the required redo. A larger 4 KiB-aligned request can cross a fragment and trigger a snapshot. Full-stripe writes emit formal parity directly.

The internal budget lets a recovery pass fetch at most 2 MiB of **additional** window bytes across all redo streams relative to the two-fragment baseline. This bounds the cost for wide layouts and retains room for deltas after a large snapshot. Retries, data-unit reads, decoder scratch space and concurrent recoveries have separate costs. The default 8+3 layout permits a 539,520-byte window per redo stream. The physical redo Chunk capacity remains a separate admission limit. [Encoder and recovery measurements](../benchmarks/ec-encoding.md#isa-l-encoder--redo-window-size-and-tail-recovery)

UAW layout 2 shares this rule across the writer, degraded reader, freeze probe, tail verification and repair. MS checks the writer's proof before publishing its cut. The KUR1 record fields and CRC cover the same bytes. [Window policy](../../include/kyte/protocol/uaw_redo.h) · [Tail verification](../../src/metaserver/tail_verification.cc) · [Repair](../../src/client/repair_sources.cc)

### Closing a partial UAW group today

A clean writer Close sends its acknowledged progress to MS. MS publishes the logical EOF and schedules each unit to seal at its confirmed physical end. If the writer disappeared or reported an unresolved Append, MS freezes the group and uses the available evidence to select the recoverable EOF. An incomplete stripe keeps its tail proof and redo window in both paths. The successor writer starts a new group at the adopted Blob EOF. For example, a group ending at 508 KiB of a 512 KiB stripe retains those 508 KiB and the redo needed to recover them. [SDK Close](../../src/sdk/blob_io.cc) · [Seal decision](../../src/metaserver/lifecycle.cc) · [Lease closer](../../src/metaserver/lease_closer.cc)

Zeroes in the parity calculation represent unwritten bytes beyond the logical EOF. Closing the writer does not submit these bytes to the data units or issue a final parity write. A stripe completed by application data has full formal parity. Its read map omits a tail proof, while the current Seal path still seals historical redo units at their recorded ends. Physical reclamation is a separate operation. [Parity encoder](../../src/sdk/stripe_encoder.cc) · [Read map](../../src/metaserver/read_map.cc)
