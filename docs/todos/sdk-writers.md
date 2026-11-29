# SDK writer leases and group rotation

Both proposals were deferred on 2026-11-29 against `main@5281f7e`.

## Lease renewal

One SDK thread checks live writers and renews due sessions with MS. The experimental timer in `300a3a6` counted the time spent renewing toward the one-second interval, with at least 20 ms between passes. At 256 writers and a four-second lease, Append conflicts fell from 18/768 to 0/768. The median renewal RPC count over the complete workload rose from 1,540 to 2,008. With the default 60-second lease both versions passed 256/256 Appends, Closes and readbacks. [Measurements](https://github.com/royguo/kytestore2.0/blob/68966c4f5c22b2fe528ac249c21f6613a6b14e0a/docs/benchmarks/blob-foreground.md#many-live-writers-in-one-sdk)

Reopen if healthy writers lose leases at representative handle counts and configured lease durations. Measure the time one renewal pass takes, the renewal RPC rate and MS write latency. Each writer still needs its own confirmed lease grant.

## Preparing one successor group

The experiment staged MS Prepare and parallel CS Create during an idle gap after the current group filled. A two-copy boundary Append fell from 39.64 to 13.44 ms when the candidate was ready. Including staging, the median was 35.81 ms. Total elapsed time changed by less than 10% across Replica, EC_AW and EC_UAW. A 64 MiB replicated group spans 16,384 consecutive 4 KiB Appends. [Measurements and diagnostic patch](https://github.com/royguo/kytestore2.0/blob/68966c4f5c22b2fe528ac249c21f6613a6b14e0a/docs/benchmarks/blob-foreground.md#overlap-visibility-and-foreground-rotation)

Reopen if boundary Append latency matters at the production group size. Measure continuous writers as well as writers with idle gaps, and count the unused candidates. Limit speculative ownership to one private candidate per writer. The first nonempty Append that needs the successor would publish it. A clean Close should let MS retire an unused candidate in the writer-close transaction. An already submitted Commit with an uncertain outcome still needs reconciliation. Verify Close during physical creation, lost Create replies, writer expiry and eventual UID-bound cleanup. [SDK activation and Close](../../src/sdk/blob_io.cc) · [MS retirement](../../src/metaserver/lifecycle.cc) · [Interrupted physical creation](../publish/metaserver.md#interrupted-physical-creation)
