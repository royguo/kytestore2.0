# Concurrent reads and a single writer on one Chunk: isolated A/B tests

Archived on 2026-11-16. The daily report lists the revisions, storage media and raw measurements for each run. [Daily benchmark record](README.md)

This round focuses on the latest business model: **Single Chunk is usually written sequentially by a single path. The focus is on improving the ability to read multiple Chunks simultaneously, and ensuring that the reader does not wait for the entire Chunk to be written when the writer is waiting for IO.** We will not continue to optimize multi-write competition.

## Changes under test

- Before: The new hash LocalKV and accelerated CRC have been adopted. The Server uses the same per-Chunk Photon mutex for serializing read and write operations.
- After reading, the writer mutex is not acquired. The length of the published data is captured first, and the old tail required is copied before any historical page IO yield occurs. The writer retains the old tail and waits for the old tail pages that are in transit and not yet protected to be read before overwriting the physical tail page. The waiting direction is such that the writer waits for the old readers, not the reader waiting for the writer.
- Tail snapshot prevents the writer from filling up/overwriting old tail pages, and when the reader verifies data at the old length, it may encounter inconsistent pages. If a failure/fence occurs, an error will be reported externally, and no partial successful data will be returned.
- Page format, CRC algorithm, SDK protocol, Photon owner, and IO backend remain unchanged. There is no request-by-request metadata synchronization, nor is there any additional persistent ACK guarantee.

## Correctness checks

The independent release of the full set of **12/12 passed**. In `photon_read_snapshot_test.cc`, GateFS is used to deliberately pause IO, rather than relying on random scheduling to potentially overwrite competitors:

1. After the old 2048B tail is filled by the writer, the next page writing is paused. The old range reader must return correct data before the writer finishes.
2. When the writer is loading old tail data, the later reader can still complete first.
3. When the reader is in transit and reading an old tail, the writer waits for it to be protected before overwriting. The tail containing the tail is pinned before the read operation on the historical page IO.
4. Concurrent write failures/read verification failures will trigger a fence, and the old reader cannot bypass the effective fence, nor can the old state be reverted to the new length.
5. RPC layer 16 connection read proves that there are multiple concurrent file reads, not just a memory interface without locks.

There were a total of 72 performance A/B tests. **1,020,000 requests were all successful, including 984,000 reads and 36,000 writes, with 0 conflicts and 0 unexpected errors.** The content was verified byte by byte, and the final length matched the successfully added quantities. The benchmark limited owner trace check passed. Evidence of actual CQ thread ownership can still be found in [Dedicated audit](photon-owner-audit.md).

## Method and scope

The experiment is conducted in a setup of three cycles, with AB/BA/AB sequences. Other engineering threads are paused during compilation/testing. The release version uses GCC C++20, O_DIRECT, and Photon epoll/native AIO. The SDK/Server TCP loopback remains within the same process and owner. The host's CPU/disk resources and cache are uncontrollable, and this is not a test at the physical server's limit.

Each use case has a new Chunk, with a pre-written size of 64KiB, 4096B per request, and 1000 requests per connection.

| Test case | Read range | I/O pattern and notes |
|---|---|---|
| history | Fixed offset=0 | Two complete historical physical pages. Before/after same |
| tail | Fixed offset=61440 | One complete historical page + 96B hot tail. No writer |
| one-writer | 1 writer added, 1/8/32 readers with fixed offset = 0 | Historical page read pattern unchanged; 2/9/33 connections |
| one-writer-tail | 1 writer added, 1/8/32 readers reading the last 4096B before the current client knows the ACK length | Dynamic offset. Verifying the original s prefix with the added a content |

In the dynamic tail scenario, the access policies are the same before and after, but the scheduling timing changes the proportion of requests corresponding to the tail page and cache hits. **Not exactly the same physical IO trajectory for each request** Therefore, pure read history operations and one-writer fixed history areas are more suitable for isolating the benefits of the concurrency mechanism. The dynamic tail is used to verify the consistency between the actual access policies and the data.

Each connection is a closed-loop with a fixed number of requests. The completion times of reader and writer may differ within a limited period. Mixed throughput refers to the total number of requests per entire window, not the read/write QPS that stabilizes at saturation until an infinite duration. The CPU includes SDK, Server, CRC, content verification, and coroutine scheduling; 100% equals one core. RSS is the peak value of the process lifecycle.

The result is the median of three times. P99/p999 are the medians of the percentiles for each run, not the combined histogram. A single reader has only 1000 samples, so p999 is close to the maximum value and cannot be used as part of the SLA.

Reproduction

```sh
tests/experiments/archive/run-reader-ab-bench.sh BEFORE_BUILD AFTER_BUILD OUTPUT_DIR
python3 tests/benchmarks/summarize.py OUTPUT_DIR/before
python3 tests/benchmarks/summarize.py OUTPUT_DIR/after
```

The environment/binary fingerprint and original CSV are located at `tests/benchmarks/results/2026-11-16-read-ab/`.

## Read-only results

| Read range | Readers | Successful ops/s, before → after | Factor | Read P99 (ms), before → after | Read P99.9 (ms), before → after |
|---|---:|---:|---:|---:|---:|
| history | 1 | 4,347 → 5,039 | 1.16× | 1.200 → 0.694 | 2.580 → 1.559 |
| history | 8 | 3,084 → 17,915 | 5.81× | 7.261 → 1.255 | 22.123 → 2.277 |
| history | 32 | 3,237 → 12,158 | 3.76× | 18.588 → 5.709 | 73.562 → 8.147 |
| tail | 1 | 8,572 → 9,142 | 1.07× | 0.886 → 0.489 | 1.511 → 1.067 |
| tail | 8 | 6,053 → 30,829 | 5.09× | 3.766 → 1.167 | 17.814 → 2.507 |
| tail | 32 | 6,830 → 30,293 | 4.44× | 11.130 → 3.320 | 31.976 → 5.129 |

## One writer with multiple readers

Here, the number of writers is fixed at 1. The number of readers does not include writers. The throughput is calculated as the total number of successful read and write requests.

| Read range | Readers | Total successful ops/s, before → after | Factor | Read P99 (ms), before → after | Read P99.9 (ms), before → after | Write P99 (ms), before → after |
|---|---:|---:|---:|---:|---:|---:|
| one-writer | 1 | 2,955 → 5,954 | 2.02× | 2.539 → 1.273 | 3.561 → 3.447 | 2.460 → 1.272 |
| one-writer | 8 | 2,873 → 11,039 | 3.84× | 8.675 → 1.954 | 16.903 → 2.747 | 8.500 → 1.177 |
| one-writer | 32 | 3,690 → 19,654 | 5.33× | 20.397 → 4.577 | 27.623 → 7.721 | 20.207 → 3.841 |
| one-writer-tail | 1 | 3,194 → 6,024 | 1.89× | 3.178 → 1.275 | 7.300 → 2.663 | 3.187 → 1.614 |
| one-writer-tail | 8 | 5,180 → 12,096 | 2.34× | 4.362 → 3.170 | 27.514 → 5.157 | 4.195 → 3.846 |
| one-writer-tail | 32 | 4,532 → 22,128 | 4.88× | 16.796 → 5.405 | 95.942 → 7.651 | 17.188 → 6.761 |

The number of writes to p999 and the number of successful writes are detailed in the CSV file. The reader does not hold a lock on the entire chunk, so the writer does not need to wait for the entire historical area to be read. However, both parties still compete for the same disk and the owner's CPU. **Not waiting for software write locks does not mean that read latency is completely unaffected by write I/O.**

## CPU, memory and contention

| Test case | CPU %, before → after | Peak RSS (KiB), before → after |
|---|---:|---:|
| history, 8reader | 23.7 → 58.5 | 4,408 → 4,412 |
| history, 32reader | 28.0 → 58.2 | 6,200 → 6,460 |
| tail, 32reader | 38.7 → 82.4 | 6,196 → 6,460 |
| one-writer, 32reader | 29.4 → 70.3 | 6,456 → 6,716 |
| one-writer-tail, 32reader | 40.9 → 72.6 | 6,456 → 6,712 |

Concurrency advancement allows the owner to switch from waiting for a single serial I/O to handling more ongoing I/Os. An increase in CPU utilization does not mean that each request becomes more expensive. Data still does not support unlimited increase in concurrency:

- The throughput of 32 readers in the new history was **20.22k, 12.16k, 10.07k/s**, with fluctuations of about 2 times. The median value was even lower than 8 readers. The original data is retained; 8 or 32 cannot be considered as the optimal values for production.
- When the number of readers increases from 8 to 32, the throughput remains roughly the same. The p99 value increases, indicating that it is necessary to control the in-flight I/O and queuing length.
- In write-many-read scenarios, there is competition between CPU and disk for submission/completion delays. In some hybrid cases, the total throughput is higher than in pure read scenarios, which does not prove that "writing can improve reading." The completion stages of different requests, dynamic tail hits, and cloud disk noise all affect short-term measurements.
- The OS voluntary/non-voluntary context-switching has been recorded, but it does not represent the count of photon fiber switching. It does not indicate requests being migrated to other OS threads. No perf/ptrace sampling has been obtained, so an exact percentage of unmeasured hotspots cannot be provided.

## Conclusions and next steps

In this round, two independent facts have been verified: **Deterministic testing demonstrates that when write I/O is suspended, the old range reader can return first. The read throughput/ latency in the real SDK link is significantly improved compared to the serial model of the entire chunk.** The business model with a single Chunk and single Writer does not require further optimization for multi-Writer competition.

The next step should continue to maintain the current layout and the semantics without read-write mutual exclusion. Test controlled IO depth/batch continuous page IO, long-term operation with a large working set, and independent client processes. Pay special attention to read p99/p999 and writer progression, and avoid filling the disk queue with excessive read concurrency.
