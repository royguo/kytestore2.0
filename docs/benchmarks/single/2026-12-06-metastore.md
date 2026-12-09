# Single-host MetaStore transactions

On December 6, 2026, two in-process MetaServer instances exercised PostgreSQL 17.12 through the server adapter and FoundationDB 7.4.8 through a benchmark adapter. Release build `25e0e77` used Clang and libc++. Placement and physical ChunkServer responses came from fixtures. Service transactions called real databases with durable local commits and a fresh catalog per trial. The machine had a four-core CPU quota and a 32 GiB memory limit. Both engines used the same local filesystem, took turns running and used 128 MiB of configured database cache.

| Operation at eight concurrent callers | Calls per round | PostgreSQL calls/s | FoundationDB calls/s |
| --- | ---: | ---: | ---: |
| Create a named Blob | 256 | 5,929 | 3,649 |
| Open a published Group mapping | 4,096 | 5,138 | 11,561 |
| Close a writer and publish two three-replica Groups | 256 | 672 | 1,318 |
| Claim and confirm one Seal | 256 | 631 | 420 |
| Mix of 50% opens, 25% creates and 25% Seals | 4,096 | 2,022 | 1,317 |

Values are medians of three measured rounds after one discarded round. The full campaign completed 64,512 measured logical operations across both databases. Checks covered name and operation replay, map and EOF publication, unique tickets and durable per-replica confirmation.

In the longer mixed run, a completed Seal required an average of 1.38 application retries on PostgreSQL and 5.74 on FoundationDB. The P99 for this part of the workload was 39.22 ms and 82.87 ms, respectively. The comparison covers a small hot catalog and a single durable copy. The FoundationDB adapter used an ordered ready index and optimistic transactions. The server backend configuration is documented separately. [MetaStore configuration](../../design/metastore.md)

Subsequent experiments measured queue contention, durable commit latency and named Blob creation across 8, 32 and 64 callers. [Results, evidence and reproduction steps](2026-12-06-metastore-experiments/README.md)
