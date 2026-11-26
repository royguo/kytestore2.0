# RPC CRC32C and large I/O verification

Archived on 2026-11-17. The daily report lists the revisions, storage media and raw measurements for each run. [Daily benchmark record](README.md)

On 2026-11-17, three sequential comparison rounds ran on the same host using uncommitted project changes. The archive records the raw logs, CSVs and binary SHA256 values. The old path used the preserved executable and Client `.so`. The new server supported only wire v3. The comparison used the old binary to exercise the previous protocol. The temporary baseline directory also retained the original CRC source. [Artifacts and provenance](../../../tests/benchmarks/results/2026-11-17-rpc-crc/provenance.json)

## CRC microbenchmark

The first fixed CPU allowance is 4 KiB / 1 MiB / 16 MiB / 64 MiB. For each round, a total of 512 MiB is scanned per case. The scanning is performed in an alternating before/after order. Each time an input byte is changed, the checksum is updated. All identical input values have consistent checksums. This implementation combines the old accumulator with SSE4.2 and the new accumulator with + GF(2), without changing the polynomial or disk format.

| Data length | Old median throughput (MiB/s) | New median throughput (MiB/s) | Ratio |
|---|---:|---:|---:|
| 4 KiB | 6037.8 | 20394.2 | 3.38× |
| 1 MiB | 5651.1 | 20813.4 | 3.68× |
| 16 MiB | 5606.1 | 15860.0 | 2.83× |
| 64 MiB | 5572.2 | 15451.7 | 2.77× |

64 MiB, approximately 4.14 ms per CRC operation. This is a micro benchmark and cannot replace network or disk throughput. Portable/hardware distribution uses independent reference vectors, random seeds, offset addresses, 768/3072 byte parallel boundaries, incremental splicing, and differential testing with 64 MiB data. The `-march=native` option was not enabled for the entire process.

## End-to-end path

The real SPDK malloc Blobstore, the server allocates one CPU, while the client/invocation threads use the remaining CPUs. Each read-back operation and automatic offset are verified. There are three rounds with 27 independent processes and 54 RPC results. This is the A/B comparison of the entire modification, including the addition of frame CRC, disk CRC acceleration, SDK allocation reuse, and changes in sending and receiving collaboration. It is not possible to attribute all changes to the CRC algorithm. The unit is MiB/s, and the median value of the three rounds is taken.

| Scenario | Old | New | Change |
|---|---:|---:|---:|
| 32 Chunk / 64 KiB append | 1347.5 | 1564.7 | +16.1% |
| 32 Chunk / 64 KiB read | 1602.1 | 1911.4 | +19.3% |
| 32 Chunk / 1 MiB append | 1711.0 | 1950.9 | +14.0% |
| 32 Chunk / 1 MiB read | 1712.3 | 2123.5 | +24.0% |
| Automatic aggregation and append for single Chunk / 64 KiB | 1549.0 | 1298.2 | **-16.2%** |
| Read for single Chunk / 64 KiB | 1586.7 | 1730.7 | +9.1% |

The rollback of single chunk aggregation writing must be retained: adding full-frame processing and scheduling will incur costs, and their contributions are not isolated this time. It cannot be claimed that the improvement in multiple chunks will improve all workloads.

New large request tests for the new version: 4 MiB (8 call threads) append/read 1202.0/1870.6 MiB/s, 16 MiB (2 threads) 957.4/850.0, 64 MiB (1 thread) 778.1/610.7. These large request samples are small in number, and the number of call threads varies. They are used to confirm the link, but should not be used to derive the optimal IO size or P99 SLA.

Three additional mixed-load runs used two channels in one SDK, issuing 16 reads of 64 MiB alongside continuous 4 KiB reads. The runs completed 1641/1853/1961 small reads while the large reads were in progress. Small-read P99 was 2.570/2.538/2.613 ms. Median large-read latency was about 42 ms. All three final runs recorded 0 Busy retries. An initial run received a valid Busy response, preserved in `mixed-before-busy-backoff.log`. The harness subsequently retried only Busy and included its count and wait time in the results. It did not retry CRC, Unknown or I/O errors. The fixed latency-based admission feedback could still return Busy under large I/O. Accepting I/O above the soft limit remained subject to resource and admission limits.

## Copies and resource limits

- CRC is calculated based on incremental reception of segments, without concatenating payloads. Within a single owner, CPU resources are allocated for collaboration every approximately 1 MiB.
- SDK Read directly uses the final string after reservation. Reused space for repeated reads of the same size avoids secondary reception buffering and clearing.
- Server Append does not clear the reception buffer. Storage is not performed until network CRC is completed.
- The default size for in-transit budgets for both client/server is 256 MiB each. The billing amount is calculated as `2*length+8192`. Permanent budget exceeded and temporary busy conditions are handled separately.
- TCP kernel replication, page format encapsulation/decapsulation, C Read that requires failure to maintain the original buffer still retains replication.
- The results of malloc do not represent physical NVMe performance. Actual read and write tests with SPDK AIO show 16/64 MiB.

Reproduction

```sh
python3 tests/experiments/archive/run-rpc-crc-bench.py BEFORE_FULL_BINARY_DIR AFTER_BUILD OUTPUT
LD_LIBRARY_PATH=AFTER_BUILD:LIBAIO_LIB AFTER_BUILD/kyte_spdk_mixed_bench
```

The old baseline is a temporary artifact of `/tmp/kytestore-pre-rpc-crc`. The path and SHA are recorded in the provenance. It cannot be reconstructed using the current HEAD, as multiple rounds of implementation have not been committed yet.

## Follow-up profiling

History -16.2% of the five rounds of retesting, current control variable experiments, and hierarchical evidence have been added to [I/O stage timing and cost attribution](io-layer-performance.md). The historical records are retained, and the samples from that time are not rewritten with subsequent results.
