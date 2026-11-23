# Append with a cached local instance UID

On 2026-11-22 at 14:23 CST, the Release Chunk SDK and ChunkServer ran over Photon TCP loopback with an SPDK AIO image on `/data00` (ext4, `/dev/vdb`, Linux 5.15.120.bsk.3-amd64). The working tree was based on `bd095cf` and used wire v12 and Client ABI 5. The benchmark executable SHA-256 was `7f0bb258a98ae46ae2fe29a1b99dd7afa2dfaced385987fcce3ba1a982b8e9a6`. The Client library SHA-256 was `d83d151f2525dc0c1d626e46f8cda08ed2ddf6c96d1fec932e42a015fdd6f0d2`.

Four application threads used four connections and four independent chunks. Each thread issued 128 Appends followed by 128 Reads. The fixture cached each UID before timing and checked the read data and append offsets. Each payload size had one warmup and three measured trials, with process affinity 8–13 and metrics sampling every 64 requests. The benchmark uses a volatile lifecycle fixture. [Benchmark](../../../tests/benchmarks/chunkserver_bench.cc) · [Runner](../../../tests/benchmarks/run.py)

| Payload | Operation | Median throughput (MiB/s) | P99 latency across the three trials (ms) | Business RPCs / SPDK data submissions per trial |
|---|---|---:|---:|---:|
| 4 KiB | Append | 21.17 | 1.219–1.498 | 512 / 512 |
| 4 KiB | Read | 27.37 | 0.919–1.246 | 512 / 512 |
| 64 KiB | Append | 189.33 | 2.477–2.953 | 512 / 512 |
| 64 KiB | Read | 170.21 | 2.484–2.598 | 512 / 512 |

Each of the 6,144 measured calls issued one business RPC and one SPDK data submission. The counters recorded zero admission retries. The submission count measures the Blobstore data path. A device can split a submission internally. [Individual trials](../../../tests/benchmarks/results/2026-11-22-rpc-tracing/uid-v12.csv)
