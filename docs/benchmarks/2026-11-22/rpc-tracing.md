# Per-request slow tracing on SPDK AIO

On November 22, 2026, the Release Chunk SDK and ChunkServer ran on loopback TCP against direct-I/O SPDK AIO images on `/data00` (ext4 on `/dev/vdb`). The build used wire v13, Client ABI 5 and the working tree based on main at `bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63`. Fault injection was disabled. The benchmark and Client library fingerprints, kernel, configuration and start/end times are recorded with the results. [Run metadata](../../../tests/benchmarks/results/2026-11-22-rpc-tracing/run.json)

Four producers on four connections appended to four independent chunks, then read and verified the bytes. The owner and clients shared the affinity set 8–13 on an Intel Xeon Platinum 8582C. The benchmark uses a volatile lifecycle fixture and measures the SDK, TCP, server, page handling and spdk blob data IO. Each traced call received its own ID and a 60,000 ms threshold, enabling stage timing while keeping summary output quiet. Each configuration had five measurements, each preceded by one untimed warmup. The order alternated within pairs. Both sides sampled aggregate metrics every 64 requests.

## Short trials

From 14:44:11 to 14:44:34 CST, each producer issued 128 operations per phase. The entries below are medians across the five trial throughputs and the five within-trial P99s. Each cell lists tracing off followed by tracing on. [Individual trials](../../../tests/benchmarks/results/2026-11-22-rpc-tracing/short-trials.csv)

| Payload | Operation | Throughput, MiB/s | P99 latency, ms |
|---|---|---:|---:|
| 4 KiB | Append | 19.40 / 19.27 | 1.483 / 1.405 |
| 4 KiB | Read | 28.28 / 25.33 | 1.182 / 1.081 |
| 64 KiB | Append | 190.71 / 186.22 | 2.523 / 2.541 |
| 64 KiB | Read | 170.26 / 170.19 | 2.585 / 2.564 |

All 20,480 measured calls issued one business RPC and one SPDK data submission. The fixture observed zero admission retries. The 64 KiB Append throughput median fell by 2.4% with every request traced. The 64 KiB Read throughput medians differed by less than 0.1%. The short 4 KiB runs varied enough that the difference of throughput medians and the median of paired differences gave opposite directions for Read.

## Longer 4 KiB trials

From 14:49:20 to 14:50:20 CST, the same five-pair comparison ran with 2,048 operations per producer per phase, after the local chaos run finished. All 163,840 measured operations issued one business RPC and one SPDK data submission. The benchmark recorded zero admission retries and zero slow summaries. [Individual trials](../../../tests/benchmarks/results/2026-11-22-rpc-tracing/long-4k-trials.csv)

| Operation | Throughput off / on, MiB/s | P50 off / on, ms | P99 off / on, ms |
|---|---:|---:|---:|
| Append | 22.98 / 22.50 | 0.635 / 0.657 | 1.239 / 1.369 |
| Read | 28.55 / 29.50 | 0.480 / 0.483 | 1.090 / 1.024 |

Across trial medians, enabling tracing on every call lowered Append throughput by 2.1% and raised its P99 by 10.5%. Individual paired Append throughput changes ranged from −16.5% to +19.2%. The median paired Append P99 change was +0.7%. Read throughput also moved in both directions. This spread limits how precisely these trials isolate the cost of timing on this host.

## Reproduction

Run each threshold with a separate output directory on the same machine. A zero threshold in the benchmark driver selects the default wire path without trace metadata values. For a paired series, reverse the order for even pairs. Use `--bytes 65536` for the larger payload.

```sh
taskset -c 8-13 python3 tests/benchmarks/run.py chunkserver \
  --build-dir "$build_dir" --data-dir /data00/tmp --backend spdk-aio \
  --mode chunks --threads 4 --channels 4 --iterations 128 --bytes 4096 \
  --warmup 1 --trials 1 --trace-timeout-ms 60000 --output "$trial_dir"
```

Use `--iterations 2048` to reproduce the longer comparison. The separate chaos fixture exercises slow-log output with delayed IO and TCP backpressure, checks response bytes, and correlates donor and target logs during replica installation. In the seed 22681 run, an 8 MiB Read with a 50 ms threshold logged 200,481 µs elapsed and 185,357 µs in the send stage before the client received the complete response. [Trace acceptance fixture](../../../tests/chaos/rpc_trace.py)
