# 2026-11-20 · Internal Client reads of a 128 MiB sealed Chunk

2026-11-20 17:58:01–17:58:15 (Beijing time). Measurements were conducted to assess the throughput of reading the same Chunk from the source end by window, as well as the integrity of the returned data. Both the client and server used the `main` workspace code. The baseline submission was `9b64a11bd64728d18d545a1071ff3d5257b6014b`, including changes to the local layout v7. The server was running Release, with Photon, SPDK, and jemalloc enabled, and fault injection was disabled. The SHA-256 hashes of the server, actual running clients, and the linked RPC library can be found in [Raw records](../../../tests/experiments/results/2026-11-20-internal-replica-read.json).

The three rounds of regression for the V12 lifecycle and bug fixes can be found in [V12 performance records](lifecycle-v12.md).

New round of chaos engineering coverage for ID reconstruction, recycling of old spdk blobs, and EC input versions. Includes 128 MiB of isolated running and disk contention data with fixes.[single-node chaos and repair performance](replica-soak.md)

Today, there are additional complete fixes for end-to-end compatibility, including page fixes, block replacements, EC(6,3), and foreground latency improvements.[Performance Fix Report](replica-repair.md)

## Method

The test ran inside a KVM guest (Xeon Platinum 8582C, Linux 5.15.120), with the server on CPU 0 and the client on CPU 1. It read the same Chunk over loopback TCP. The `/data00` mount was ext4 on `/dev/vdb`. Each run used a separate 320 MiB SPDK AIO image, and startup checked `O_DIRECT` on its write descriptor. The request timeout was 30 seconds and periodic chunk meta checkpoints were disabled. Initial formatting logged one wait for a metadata callback. Measurements began after the listener was ready. [AIO startup and validation](../../../tests/chaos/aio.py)

Create a Chunk with a capacity of 128 MiB and thin allocation. Append pseudo-random data in continuous 4 MiB increments, then seal the Chunk and verify the EOF. For each window, use `InternalChunkClient::Read` to return the string, and use the underlying `ChunkServerClient::ReadInto` read call to reuse the buffer for the caller. Each combination reads the entire chunk three times. The two APIs alternate in order, with QD set to 1. There is no other foreground traffic during this period. No additional cache clearing is performed after the data is written. The throughput in the table only accumulates the wall clock time of each RPC call. Each return is followed by a byte-by-byte verification of the original input.

## Result

| Logical window | RPCs per run | Median Read throughput (MiB/s) | Median ReadInto throughput (MiB/s) |
|---|---:|---:|---:|
| 4 MiB | 32 | 182.2 | 182.2 |
| 16 MiB | 8 | 182.0 | 182.5 |
| 64 MiB | 2 | 174.5 | 192.3 |

18 full reads resulted in a total of 2,304 MiB checked. All checks were consistent, and no retries occurred during the reading process. Additionally, 64 MiB + 1 B were requested from `InternalChunkClient::Read`, but the response was `request_too_large`". The throughput of 4 MiB and 16 MiB is similar. This timing includes reads from the source disk, TCP responses from the server, and client packet verification. However, delays due to cross-machine networking, writes to the target disk, and concurrent foreground requests still need to be measured separately. [Time per Round, Parameters, and Product Fingerprints](../../../tests/experiments/results/2026-11-20-internal-replica-read.json)
