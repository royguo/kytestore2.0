# Sealed replica repair with recorded page damage

Measured on 2026-11-22 from 00:56:39 to 00:57:17 Beijing time. The Release build used `feature/chunk-repair` at `c32eb6dec2918b7ddd70f8cf12720ae9da889d92` plus the working-tree changes that retired the byte-overwrite RPC and required local CRC evidence for in-place repair. SPDK was enabled and fault injection was disabled. The raw record includes the command, source status and SHA-256 fingerprints of the server, Client library and test driver. [Run record](../../../tests/benchmarks/results/2026-11-22-scoped-repair/repair.json)

The source and target ran on CPUs 8 and 9 with separate SPDK AIO direct-I/O images on `/data00` (ext4, `/dev/vdb`, Linux 5.15.120.bsk.3-amd64) and communicated over loopback TCP. The target repair budget was 128 MiB/s and the transfer window was 1,024 pages. The harness sealed each target, changed the CRC of selected physical pages offline, restarted it and issued reads to record the damage. A separate chaos run shared the filesystem during this measurement. [Benchmark implementation](../../../tests/benchmarks/replica_repair.py)

| Source and round | One 4,082-byte page (ms) | Whole repair (s) | Whole logical MiB/s | Foreground 4 KiB Append P99, alone / during whole repair (ms) |
|---|---:|---:|---:|---:|
| Replica, 1 | 4.75 | 4.608 | 27.78 | 0.945 / 1.553 |
| Replica, 2 | 5.90 | 4.826 | 26.52 | 0.920 / 3.635 |
| EC(6,3), 1 | 7.00 | 1.131 | 7.07 | No foreground workload |
| EC(6,3), 2 | 6.80 | 1.135 | 7.05 | No foreground workload |

The mirror workload repaired one recorded page, verified its two healthy neighbors, then replaced a 128 MiB + 19 B replica and verified the contents after restart. Foreground traffic appended to a separate Chunk at QD1. The EC workload reconstructed an 8 MiB + 19 B shard from six sealed shards. Throughput uses the number of reconstructed user bytes divided by the whole-repair RPC duration. These two rounds measure the current implementation under shared-disk load. [Repair contract](../../publish/replica-repair.md)
