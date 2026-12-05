# Field benchmarks

Run from an unpacked KyteStore package, or build the four named CMake targets and call them from the build directory. These are the primary workload drivers for development and for sizing a customer deployment. Use fresh test data and record the package's manifest, workload, layout, CPU affinity, storage device, PostgreSQL configuration and concurrent load with each result. Keep run output in the build directory or a caller-selected artifact directory.

| Driver | Target and workload |
| --- | --- |
| `chunk_bench local` | Starts the single-disk data path against an **empty** scratch directory on a direct-I/O filesystem. Exercises SPDK AIO, queue depth and owner CPU. Uses the adjacent `chunkserver_bench` driver. |
| `chunk_bench append\|pread` | Direct C client to one running CS. Each worker creates its own numeric Chunk starting at `--first-id`. A collision fails. Cleanup only targets acknowledged local UIDs. |
| `rs_bench discover\|disks\|resolve\|heartbeat` | Native RPC to one or more RS seeds. Resolve requires the observed node and disk IDs. Heartbeat requires `--test-endpoint IP:FIRST_PORT` on a **disposable RS**. It registers one synthetic ineligible disk per worker. The short leases expire and their normal registration history remains. |
| `ms_bench create\|lookup\|stat` | Public SDK catalog RPC through discovered MS endpoints. Uses fresh names and cleans up acknowledged objects. |
| `ms_bench groups` | Isolated Group preparation/publication and optional Seal drain, using two service instances inside one process, real PostgreSQL and scripted RS/CS. Set `KYTE_PG_HOST`, `KYTE_PG_PORT`, `KYTE_PG_USER`, `KYTE_PG_DATABASE` for a disposable empty database. The driver applies the MS schema. |
| `blob_bench append\|pread` | End-to-end public SDK over a running cluster, one fresh Blob per worker. Accepts replica count or EC data/parity and logical stripe size in bytes. EC_AW Append uses full stripes. |

```sh
p=output/release/server
mkdir -p /data00/kyte-calibration-empty
"$p/tools/bench_tool/chunk_bench" local --directory /data00/kyte-calibration-empty --threads 4 --io-depth 32 --iterations 64 --bytes 65536
export KYTE_ROOTSERVER_ENDPOINTS=10.0.0.1:17000
"$p/tools/bench_tool/rs_bench" discover --workers 16 --operations 1000
"$p/tools/bench_tool/ms_bench" create --workers 16 --operations 100
"$p/tools/bench_tool/ms_bench" groups uaw4_2 8 32 --drain-seals
"$p/tools/bench_tool/chunk_bench" append --endpoint 10.0.0.2:19000 --first-id 9000000000 --bytes 4096 --workers 4 --operations 128
"$p/tools/bench_tool/blob_bench" pread --layout ec-uaw --data 4 --parity 2 --stripe 262144 --bytes 65536 --working-set 64 --workers 8 --operations 200 --verify after
```

Remote workloads are closed-loop. Each worker has one logical call outstanding. `--operations` is per worker. Run successive tests at the same block size with increasing worker counts. Compare successful logical throughput and P99 latency with disk, network and MS counters. Choose the lowest concurrency that meets throughput within the deployment latency budget. `blob_bench` also accepts `--io-threads`, `--max-inflight` and `--timeout-ms` to vary SDK resources independently of application callers.

Remote drivers accept `--seed`, `--fault-ppm`, `--delay-ppm` and `--delay-us`. Probabilities range from 0 to 1,000,000. A selected fault drops the operation at the generator before dispatch. A selected delay contributes to measured latency. Actual server faults use the [chaos suites](../../tests/README.md). JSON output reports successful calls, logical bytes, injected skips, observed errors and P50/P99 in microseconds. Any unexpected RPC result or byte mismatch exits nonzero. PRead verifies every measured read by default. Use `--verify after` to compare the entire prepared working set outside the timed interval. Every successful Append is read back after measurement. Specialized local and Group workloads accept their own options and report phase-specific results.

The complete package also installs the specialized native benchmarks built for its enabled engines, and the metastore comparison driver. Source-tree Python campaigns for comparing revisions or launching CI fixtures are kept alongside the drivers in this directory. Optional comparison backends for metastore_bench require their respective database clients.
