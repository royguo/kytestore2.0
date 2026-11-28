# IO layers evidence (2026-11-17)

See [report](../../../../docs/benchmarks/observability.md#io-layer-performance) and `medians.csv`.

- `historical/`: one warmup + five interleaved trials, exact frozen pre/post RPC CRC binaries,
  32 callers, one Chunk, 64 KiB, 32 calls/caller, 64 MiB per phase.
- `sampling-auto/`, `sampling-chunks64k/`, `sampling-chunks1m/`: one warmup + five trials per
  timing mode (0 / 64 / 1), 256 MiB per phase. Full counters stay enabled in every mode.
- `attribution/`: 2 x 2 body CRC / network work quantum experiment, full timing, five trials.
  Changes are isolated in `/tmp`; the three patches here are **unsafe experiment-only**.
  They preserve header and disk CRC; body CRC removal must never be deployed.
- Every process validates every read and automatic offsets. Busy-only retries count toward latency.
- Each directory includes logs, stage/counter CSV, exact commands, run-time binary/library SHA256,
  affinity and kernel. `trial=0` logs are warmup and excluded from medians.
- No builds or tests ran concurrently with these measurements. Backend is SPDK malloc and the
  benchmark lifecycle is volatile, not a durability or physical NVMe measurement.
- The default benchmark reporter is disabled (`--report-interval=0`). These are hot-path timing
  comparisons, not a sustained remote-write or slow-log-device benchmark.
- Early `sampling-auto` used the first instrumentation binary; subsequent build added rejection
  drain/error-response timing. Each within-group comparison uses the same executable and all
  these measured IOs succeeded. Do not interpret cross-group differences as a causal A/B.
- The later measured normal executable/library are frozen under
  `/tmp/kytestore-layers-perf-frozen/`; temporary paths are not permanent artifact storage.
  Source before this task is backed up at `/tmp/kytestore-layers-baseline-3u3pd045/source.tar.gz`.

Reproduce with the benchmark options in each provenance JSON:

```sh
python3 tests/experiments/io_layers_ab.py --variants variants.json --output NEW_OUTPUT \
  --iterations 128 --mode auto --bytes 65536
LIBRARY_PATH=/tmp/kytestore-hardening python3 tests/experiments/build_io_variant.py --reference-build RELEASE_BUILD \
  --output /tmp/NEW_ISOLATED_COPY --no-crc
# Alternative experiment: --quantum 67108864, or both flags.
```

A variant specifies `name`, `binary`, `client`, optional `legacy: true` for a saved historical
fixture, and modern `args: ["--sample-every", "1"]`. Historical fixtures require iterations=32.
Builds must use Release, coverage OFF, fault injection OFF. The common framework remains
`tests/benchmarks/run.py`; it now accepts sampling, reporter interval, batch size and exports stages.

The LIBRARY_PATH override above is specific to this host's libuuid development symlink.
Other dependency paths are read from the reference CMakeCache; caller environment overrides are retained.
`periodic-file/` is one additional live-reporter integration smoke (1 second period), not an A/B sample.
