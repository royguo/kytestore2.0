# Stage 1 hardening evidence — 2026-11-17

Current dirty worktree on `aff76b80c418c635d5ebea9f741352868b374512`.
This is a fresh measurement after the recovery, memory and journal changes;
earlier results in `../2026-11-17/` are preserved as historical evidence.

| Build/check | Result |
|---|---|
| Debug, Photon + SPDK, fault injection enabled | 36/36 |
| Release, Photon + SPDK, fault injection disabled | 33/33 |
| Release, Photon/SPDK disabled, system allocator | 9/9 |
| Fresh Debug full coverage, only unified UT | 36/36; 3837/4089 lines = 93.84% |
| Function / branch coverage | 95.9% / 54.6%; only line coverage has a 90% gate |
| Standalone configured memory limit | 256 MiB file server + pure C client passed; stats match; invalid/overflow options rejected; 128 MiB rejects SPDK external reservation before device initialization |

`debug.log`, `release.log`, `minimal.log` and the corresponding CSVs contain
complete suite outcomes. `cases/` contains the resource exhaustion, rotation,
SPDK failure and link-boundary details. `provenance.json` records build settings
and binary SHA256; `sources.sha256` identifies the compiled/test sources in this
dirty worktree. `manifest.json` is the unmodified coverage runner manifest.

Build options and local dependency roots are recorded in `provenance.json`.
The local linker additionally needed:

```sh
export LIBRARY_PATH=/tmp/kytestore-hardening:/tmp/kytestore-client-deps/install/lib
# /tmp/kytestore-hardening/libuuid.so points at the host libuuid.so.1.
cmake --build /tmp/kytestore-hardening --target kytestore_ut -j6
/tmp/kytestore-hardening/kytestore_ut
/tmp/kytestore-hardening-release/kytestore_ut
/tmp/kytestore-hardening-minimal/kytestore_ut
python3 tests/ut/run_coverage.py \
  --build-dir /tmp/kytestore-hardening-coverage \
  --output /tmp/kytestore-hardening/coverage-verified \
  --gcovr /tmp/kyte-coverage-venv/bin/gcovr
```

The coverage output directory must be new. The runner clears existing profiles,
executes only `kytestore_ut`, and measures all compiled own `src/`, `include/`
and `tools/`; no production error path or NVMe source is excluded. Full HTML and
per-line JSON remain in the recorded temporary output directory. The separate CLI
smoke used the ordinary Debug binary and did not contribute to coverage.

The 50-Chunk test sets the actual process `RLIMIT_NOFILE` to 32, observes recovery
failure without journal modification, then verifies all 50 after restoring resources.
It also checks actual allocation-budget failure and disk-lock cleanup across 65
allocation boundaries. Rotation interruption is deterministic fault-return injection
with close/reopen, not a power-cut test. Existing process restart tests still use
SIGKILL. SPDK coverage uses malloc/AIO; no physical NVMe or new performance claims.
