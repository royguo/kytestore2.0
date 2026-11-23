# Stage 2 configuration/startup evidence — 2026-11-17

Dirty worktree on `main` / `aff76b80c418c635d5ebea9f741352868b374512`.
The stage-1 evidence remains in `../2026-11-17-hardening/`; these are new runs of
the final stage-2 configuration, host, resource placement and protocol organization.

| Build / check | Result |
|---|---|
| Debug + Photon/SPDK + fault injection | 39/39 |
| Release + Photon/SPDK, fault disabled | 36/36 |
| Release + Photon, SPDK/fault disabled | 31/31 |
| Minimal Release, Photon/SPDK/fault disabled, system allocator | 10/10 |
| Fresh Debug full UT coverage | 39/39; **4206 / 4452 = 94.47% lines** |
| Functions / branches | 631/654 = 96.5%; 5289/9446 = 56.0%; only lines have the 90% gate |
| Release benchmark targets | Built with the final libraries; no new performance measurement |
| Installed C/C++ consumer | 1/1 CTest; external C++17/Werror build uses only the installed SDK/C headers and shared Client library |
| Organization / source checks | No anonymous namespace in 41 new/changed production source/header files; `git diff --check` passed |

`server_config` verifies winning-source precedence, transactional rejection,
backend option scope and memory relationships. `process_resources` checks actual
affinity, helper workers, FD accounting and scope cleanup; this host reports
`NUMA apply=ok`. `startup_process` starts real file/SPDK AIO servers and verifies:

- Invalid/duplicate/inapplicable options and real NOFILE=32 fail before metadata creation.
- `--check-config` is read-only; AIO capacity is discovered without opening SPDK.
- `KYTE_ADMIN_PORT` works for both backends and CLI overrides it.
- Owner, journal/checkpoint and DPDK helper CPU masks are read from `/proc`.
- Online admission cannot exceed startup resource ceilings; volatile changes reset at restart.
- Pure C Client and C++ SDK operations, checkpoints, automatic rotation and recovered data.
- Failed admin bind releases the already started data listener and directory lock.

Raw suite logs and CSVs are alongside this file; selected details are in `cases/`.
`provenance.json` contains paths, settings and binary SHA256. `sources.sha256`
identifies production/test/build inputs from the dirty worktree, not just HEAD.
`manifest.json` is the coverage runner's unchanged manifest. Full HTML/per-line
JSON are in `/tmp/kytestore-stage2/coverage-verified/`.

```sh
export LIBRARY_PATH=/tmp/kytestore-hardening:/tmp/kytestore-client-deps/install/lib
# The first directory supplies libuuid.so -> the host's libuuid.so.1.
cmake -S . -B /tmp/kytestore-stage2 -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DKYTE_ENABLE_PHOTON=ON -DPHOTON_ROOT=/tmp/kytestore-client-deps/photon-build \
  -DLIBAIO_LIBRARY=/tmp/kytestore-client-deps/install/lib/libaio.so \
  -DKYTE_ENABLE_SPDK=ON -DSPDK_ROOT=/tmp/kytestore-spdk-deps \
  -DKYTE_ENABLE_FAULT_INJECTION=ON -DBUILD_TESTING=ON -DKYTE_BUILD_BENCHMARKS=OFF
cmake --build /tmp/kytestore-stage2 --target kytestore_ut -j6
/tmp/kytestore-stage2/kytestore_ut
/tmp/kytestore-stage2-release/kytestore_ut
/tmp/kytestore-stage2-file/kytestore_ut
/tmp/kytestore-stage2-minimal/kytestore_ut
ctest --test-dir /tmp/kytestore-stage2-consumer --output-on-failure
# Coverage build uses the Debug settings above plus KYTE_ENABLE_COVERAGE=ON.
python3 tests/ut/run_coverage.py --build-dir /tmp/kytestore-stage2-coverage \
  --output /tmp/kytestore-stage2/coverage-verified \
  --gcovr /tmp/kyte-coverage-venv/bin/gcovr
```

Use a new output directory when rerunning coverage. The runner deletes profiles
before running only the unified UT; no benchmark, chaos or external smoke is
included. The full compiled own `src/`, `include/`, `tools/` remain in scope,
including error and NVMe code. Physical NVMe, power loss, cgroup OOM, stuck-device
shutdown and performance A/B remain unverified; the managed budget is not an RSS bound.
