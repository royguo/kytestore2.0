#!/usr/bin/env bash
# Measure only this run of the hosted unit suite, including unexecuted production objects.
set -euo pipefail
build=$(realpath "${1:?Specify the instrumented build directory}")
out=$(realpath -m "${2:?Specify a new report directory}")
base=${3:?Specify the Git comparison base}
for option in KYTE_ENABLE_COVERAGE KYTE_TEST_BASIC_ONLY KYTE_ENABLE_PHOTON KYTE_ENABLE_SPDK KYTE_ENABLE_POSTGRES; do
    if ! grep -Fqx "$option:BOOL=ON" "$build/CMakeCache.txt"; then
        echo "Expected $option=ON in the instrumented build: $build" >&2
        exit 2
    fi
done
mkdir -- "$out"
# The build directory belongs to this job. Collect zero-hit .gcno files as well as executed .gcda files.
find "$build" -name '*.gcda' -delete
ctest --test-dir "$build" --output-on-failure --no-tests=error --output-junit "$out/ut.xml"
"${GCOVR:-gcovr}" --root "$PWD" --gcov-executable "llvm-cov-16 gcov" -j 4 \
    --filter 'src/' --filter 'include/' --filter 'tools/' --exclude 'tools/bench_tool/' \
    --lcov "$out/coverage.info" "$build"
python3 scripts/ci/changed_coverage.py "$base" "$out/coverage.info" "$out/summary.md" --build-dir "$build"
