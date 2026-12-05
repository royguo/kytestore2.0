#!/usr/bin/env bash
# Run the hosted unit suite on a fresh LLVM profile and export all built production objects.
set -euo pipefail
build=$(realpath "${1:?Specify the instrumented build directory}")
out=$(realpath -m "${2:?Specify a new report directory}")
base=${3:?Specify the Git comparison base}
mkdir -- "$out"
# The build directory belongs to this job. Collect zero-hit .gcno files as well as executed .gcda files.
find "$build" -name '*.gcda' -delete
ctest --test-dir "$build" --output-on-failure --no-tests=error --output-junit "$out/ut.xml"
"${GCOVR:-gcovr}" --root "$PWD" --gcov-executable "llvm-cov-16 gcov" -j 4 \
    --filter 'src/' --filter 'include/' --filter 'tools/' --exclude 'tools/bench_tool/' \
    --lcov "$out/coverage.info" "$build"
python3 scripts/ci/changed_coverage.py "$base" "$out/coverage.info" "$out/summary.md" --build-dir "$build"
