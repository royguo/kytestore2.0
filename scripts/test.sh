#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
build="${1:-$root/build-test}"
cmake -S "$root" -B "$build" -DBUILD_TESTING=ON -DKYTE_BUILD_BENCHMARKS=OFF
cmake --build "$build" --target kytestore_ut -j "${JOBS:-4}"
ctest --test-dir "$build" --output-on-failure
