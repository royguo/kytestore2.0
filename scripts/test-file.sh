#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
: "${PHOTON_ROOT:?set PHOTON_ROOT to the Photon build directory}"
: "${LIBAIO_LIBRARY:?set LIBAIO_LIBRARY to libaio.so or libaio.a}"
cmake="${CMAKE:-cmake}"
build="${1:-$root/build-file}"
"$cmake" -S "$root" -B "$build" \
  -DCMAKE_BUILD_TYPE="${BUILD_TYPE:-Debug}" -DBUILD_TESTING=ON \
  -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=OFF \
  -DPHOTON_ROOT="$PHOTON_ROOT" -DLIBAIO_LIBRARY="$LIBAIO_LIBRARY"
"$cmake" --build "$build" -j "${JOBS:-4}"
"$cmake" -E env CTEST_OUTPUT_ON_FAILURE=1 "$cmake" --build "$build" --target test
