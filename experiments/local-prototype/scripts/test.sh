#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
build="$(mktemp -d "${TMPDIR:-/tmp}/kyte-v2-build.XXXXXX")"
trap 'rm -rf "$build"' EXIT
"${CXX:-c++}" -std=c++17 -Wall -Wextra -Werror -pthread ${CXXFLAGS:-} \
  -I"$root/include" "$root/src/contracts.cc" "$root/src/reference_ec.cc" "$root/src/local_protected_io.cc" "$root/src/local_chunk_volume.cc" "$root/src/local_fragment_store.cc" \
  "$root/tests/local_store_test.cc" -o "$build/local-store-test"
"$build/local-store-test"
python3 "$root/tests/check_ec_vectors.py" "$build/local-store-test"
