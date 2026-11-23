#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
build=${KYTE_BUILD_DIR:-"$root/build-release"}
output="$root/output"
jobs=${CMAKE_BUILD_PARALLEL_LEVEL:-8}
usage() {
    echo 'Usage: ./build.sh [--output DIR] [--build-dir DIR] [--jobs N] [-- CMake options]'
    echo 'Dependencies: PHOTON_ROOT, SPDK_ROOT, LIBAIO_LIBRARY and the prefixes in the build guide.'
}
while (($#)); do
    case "$1" in
        --output|--build-dir|--jobs)
            [[ $# -ge 2 && -n "$2" ]] || { usage >&2; exit 2; }
            case "$1" in --output) output=$2 ;; --build-dir) build=$2 ;; --jobs) jobs=$2 ;; esac
            shift 2 ;;
        --help|-h) usage; exit 0 ;;
        --) shift; break ;;
        *) usage >&2; exit 2 ;;
    esac
done
[[ $jobs =~ ^[1-9][0-9]*$ ]] || { usage >&2; exit 2; }
for program in cmake patchelf ldd readelf objcopy flock git python3; do
    command -v "$program" >/dev/null || { echo "Missing build prerequisite: $program" >&2; exit 1; }
done
# Configuring regenerates patched SPDK sources. Share one lock through build and installation.
mkdir -p -- "$build"
exec 9>"$build/.bundle-build.lock"
flock -x 9
deps=()
for var in PHOTON_ROOT SPDK_ROOT LIBAIO_LIBRARY; do
    if [[ -n ${!var:-} ]]; then deps+=("-D$var=${!var}"); fi
done
cmake -S "$root" -B "$build" "${deps[@]}" "$@" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_BINDIR=bin -DCMAKE_INSTALL_LIBDIR=lib \
    -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=ON -DKYTE_ENABLE_IO_ENGINE_EXPERIMENTS=OFF \
    -DKYTE_ENABLE_FAULT_INJECTION=OFF -DKYTE_ENABLE_COVERAGE=OFF -DBUILD_TESTING=OFF \
    -DKYTE_BUILD_BENCHMARKS=OFF -DKYTE_BUILD_EXPERIMENTS=OFF -DKYTE_RELEASE_BUNDLE=ON
cmake --build "$build" --parallel "$jobs" --target kytestore_chunkserver chunk_tools \
    kytestore_client kyte_chunk_demo kyte_spdk_demo
python3 "$root/scripts/package-release.py" "$root" "$build" "$output"
