#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
build=${KYTE_BUILD_DIR:-"$root/build-release"}
output="$root/output"
jobs=${CMAKE_BUILD_PARALLEL_LEVEL:-8}
install_only=false
usage() {
    echo 'Usage: ./build.sh [--install-only] [--output DIR] [--build-dir DIR] [--jobs N] [-- CMake options]'
    echo 'Use --install-only to install directly into DIR and use the build host runtime libraries.'
    echo 'Dependencies: PHOTON_ROOT, SPDK_ROOT, LIBAIO_LIBRARY and the prefixes in the build guide.'
}
while (($#)); do
    case "$1" in
        --output|--build-dir|--jobs)
            [[ $# -ge 2 && -n "$2" ]] || { usage >&2; exit 2; }
            case "$1" in --output) output=$2 ;; --build-dir) build=$2 ;; --jobs) jobs=$2 ;; esac
            shift 2 ;;
        --install-only) install_only=true; shift ;;
        --help|-h) usage; exit 0 ;;
        --) shift; break ;;
        *) usage >&2; exit 2 ;;
    esac
done
[[ $jobs =~ ^[1-9][0-9]*$ ]] || { usage >&2; exit 2; }
programs=(cmake flock)
if ! "$install_only"; then programs+=(patchelf ldd readelf objcopy git python3); fi
for program in "${programs[@]}"; do
    command -v "$program" >/dev/null || { echo "Missing build prerequisite: $program" >&2; exit 1; }
done
# Configuring regenerates patched SPDK sources. Share one lock through build and installation.
mkdir -p -- "$build"
exec 9>"$build/.bundle-build.lock"
flock -x 9
deps=("-DCMAKE_INSTALL_RPATH_USE_LINK_PATH=$install_only")
for var in PHOTON_ROOT SPDK_ROOT LIBAIO_LIBRARY; do
    if [[ -n ${!var:-} ]]; then deps+=("-D$var=${!var}"); fi
done
cmake -S "$root" -B "$build" -DKYTE_ENABLE_POSTGRES=ON -DKYTE_ENABLE_MYSQL=OFF "${deps[@]}" "$@" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_BINDIR=bin -DCMAKE_INSTALL_LIBDIR=lib \
    -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=ON -DKYTE_ENABLE_IO_ENGINE_EXPERIMENTS=OFF \
    -DKYTE_ENABLE_FAULT_INJECTION=OFF -DKYTE_ENABLE_COVERAGE=OFF -DBUILD_TESTING=OFF \
    -DKYTE_BUILD_BENCHMARKS=OFF -DKYTE_BUILD_EXPERIMENTS=OFF -DKYTE_RELEASE_BUNDLE=ON
cmake --build "$build" --parallel "$jobs" --target kytestore_bundle_targets
if "$install_only"; then
    cmake --install "$build" --prefix "$(realpath -m -- "$output")"
else
    python3 "$root/scripts/package-release.py" "$root" "$build" "$output"
fi
