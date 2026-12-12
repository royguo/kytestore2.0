#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
build=${KYTE_BUILD_DIR:-}
profile=release
stdlib=${KYTE_CXX_STDLIB:-libcxx}
output="$root/output"
jobs=${CMAKE_BUILD_PARALLEL_LEVEL:-8}
bindings=
rdma=OFF
install_only=false
test_first=true
if [[ ${KYTE_SKIP_TESTS:-0} == 1 ]]; then test_first=false; fi
usage() {
    echo 'Usage: ./build.sh [--debug|--release] [--rdma] [--stdlib libcxx|libstdcxx] [--bindings LANG,...] [--install-only] [--skip-tests] [--output DIR] [--build-dir DIR] [--jobs N] [-- CMake options]'
    echo '       ./build.sh --plugin NAME [--debug|--release|--sdk PREFIX] [--output DIR] [plugin build options]'
    echo '       ./build.sh --list-plugins'
    echo 'Plugin builds use an existing SDK, run the selected driver and default to output/NAME/.'
    echo 'Daily builds run the full local unit suite first. Use --skip-tests for packaging an already tested revision.'
    echo 'Optional SDK bindings: java (JDK 17+). The default builds the C and C++ SDK.'
    echo 'Use --rdma with Photon and the librdmacm and libibverbs development libraries.'
    echo 'Use --install-only to install directly into DIR and use the build host runtime libraries.'
    echo 'The server, SDK and tools use the same standard library. The default is libcxx.'
}
original_args=("$@")
while (($#)); do
    case "$1" in
        # Preserve common options preceding the selector. A plugin uses an already installed SDK
        # and must never enter the server configuration, build lock, test or packaging paths.
        --plugin|--plugin=*|--list-plugins|--sdk) exec "$root/build_plugins.sh" "${original_args[@]}" ;;
        --output|--build-dir|--jobs|--stdlib|--bindings)
            [[ $# -ge 2 && -n "$2" ]] || { usage >&2; exit 2; }
            case "$1" in --output) output=$2 ;; --build-dir) build=$2 ;; --jobs) jobs=$2 ;; --stdlib) stdlib=$2 ;; --bindings) bindings=$2 ;; esac
            shift 2 ;;
        --stdlib=*) stdlib=${1#*=}; shift ;;
        --bindings=) echo 'Expected a comma-separated list after --bindings=' >&2; exit 2 ;;
        --bindings=*) bindings=${1#*=}; shift ;;
        --rdma) rdma=ON; shift ;;
        --debug) profile=debug; shift ;;
        --release) profile=release; shift ;;
        --install-only) install_only=true; shift ;;
        --skip-tests) test_first=false; shift ;;
        --help|-h) usage; exit 0 ;;
        --) shift; break ;;
        *) usage >&2; exit 2 ;;
    esac
done
[[ $jobs =~ ^[1-9][0-9]*$ ]] || { usage >&2; exit 2; }
case "$stdlib" in libcxx|libstdcxx) ;; *) usage >&2; exit 2 ;; esac
if [[ -n $bindings ]]; then
    [[ $bindings =~ ^[a-z][a-z0-9_]*(,[a-z][a-z0-9_]*)*$ ]] || { echo "Invalid bindings list: $bindings" >&2; exit 2; }
    IFS=, read -r -a requested <<< "$bindings"
    for language in "${requested[@]}"; do
        if [[ -f "$root/bindings/$language/CMakeLists.txt" ]]; then
            continue
        elif [[ -f "$root/bindings/$language/README.md" ]]; then
            echo "SDK binding '$language' is not implemented." >&2; exit 2
        else
            echo "Unknown SDK binding: $language" >&2; exit 2
        fi
    done
fi
build=${build:-"$root/build-$profile-$stdlib"}
libdir=libs
toolsdir=tools
if "$install_only"; then libdir=lib; toolsdir=bin; fi
programs=(cmake flock ldd readelf python3)
if ! "$install_only"; then programs+=(patchelf objcopy git); fi
for program in "${programs[@]}"; do
    command -v "$program" >/dev/null || { echo "Missing build prerequisite: $program" >&2; exit 1; }
done
# Configuring regenerates patched SPDK sources. Share one lock through build and installation.
mkdir -p -- "$build"
exec 9>"$build/.bundle-build.lock"
flock -x 9
deps=("-DCMAKE_INSTALL_RPATH_USE_LINK_PATH=$install_only" "-DKYTE_ENABLE_RDMA=$rdma")
for var in PHOTON_ROOT SPDK_ROOT LIBAIO_LIBRARY KYTE_FDB_ROOT; do
    if [[ -n ${!var:-} ]]; then deps+=("-D$var=${!var}"); fi
done
if "$test_first"; then
    test_build="${build}-ut"
    cmake -S "$root" -B "$test_build" -DKYTE_SDK_PLUGINS= "${deps[@]}" "$@" -DCMAKE_BUILD_TYPE=Release \
        -DKYTE_CXX_STDLIB="$stdlib" -DBUILD_TESTING=ON -DKYTE_TEST_BASIC_ONLY=OFF \
        -DKYTE_TEST_POSTGRES_INTEGRATION=ON -DKYTE_ENABLE_POSTGRES=ON -DKYTE_ENABLE_MYSQL=OFF \
        -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=ON -DKYTE_ENABLE_IO_ENGINE_EXPERIMENTS=ON \
        -DKYTE_ENABLE_FAULT_INJECTION=ON -DKYTE_BUILD_FIO_TOOL=ON -DKYTE_BUILD_BENCHMARKS=ON "-DKYTE_BINDINGS=${bindings//,/;}"
    cmake --build "$test_build" --parallel "$jobs" --target kytestore_ut
    python3 "$root/tests/ut/with_postgres.py" ctest --test-dir "$test_build" --output-on-failure --no-tests=error
fi
cmake -S "$root" -B "$build" -DKYTE_SDK_PLUGINS= -DKYTE_ENABLE_POSTGRES=ON -DKYTE_ENABLE_MYSQL=OFF "${deps[@]}" "$@" \
    -DCMAKE_BUILD_TYPE="${profile^}" -DCMAKE_INSTALL_BINDIR=bin -DCMAKE_INSTALL_LIBDIR="$libdir" -DKYTE_INSTALL_TOOLSDIR="$toolsdir" \
    -DKYTE_CXX_STDLIB="$stdlib" -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=ON -DKYTE_ENABLE_IO_ENGINE_EXPERIMENTS=OFF \
    -DKYTE_ENABLE_FAULT_INJECTION=OFF -DKYTE_ENABLE_COVERAGE=OFF -DBUILD_TESTING=OFF \
    -DKYTE_BUILD_FIO_TOOL=ON -DKYTE_BUILD_BENCHMARKS=ON -DKYTE_RELEASE_BUNDLE=ON "-DKYTE_BINDINGS=${bindings//,/;}"
cmake --build "$build" --parallel "$jobs" --target kytestore_bundle_targets
if "$install_only"; then
    cmake --install "$build" --prefix "$(realpath -m -- "$output")"
    python3 "$root/scripts/package-release.py" --check-install "$build"
else
    python3 "$root/scripts/package-release.py" "$root" "$build" "$output"
fi
