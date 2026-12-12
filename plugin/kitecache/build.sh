#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
out="$root/output"
build="$root/build"
sdk=
jobs=${CMAKE_BUILD_PARALLEL_LEVEL:-4}
usage() {
    echo "Usage: $0 --sdk SDK_PREFIX [--output DIR] [--build-dir DIR] [--jobs N]"
}
while (($#)); do
    case "$1" in
        --help|-h) usage; exit 0 ;;
        --sdk|--output|--build-dir|--jobs)
            [[ $# -ge 2 && -n "$2" ]] || { usage >&2; exit 2; }
            case "$1" in
                --sdk) sdk=$2 ;; --output) out=$2 ;; --build-dir) build=$2 ;; --jobs) jobs=$2 ;;
            esac
            shift 2 ;;
        *) usage >&2; exit 2 ;;
    esac
done
[[ -f "$sdk/include/kytestore/c/peer.h" && $jobs =~ ^[1-9][0-9]*$ ]] || { usage >&2; exit 2; }
if [[ -z ${CXX:-} ]]; then
    for compiler in clang++-16 clang++ c++; do
        if command -v "$compiler" >/dev/null; then export CXX="$compiler"; break; fi
    done
fi
mkdir -p -- "$build"
exec 9>"$build/.kitecache-build.lock"
flock -x 9
if [[ ! -f "$root/third_party/rocksdb/include/rocksdb/db.h" ]]; then
    git -C "$root" submodule update --init --depth 1 -- third_party/rocksdb
fi
cmake -S "$root" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON "-DKYTESTORE_SDK_ROOT=$(realpath "$sdk")"
cmake --build "$build" --parallel "$jobs"
ctest --test-dir "$build" --output-on-failure --no-tests=error
cmake --install "$build" --prefix "$(realpath -m "$out")" --component KiteCache
