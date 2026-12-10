#!/usr/bin/env bash
# Build the dependency set for the full Linux unit-test binary.
set -euo pipefail

repo=$(cd -- "$(dirname -- "$0")/../.." && pwd)
deps=${1:?Usage: build-ut-deps.sh EMPTY_DEPENDENCY_DIRECTORY [libcxx|libstdcxx]}
stdlib=${2:-${KYTE_CXX_STDLIB:-libcxx}}
case "$stdlib" in libcxx) cxxlib=libc++ ;; libstdcxx) cxxlib=libstdc++ ;; *) echo "Invalid standard library: $stdlib" >&2; exit 2 ;; esac
mkdir -p -- "$deps"
deps=$(realpath "$deps")
if [[ -n $(ls -A -- "$deps") ]]; then
    echo "Expected an empty dependency directory: $deps" >&2
    exit 2
fi
work=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/kytestore-ut-deps.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
jobs=${CMAKE_BUILD_PARALLEL_LEVEL:-$(nproc)}
prefix="$deps/prefix"

fetch_source() {
    local project=$1 revision=$2 destination=$3
    mkdir -p -- "$destination"
    curl --fail --silent --show-error --location --retry 3 \
        "https://codeload.github.com/$project/tar.gz/$revision" | tar -xz --strip-components=1 -C "$destination"
}

# Stage the native C client without installing a system daemon or changing its cluster connection file.
fdb_version=7.4.8
curl --fail --silent --show-error --location --retry 3 -o "$work/fdb-clients.deb" \
    "https://github.com/apple/foundationdb/releases/download/$fdb_version/foundationdb-clients_${fdb_version}-1_amd64.deb"
printf '%s  %s\n' 4a97efef549c583c3938266cfa71a17199421be5747c2cf0a4cca65b8e64fb63 "$work/fdb-clients.deb" | sha256sum --check
dpkg-deb --extract "$work/fdb-clients.deb" "$deps/fdb"
mkdir -p "$deps/licenses/libfdb_c.so"
curl --fail --silent --show-error --location --retry 3 -o "$deps/licenses/libfdb_c.so/LICENSE" \
    "https://raw.githubusercontent.com/apple/foundationdb/$fdb_version/LICENSE"
printf '%s  %s\n' 2f841c1cd8c117763475eb8317f4a4afa0172212f8684a84c38fb937a8c1b220 "$deps/licenses/libfdb_c.so/LICENSE" | sha256sum --check

# The Photon wrapper requires io_uring_prep_uring_cmd, which older distro headers lack.
fetch_source axboe/liburing d41bf9220ec39277ff235379e9089d9e0fd6c2a5 "$work/uring"
mkdir -p "$deps/licenses"/{liburing.so.2,protobuf,snappy}
cp "$work/uring"/{LICENSE,COPYING,COPYING.GPL,README} "$deps/licenses/liburing.so.2/"
(
    cd "$work/uring"
    ./configure --prefix="$prefix" --libdir="$prefix/lib" --libdevdir="$prefix/lib"
    make -C src -j"$jobs"
    make -C src install
)

cpp=(-G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_C_COMPILER=clang-16 -DCMAKE_CXX_COMPILER=clang++-16
     "-DCMAKE_CXX_FLAGS=-stdlib=$cxxlib" -DCMAKE_POSITION_INDEPENDENT_CODE=ON)
install=(-DCMAKE_INSTALL_PREFIX="$prefix" -DCMAKE_INSTALL_LIBDIR=lib)

fetch_source protocolbuffers/protobuf f0dc78d7e6e331b8c6bb2d5283e06aa26883ca7c "$work/protobuf"
cp "$work/protobuf/LICENSE" "$deps/licenses/protobuf/"
cmake -S "$work/protobuf" -B "$work/protobuf-build" "${cpp[@]}" "${install[@]}" \
    -Dprotobuf_BUILD_TESTS=OFF -Dprotobuf_BUILD_PROTOC_BINARIES=OFF -Dprotobuf_BUILD_SHARED_LIBS=OFF
cmake --build "$work/protobuf-build" --parallel "$jobs"
cmake --install "$work/protobuf-build"

fetch_source google/snappy 2b63814b15a2aaae54b7943f0cd935892fae628f "$work/snappy"
cp "$work/snappy/COPYING" "$deps/licenses/snappy/"
cmake -S "$work/snappy" -B "$work/snappy-build" "${cpp[@]}" "${install[@]}" \
    -DSNAPPY_BUILD_TESTS=OFF -DSNAPPY_BUILD_BENCHMARKS=OFF -DBUILD_SHARED_LIBS=OFF
cmake --build "$work/snappy-build" --parallel "$jobs"
cmake --install "$work/snappy-build"

fetch_source alibaba/PhotonLibOS 2c70e439dd1ca01065ff4412ad465e5a4e1aaa12 "$work/photon"
patch --batch --fuzz=0 -d "$work/photon" -p1 < "$repo/cmake/photon-optional-file-cache.patch"
cmake -S "$work/photon" -B "$work/photon-build" "${cpp[@]}" -DCMAKE_AR=/usr/bin/ar \
    -DPHOTON_ENABLE_FILE_CACHE=OFF -DPHOTON_ENABLE_LIBCURL=OFF -DPHOTON_ENABLE_BLK=OFF \
    -DPHOTON_BUILD_TESTING=OFF -DPHOTON_ENABLE_URING=ON "-DPHOTON_ENABLE_RSOCKET=${KYTE_ENABLE_RDMA:-OFF}" \
    -DURING_INCLUDE_DIRS="$prefix/include" -DURING_LIBRARIES="$prefix/lib/liburing.so"
cmake --build "$work/photon-build" --parallel "$jobs" --target copy_includes _photon_static_archive
mkdir -p "$deps/photon/output"
cp -RL "$work/photon-build/include" "$deps/photon/include"
cp "$work/photon-build/output/libphoton.a" "$deps/photon/output/"
cp "$work/photon/LICENSE" "$deps/photon/"

# KyteStore owns its C++ allocation entry points. A C-only jemalloc avoids loading a second C++ runtime.
jemalloc_rev=54eaed1d8b56b1aa528be3bdd1877e59c56fa90c
fetch_source jemalloc/jemalloc "$jemalloc_rev" "$work/jemalloc"
mkdir -p "$deps/licenses/libjemalloc.so.2"
cp "$work/jemalloc/COPYING" "$deps/licenses/libjemalloc.so.2/"
(
    cd "$work/jemalloc"
    CC=clang-16 ./autogen.sh --disable-cxx --disable-static --with-version="5.3.0-0-g$jemalloc_rev" \
        --prefix="$prefix" --libdir="$prefix/lib"
    make -j"$jobs" build_lib
    make install_lib_shared
)

# SPDK's generated pkg-config files and DPDK linker paths refer to this checkout.
spdk="$deps/spdk"
git init -q "$spdk"
git -C "$spdk" remote add origin https://github.com/spdk/spdk.git
git -C "$spdk" fetch --no-tags --depth=1 origin a2f2a0b2794366fe1e42b97061782aae25119457
git -C "$spdk" checkout -q --detach FETCH_HEAD
git -C "$spdk" submodule update --init --depth=1 --jobs 3 -- dpdk isa-l isa-l-crypto
(
    cd "$spdk"
    # Meson and pyelftools are installed for the distribution's Python.
    export PATH="/usr/bin:$PATH"
    ./configure --target-arch=x86-64-v2 --disable-tests --disable-unit-tests --disable-examples --disable-apps \
        --without-vhost --without-virtio --without-nvme-cuse --without-iscsi-initiator --without-raid5f \
        --without-rdma --without-uring
    make -j"$jobs"
)
printf '%s\n' "$stdlib" > "$deps/cxx-stdlib"
