#!/usr/bin/env bash
# Use the same compiler and dependency prefixes for the test and release builds.
set -euo pipefail
mode=${1:?Usage: build-linux.sh tests|bundle DEPENDENCY_DIR BUILD_DIR [OUTPUT_DIR]}
deps=${2:?Specify the compiled dependency directory}
build=${3:?Specify the build directory}
prefix="$deps/prefix"
multiarch=$(gcc -print-multiarch)
jobs=${CMAKE_BUILD_PARALLEL_LEVEL:-$(nproc)}
export PKG_CONFIG_PATH="$deps/spdk/dpdk/build/lib/pkgconfig"
options=(-G Ninja "-DCMAKE_TOOLCHAIN_FILE=$PWD/cmake/ClangLibcxx.cmake" -DKYTE_CLANGXX=/usr/bin/clang++-16
    -DKYTE_ENABLE_MYSQL=ON -DKYTE_ENABLE_PHOTON=ON "-DPHOTON_ROOT=$deps/photon"
    -DKYTE_ENABLE_SPDK=ON "-DSPDK_ROOT=$deps/spdk"
    "-DKYTE_URING_INCLUDE=$prefix/include" "-DKYTE_URING_LIBRARY=$prefix/lib/liburing.so"
    "-DLIBAIO_LIBRARY=/usr/lib/$multiarch/libaio.so" "-DCURL_LIBRARY_RELEASE=/usr/lib/$multiarch/libcurl.so"
    "-DProtobuf_INCLUDE_DIR=$prefix/include" "-DProtobuf_LIBRARY=$prefix/lib/libprotobuf.a"
    "-DProtobuf_LITE_LIBRARY=$prefix/lib/libprotobuf-lite.a" -DProtobuf_PROTOC_EXECUTABLE=/usr/bin/protoc
    "-DSNAPPY_INCLUDE_DIR=$prefix/include" "-DSNAPPY_LIBRARY=$prefix/lib/libsnappy.a")

case "$mode" in
    tests)
        cmake -S . -B "$build" "${options[@]}" -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF \
            -DKYTE_ENABLE_FAULT_INJECTION=ON -DKYTE_ENABLE_IO_ENGINE_EXPERIMENTS=ON -DKYTE_BUILD_BENCHMARKS=OFF
        cmake --build "$build" --parallel "$jobs" --target sdk_chaos metaserver_chaos rootserver_chaos chunkserver_chaos cluster_chaos
        cmake -S . -B "$build" -DBUILD_TESTING=ON -DKYTE_TEST_MYSQL_INTEGRATION=ON
        cmake --build "$build" --parallel "$jobs" --target kytestore_ut
        ;;
    bundle)
        export KYTE_LICENSE_DIR="$deps/licenses"
        exec ./build.sh --build-dir "$build" --output "${4:?Specify the bundle output directory}" --jobs "$jobs" -- "${options[@]}"
        ;;
    *) echo "Unknown build mode: $mode" >&2; exit 2 ;;
esac
