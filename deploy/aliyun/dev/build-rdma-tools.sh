#!/usr/bin/env bash
# Build x86-64 user-space benchmark tools against a guest-compatible RDMA sysroot.
set -euo pipefail
if [[ $# == 1 ]]; then
    output=$(realpath -m "$1")
    work=$(dirname "$output")/rdma-build
    "$(dirname "$0")/prepare-rdma-sysroot.sh" "$work"
    set -- "$work/sysroot" "$work" "$output"
elif [[ $# != 3 ]]; then
    echo "Usage: $0 [SYSROOT BUILD_DIRECTORY] OUTPUT.tar.gz" >&2
    exit 2
fi
rdma_root=$(realpath "$1")
mkdir -p "$2" "$(dirname "$3")"
rdma_work=$(realpath "$2")
rdma_out=$(realpath -m "$3")
multi=x86_64-linux-gnu
[[ $(uname -m) == x86_64 && -f "$rdma_root/usr/include/infiniband/verbs.h" ]]
cd "$rdma_work"
mkdir -p src bundle/bin bundle/lib
fetch() {
    if [[ ! -s "$1" ]]; then curl -fsSL --retry 2 --max-time 90 "$3" -o "$1"; fi
    echo "$2  $1" | sha256sum -c -
}
fetch fio-src.tar.gz d2410e13e0f379d061d077cc5ae325835bb7c6186aa7bafc1df954cbc9b014fc https://deb.debian.org/debian/pool/main/f/fio/fio_3.33.orig.tar.gz
fetch perftest-src.tar.gz 3e62774a4b098ad91aa13353333ad221cf541d280dc9ba94db50270d4bb5b84a https://codeload.github.com/linux-rdma/perftest/tar.gz/refs/tags/24.07.0-0.44
tar -xzf fio-src.tar.gz -C src
tar -xzf perftest-src.tar.gz -C src
export RDMA_BUILD_SYSROOT="$rdma_root"
cat > rdma-cc <<'CC'
#!/bin/sh
set -eu
lib="$RDMA_BUILD_SYSROOT/usr/lib/x86_64-linux-gnu"
exec gcc --sysroot="$RDMA_BUILD_SYSROOT" -B"$lib/" "-Wl,-rpath-link,$lib" "-Wl,-rpath-link,$RDMA_BUILD_SYSROOT/lib/x86_64-linux-gnu" "$@"
CC
chmod +x rdma-cc
export CC="$rdma_work/rdma-cc" PKG_CONFIG_SYSROOT_DIR="$rdma_root"
export PKG_CONFIG_LIBDIR="$rdma_root/usr/lib/$multi/pkgconfig:$rdma_root/usr/share/pkgconfig"
unset CFLAGS CPPFLAGS CXXFLAGS LDFLAGS CPATH C_INCLUDE_PATH LIBRARY_PATH PKG_CONFIG_PATH
(
    cd src/fio-3.33
    ./configure --cc="$CC" --disable-native --disable-http --disable-rbd --disable-rados --disable-numa
    grep -q '^CONFIG_RDMA=y' config-host.mak
    make -j"${BUILD_JOBS:-3}" fio
    install -m 755 fio "$rdma_work/bundle/bin/"
)
(
    cd src/perftest-24.07.0-0.44
    if [[ ! -x configure ]]; then ./autogen.sh; fi
    ./configure
    make -j"${BUILD_JOBS:-3}" ib_write_bw ib_send_lat
    install -m 755 ib_write_bw ib_send_lat "$rdma_work/bundle/bin/"
)
install -m 755 "$rdma_root/usr/bin/ibv_devinfo" bundle/bin/
# Use the guest's libc, kernel interface and libibverbs provider ABI. Include the matching eRDMA provider.
for lib in libibverbs.so.1 librdmacm.so.1 libibumad.so.3 libnl-3.so.200 libnl-route-3.so.200 libnuma.so.1 libpci.so.3; do
    install -m 755 "$(find "$rdma_root" -name "$lib" -print -quit)" "bundle/lib/$lib"
done
for lib in libmlx5.so.1 libmlx4.so.1 libefa.so.1; do
    source_lib=$(find "$rdma_root" -name "$lib" -print -quit)
    if [[ -n "$source_lib" ]]; then install -m 755 "$source_lib" "bundle/lib/$lib"; fi
done
provider=$(find "$rdma_root" -name 'liberdma-rdmav*.so' -print -quit)
install -m 755 "$provider" bundle/lib/
strip bundle/bin/fio bundle/bin/ib_write_bw bundle/bin/ib_send_lat
(
    cd bundle
    LD_LIBRARY_PATH="$PWD/lib" bin/fio --enghelp=rdma | grep -w verb
    for tool in ib_write_bw ib_send_lat; do
        # This perftest release exits 1 after successfully printing its version.
        version=$(LD_LIBRARY_PATH="$PWD/lib" "bin/$tool" --version 2>&1 || true)
        [[ "$version" == "Version: "* ]] || { echo "$version" >&2; exit 1; }
    done
    sha256sum bin/* lib/* > SHA256SUMS
    tar -czf "$rdma_out" bin lib SHA256SUMS
)
sha256sum "$rdma_out"
