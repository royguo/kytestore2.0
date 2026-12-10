#!/usr/bin/env bash
# Extract signed Debian bookworm development packages into a local x86-64 sysroot.
set -euo pipefail
work=$(realpath -m "${1:?build directory required}")
root="$work/sysroot"
cache="$work/apt"
mkdir -p "$cache/lists/partial" "$cache/debs" "$root"
keyring=/usr/share/keyrings/debian-archive-keyring.gpg
test -r "$keyring"
echo "deb [signed-by=$keyring] https://deb.debian.org/debian bookworm main" > "$cache/sources.list"
opts=(-o "Dir::Etc::sourcelist=$cache/sources.list" -o Dir::Etc::sourceparts=-
      -o "Dir::State::lists=$cache/lists" -o Dir::State::status=/dev/null
      -o APT::Architecture=amd64 -o "APT::Sandbox::User=$(id -un)" -o Dir::Cache::pkgcache=
      -o APT::Update::Post-Invoke::= -o APT::Update::Post-Invoke-Success::=)
packages=(libc6 libc6-dev linux-libc-dev libibverbs-dev libibverbs1 ibverbs-providers librdmacm-dev
          librdmacm1 libibumad-dev libibumad3 libnl-3-dev libnl-route-3-dev libnl-3-200 libnl-route-3-200
          libnuma-dev libnuma1 libelf-dev libelf1 libgcc-s1 zlib1g-dev zlib1g ibverbs-utils
          libpci-dev libpci3 libudev-dev libudev1)
cd "$cache/debs"
/usr/bin/apt-get "${opts[@]}" update
/usr/bin/apt-get "${opts[@]}" download "${packages[@]}"
for deb in *.deb; do dpkg-deb -x "$deb" "$root"; done
# An absolute loader symlink would resolve to the build host while ld follows the glibc linker script.
ln -sfn ../lib/x86_64-linux-gnu/ld-linux-x86-64.so.2 "$root/lib64/ld-linux-x86-64.so.2"
