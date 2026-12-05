#!/usr/bin/env bash
# Native build dependencies for Ubuntu 24.04 x86-64.
set -euo pipefail
packages=(ca-certificates curl git clang-16 libc++-16-dev libc++abi-16-dev cmake ninja-build
    build-essential pkg-config patchelf meson python3-pyelftools autoconf automake libtool nasm
    help2man patch libaio-dev libnuma-dev uuid-dev libssl-dev zlib1g-dev libkeyutils-dev
    libpq-dev libsystemd-dev libyaml-dev libjemalloc-dev libcurl4-openssl-dev protobuf-compiler libsnappy-dev)
case "$*" in
    '') ;;
    --with-tests) packages+=(clang-format-16 golang-go openjdk-17-jdk-headless postgresql postgresql-client prometheus systemd-journal-remote) ;;
    *) echo 'Usage: install-ubuntu-deps.sh [--with-tests]' >&2; exit 2 ;;
esac
apt-get update -q
apt-get install -y --no-install-recommends "${packages[@]}"
