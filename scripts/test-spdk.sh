#!/usr/bin/env bash
set -euo pipefail
# No setup.sh, hugepage allocation, PCI binding, or privileged device access.
build="${1:-build-v2-spdk}"
if [[ ! -d /sys/devices/system/cpu ]]; then
  echo 'BLOCKED: SPDK/DPDK needs readable CPU topology in /sys/devices/system/cpu.' >&2
  echo 'No SPDK test ran. Use a permitted Linux cloud host exposing CPU sysfs.' >&2
  exit 77
fi
if [[ ! -x "$build/kytestore_ut" ]]; then
  echo 'Enable KYTE_ENABLE_PHOTON and KYTE_ENABLE_SPDK as described in docs/publish/build.md.' >&2
  exit 2
fi
"$build/kytestore_ut" --filter spdk
