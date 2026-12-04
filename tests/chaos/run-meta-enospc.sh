#!/usr/bin/env bash
# Exercise ENOSPC on a disposable loop filesystem in a private mount namespace.
set -euo pipefail
if [[ $# -ne 2 || $(id -u) -eq 0 ]]; then
    echo "Usage (as an unprivileged user): $0 BUILD_OR_BUNDLE_BIN_DIR SCRATCH_DIR" >&2
    exit 2
fi
bin=$(realpath "$1")
test_dir=$(cd -- "$(dirname -- "$0")" && pwd)
root=$(mktemp -d -- "$(realpath "$2")/kyte-meta-enospc.XXXXXXXX")
trap 'rm -rf -- "$root"' EXIT
mkdir "$root/mount"
truncate -s 32M "$root/meta.ext4"
mkfs.ext4 -q -F -b 4096 -m 0 "$root/meta.ext4"
sudo -n unshare --mount --propagation private sh -eu -c '
    mount -o loop,nosuid,nodev,noexec "$1/meta.ext4" "$1/mount"
    trap '\''umount "$1/mount"'\'' EXIT
    chown "$2:$3" "$1/mount"
    setpriv --reuid "$2" --regid "$3" --clear-groups python3 "$4/meta_enospc.py" "$1" "$5"
' sh "$root" "$(id -u)" "$(id -g)" "$test_dir" "$bin"
