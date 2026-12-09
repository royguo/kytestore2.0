#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
usage() {
    cat <<'EOF'
Usage: ./build_plugins.sh --plugin NAME [plugin build options]
Build against the SDK from ./build.sh and publish to output/NAME/.
The release SDK is preferred. A debug-only build uses output/debug/sdk/.
Run ./build_plugins.sh --plugin rocksdb --help for the plugin's options.
EOF
}

case "${1:-}" in
    -h|--help) usage; exit 0 ;;
    --plugin) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; name=$2; shift 2 ;;
    --plugin=*) name=${1#*=}; shift ;;
    *) usage >&2; exit 2 ;;
esac
if [[ ! $name =~ ^[a-z][a-z0-9_-]*$ ]]; then
    echo "Invalid plugin name: $name" >&2
    exit 2
fi
driver="$root/plugin/$name/build.sh"
if [[ ! -f $driver || ! -x $driver ]]; then
    echo "No build script for plugin '$name'. See plugin/README.md for available plugins." >&2
    exit 2
fi

sdk="$root/output/release/sdk"
if [[ ! -f "$sdk/manifest.json" && -f "$root/output/debug/sdk/manifest.json" ]]; then
    sdk="$root/output/debug/sdk"
fi
exec "$driver" --sdk "$sdk" --output "$root/output/$name" "$@"
