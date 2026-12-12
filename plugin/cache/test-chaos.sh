#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
if [[ $# != 2 && ( $# != 3 || ${3:-} != "--large-files" && ${3:-} != "--forwarding" ) ]]; then
    echo "Usage: $0 CORE_BUILD_DIR CACHE_BUILD_DIR [--large-files|--forwarding]" >&2
    exit 2
fi
probe="$2/kytestore_cache_contract"
if [[ ! -x "$probe" ]]; then probe="$2/plugin/cache/kytestore_cache_contract"; fi
exec python3 "$root/tests/ut/with_postgres.py" python3 "$root/plugin/cache/tests/chaos.py" \
    --core "$1" --probe "$probe" "${@:3}"
