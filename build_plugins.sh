#!/usr/bin/env bash
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
usage() {
    cat <<'EOF'
Usage: ./build_plugins.sh --plugin NAME [--debug|--release|--sdk PREFIX] [--output DIR] [plugin build options]
       ./build_plugins.sh --list-plugins
Build only the selected plugin against an existing SDK. Defaults to output/NAME/.
Use output/release/sdk/ when available, otherwise output/debug/sdk/.
Run ./build.sh --plugin NAME --help for the selected driver's options.
EOF
}

valid_name() { [[ $1 =~ ^[a-z][a-z0-9_-]*$ ]]; }
has_driver() { [[ -f "$root/plugin/$1/build.sh" && -x "$root/plugin/$1/build.sh" ]]; }

if [[ $# == 1 && $1 == --list-plugins ]]; then
    for dir in "$root"/plugin/*; do
        candidate=${dir##*/}
        if valid_name "$candidate" && has_driver "$candidate"; then echo "$candidate"; fi
    done
    exit 0
fi

name=
sdk=
profile=
output=
options=()
help=false
while (($#)); do
    case "$1" in
        --list-plugins) usage >&2; exit 2 ;;
        --plugin|--plugin=*)
            [[ -z $name ]] || { echo 'Select only one plugin per build.' >&2; exit 2; }
            if [[ $1 == --plugin ]]; then
                [[ $# -ge 2 ]] || { usage >&2; exit 2; }
                name=$2; shift 2
            else
                name=${1#*=}; shift
            fi
            valid_name "$name" || { echo "Invalid plugin name: $name" >&2; exit 2; } ;;
        --sdk|--output)
            [[ $# -ge 2 && -n $2 && $2 != --* ]] || { usage >&2; exit 2; }
            if [[ $1 == --sdk ]]; then
                [[ -z $profile && -z $sdk ]] || { usage >&2; exit 2; }
                sdk=$2
            else
                [[ -z $output ]] || { usage >&2; exit 2; }
                output=$2
            fi
            shift 2 ;;
        --debug|--release)
            [[ -z $profile && -z $sdk ]] || { usage >&2; exit 2; }
            profile=${1#--}; shift ;;
        --help|-h) help=true; shift ;;
        *) options+=("$1"); shift ;;
    esac
done

if [[ -z $name ]]; then
    if "$help"; then usage; exit 0; fi
    usage >&2; exit 2
fi
if ! has_driver "$name"; then
    echo "No executable plugin/$name/build.sh. Run ./build.sh --list-plugins for available plugins." >&2
    exit 2
fi
driver="$root/plugin/$name/build.sh"
if "$help"; then exec "$driver" --help; fi

if [[ -z $sdk ]]; then
    if [[ -z $profile && ! -f "$root/output/release/sdk/manifest.json" && -f "$root/output/debug/sdk/manifest.json" ]]; then
        profile=debug
    fi
    sdk="$root/output/${profile:-release}/sdk"
fi
if [[ ! -f "$sdk/manifest.json" && ! -f "$sdk/include/kytestore/c/blob.h" ]]; then
    echo "KyteStore SDK not found at '$sdk'. Build it with ./build.sh or pass --sdk PREFIX." >&2
    exit 2
fi
exec "$driver" --sdk "$sdk" --output "${output:-$root/output/$name}" "${options[@]}"
