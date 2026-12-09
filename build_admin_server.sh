#!/usr/bin/env bash
set -euo pipefail

repo=$(cd -- "$(dirname -- "$0")" && pwd)
src=$repo/adminserver
out=$repo/output/release/adminserver
cache=${XDG_CACHE_HOME:-$HOME/.cache}/kytestore-admin
monitoring=false
usage() {
  cat <<'EOF'
Usage: ./build_admin_server.sh [--with-monitoring] [--output DIR] [--cache DIR]
Build the standalone Linux console with Go 1.22+. The optional offline package
includes Prometheus and Grafana OSS. Downloads are verified against pinned SHA-256
digests. Prepopulate the cache with the filenames in adminserver/monitoring.lock
to build the monitoring bundle without fetching upstream archives.
EOF
}
while (($#)); do
  case $1 in
    --with-monitoring) monitoring=true; shift ;;
    --output) out=${2:?missing output directory}; shift 2 ;;
    --cache) cache=${2:?missing cache directory}; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done
command -v go >/dev/null || { echo "Install Go 1.22 or later to build AdminServer." >&2; exit 1; }
mkdir -p "$out"
out=$(cd "$out" && pwd)
arch=$(go env GOHOSTARCH)
version=$(cat "$src/VERSION")
variant=
if $monitoring; then
  [[ $arch == amd64 ]] || { echo "The pinned monitoring bundle supports Linux x86_64." >&2; exit 1; }
  variant=-monitoring
  mkdir -p "$cache"
  cache=$(cd "$cache" && pwd)
fi
stage=$(mktemp -d "$out/.stage.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
name="kytestore-adminserver$variant-v$version-linux-$arch"
dest=$stage/$name
mkdir -p "$dest/bin" "$dest/licenses"
(cd "$src" && CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -mod=readonly -buildvcs=false -trimpath -ldflags='-s -w' -o "$dest/bin/kytestore-admin" .)
cp "$src/deploy.sh" "$src/README.md" "$src/LICENSE" "$dest/"
cp "$src/licenses/"* "$dest/licenses/"
cp "$(go env GOROOT)/LICENSE" "$dest/licenses/Go.txt"
if $monitoring; then
  while read -r component file digest url; do
    [[ -n $component && $component != \#* ]] || continue
    archive="$cache/$file"
    if [[ ! -f $archive ]]; then
      curl --fail --show-error --location --retry 3 --connect-timeout 15 -o "$stage/$file" "$url"
      echo "$digest  $stage/$file" | sha256sum --check --status || { echo "Checksum mismatch: $file" >&2; exit 1; }
      mv -f "$stage/$file" "$archive"
    fi
    echo "$digest  $archive" | sha256sum --check --status || { echo "Checksum mismatch: $archive" >&2; exit 1; }
    mkdir -p "$dest/monitoring/$component"
    tar -xzf "$archive" --strip-components=1 --no-same-owner -C "$dest/monitoring/$component"
  done < "$src/monitoring.lock"
  cp "$src/monitoring.lock" "$dest/licenses/"
fi
tar -C "$stage" -czf "$stage/$name.tar.gz" "$name"
mv "$stage/$name.tar.gz" "$out/"
(cd "$out" && sha256sum "$name.tar.gz" > "$name.tar.gz.sha256")
echo "$out/$name.tar.gz"
