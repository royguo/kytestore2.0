#!/usr/bin/env bash
set -euo pipefail
before=$(realpath "${1:?before build directory}")
after=$(realpath "${2:?after build directory}")
out=${3:?output directory}
mkdir -p "$out/before" "$out/after"
repeats=${REPEATS:-3}
ops=${OPS_PER_CONNECTION:-1000}
for rep in $(seq 1 "$repeats"); do
  order='before after'; if (( rep % 2 == 0 )); then order='after before'; fi
  for scenario in history tail one-writer one-writer-tail; do
    for readers in 1 8 32; do
      mode=hot-read; connections=$readers; offset=0
      if [[ $scenario == tail ]]; then offset=61440; fi
      if [[ $scenario == one-writer || $scenario == one-writer-tail ]]; then
        mode=$scenario; connections=$((readers+1))
      fi
      for variant in $order; do
        build=$before; if [[ $variant == after ]]; then build=$after; fi
        dir=$(mktemp -d "$out/data.XXXXXX")
        timeout 120s "$build/kyte_photon_kv_bench" "$dir" "$connections" "$ops" 4096 "$mode" 0 0 65536 "$offset" > "$out/$variant/$scenario-$readers-$rep.csv"
        rm -rf -- "$dir"
      done
    done
  done
done
