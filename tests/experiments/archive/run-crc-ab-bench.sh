#!/usr/bin/env bash
set -euo pipefail
before=$(realpath "${1:?before build directory}")
after=$(realpath "${2:?after build directory}")
out=${3:?output directory}
mkdir -p "$out/before" "$out/after" "$out/portable"
repeats=${REPEATS:-3}
ops=${OPS_PER_CONNECTION:-1000}
for rep in $(seq 1 "$repeats"); do
  order='before after'
  if (( rep % 2 == 0 )); then order='after before'; fi
  for variant in $order; do
    build=$before; if [[ $variant == after ]]; then build=$after; fi
    "$build/kyte_localkv_bench" crc 4096 200000 > "$out/$variant/crc-$rep.csv"
  done
  if [[ -x $after/kyte_localkv_portable_bench ]]; then
    "$after/kyte_localkv_portable_bench" crc 4096 200000 > "$out/portable/crc-$rep.csv"
  fi
  for mode in read append mixed hot-read hot-append; do
    for concurrency in 1 8 32; do
      for variant in $order; do
        build=$before; if [[ $variant == after ]]; then build=$after; fi
        dir=$(mktemp -d "$out/data.XXXXXX")
        timeout 120s "$build/kyte_photon_kv_bench" "$dir" "$concurrency" "$ops" 4096 "$mode" > "$out/$variant/rpc-$mode-$concurrency-$rep.csv"
        rm -rf -- "$dir"
      done
    done
  done
  for interval in 0 100000; do
    for variant in $order; do
      build=$before; if [[ $variant == after ]]; then build=$after; fi
      dir=$(mktemp -d "$out/data.XXXXXX")
      timeout 120s "$build/kyte_photon_kv_bench" "$dir" 8 "$ops" 4096 mixed "$interval" 100000 > "$out/$variant/checkpoint-$interval-$rep.csv"
      rm -rf -- "$dir"
    done
  done
done
