#!/usr/bin/env bash
set -euo pipefail
# BUILD_DIR must contain Release kyte_localkv_bench and kyte_photon_kv_bench.
build=$(realpath "${1:?build directory}")
out=${2:?output directory}
mkdir -p "$out"
ops=${OPS_PER_CONNECTION:-1000}
repeats=${REPEATS:-3}
for rep in $(seq 1 "$repeats"); do
  for records in 100000 1000000; do
    for implementation in map kv; do
      "$build/kyte_localkv_bench" "$implementation" "$records" 2000000 > "$out/kv-$implementation-$records-$rep.csv"
    done
  done
  for mode in append read mixed hot-read hot-append; do
    for concurrency in 1 8 32; do
      # Keep data on the selected workspace filesystem, not /tmp.
      dir=$(mktemp -d "$out/data.XXXXXX")
      timeout 120s "$build/kyte_photon_kv_bench" "$dir" "$concurrency" "$ops" 4096 "$mode" > "$out/rpc-$mode-$concurrency-$rep.csv"
      rm -rf -- "$dir" # Only the benchmark-owned mktemp directory.
    done
  done
done

# Stress checkpoints with 100k synthetic directory records (no corresponding data files).
# Interval is delay between completed dumps, not an asserted dump frequency.
for rep in $(seq 1 "$repeats"); do
  for interval in 0 100000; do
    dir=$(mktemp -d "$out/data.XXXXXX")
    timeout 120s "$build/kyte_photon_kv_bench" "$dir" 8 "$ops" 4096 mixed "$interval" 100000 > "$out/checkpoint-$interval-$rep.csv"
    rm -rf -- "$dir"
  done
done
