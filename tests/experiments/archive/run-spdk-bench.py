#!/usr/bin/env python3
"""Serial, content-checked malloc-bdev baselines. Never opens a raw disk."""
import csv
from io import StringIO
import os
from pathlib import Path
import re
import subprocess
import sys
build, system_build, output = map(Path, sys.argv[1:])
output.mkdir(parents=True, exist_ok=True)
ansi = re.compile(r"\x1b\[[0-9;]*m")
rows = []
for trial in range(1, 4):
    for size in (4096, 65536, 1048576):
        for batch, cache in ((1, 0), (1, 1), (16, 1), (64, 1)):
            name = f"layers-{size}-{batch}-{cache}-{trial}"
            result = subprocess.run([str(build / "kyte_spdk_layers_bench"), str(batch), str(cache), str(size)], capture_output=True, text=True, timeout=60)
            (output / (name + ".log")).write_text(result.stdout + result.stderr)
            if result.returncode:
                raise RuntimeError(f"benchmark failed: {name}; {result.returncode}")
            clean = ansi.sub("", result.stdout)
            lines = [line for line in clean.splitlines() if line.startswith(("layer,", "blobstore,", "chunkfs,", "store,", "rpc,", "sdk,"))]
            data = list(csv.DictReader(lines))
            if len(data) != 10:
                raise RuntimeError(f"incomplete benchmark: {name}")
            (output / (name + ".csv")).write_text("\n".join(lines) + "\n")
            rows.extend(dict(trial=trial, **row) for row in data)
    for allocator, directory in (("jemalloc", build), ("system", system_build)):
        result = subprocess.run([str(directory / "kytestore_memory_bench")], capture_output=True, text=True, check=True, timeout=30)
        (output / f"memory-{allocator}-{trial}.csv").write_text(result.stdout)
with (output / "layers.csv").open("w") as f:
    writer = csv.DictWriter(f, fieldnames=list(rows[0])); writer.writeheader(); writer.writerows(rows)
print(f"PASS {len(rows)} measured rows (36 isolated SPDK processes), six allocator runs; output={output}")
