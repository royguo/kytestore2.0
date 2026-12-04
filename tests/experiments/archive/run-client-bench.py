#!/usr/bin/env python3
"""Historical same-wire SPDK malloc comparison using a saved client library.

For wire v2 versus v3, use run-rpc-crc-bench.py with matching complete before/after
binaries. The current server deliberately has no old-protocol compatibility.
"""
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

build, baseline, output = map(Path, sys.argv[1:])
output.mkdir(parents=True, exist_ok=True)
ansi = re.compile(r"\x1b\[[0-9;]*m")
paths = [build / "kyte_spdk_client_bench_current", build / "kyte_spdk_client_bench_legacy",
         build / "libkytestore_client.so.1.0.0", baseline / "libkytestore_client.so.1.0.0"]
(output / "provenance.json").write_text(json.dumps({
    "head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
    "working_tree": "uncommitted", "affinity": sorted(os.sched_getaffinity(0)),
    "sha256": {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in paths},
    "device": "SPDK malloc", "trials": 3,
    "affinity_policy": "first allowed CPU: server; remaining CPUs: ClientCore and producers",
    "server": "same current executable/server objects in all cases",
}, indent=2) + "\n")
rows = []
for trial in range(1, 4):
    cases = [("chunks", size, variant, channels, batch)
             for size in (65536, 1048576)
             for variant, channels, batch in (("legacy", 1, 1), ("current", 1, 1),
                                             ("current", 2, 64), ("current", 4, 64),
                                             ("current", 8, 64), ("current", 32, 64))]
    cases += [("auto", 65536, "current", 2, batch) for batch in (1, 64)]
    cases += [("scale", 65536, "current", channels, 64) for channels in (2, 32)]
    # Alternate order to reduce a fixed ordering/thermal bias.
    if trial % 2 == 0:
        cases.reverse()
    for mode, size, variant, channels, batch in cases:
        name = f"{mode}-{variant}-{size}-{channels}-{batch}-{trial}"
        env = os.environ.copy()
        if variant == "legacy":
            env["LD_LIBRARY_PATH"] = str(baseline) + ":" + env.get("LD_LIBRARY_PATH", "")
        result = subprocess.run([str(build / f"kyte_spdk_client_bench_{variant}"), mode,
                                 str(channels), str(batch), "32", str(size)],
                                capture_output=True, text=True, env=env, timeout=60)
        (output / (name + ".log")).write_text(result.stdout + result.stderr)
        if result.returncode:
            raise RuntimeError(f"failed {name}: {result.returncode}")
        lines = [line for line in ansi.sub("", result.stdout).splitlines()
                 if line.startswith(("mode,", "chunks,", "auto,", "scale,"))]
        data = list(csv.DictReader(lines))
        if len(data) != 2:
            raise RuntimeError(f"missing samples: {name}")
        rows.extend(dict(trial=trial, variant=variant, **row) for row in data)
    for count in (100000, 1000000):
        result = subprocess.run([str(build / "kyte_localkv_bench"), "kv", str(count), "5000000"],
                                capture_output=True, text=True, check=True, timeout=30)
        (output / f"metadata-{count}-{trial}.csv").write_text(result.stdout)
with (output / "clients.csv").open("w") as f:
    writer = csv.DictWriter(f, fieldnames=list(rows[0])); writer.writeheader(); writer.writerows(rows)
print(f"PASS {len(rows)} samples, {len(rows)//2} isolated SPDK processes, six metadata runs: {output}")
