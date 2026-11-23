#!/usr/bin/env python3
"""Three serial before/after trials; frozen full v2 executable, latest v3 executable.

No compatibility mode is added to the current protocol. The saved before build
must contain its own matching client .so and SPDK benchmark executable.
"""
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys

before, after, output = map(Path, sys.argv[1:])
output.mkdir(parents=True, exist_ok=True)
ansi = re.compile(r"\x1b\[[0-9;]*m")
affinity = sorted(os.sched_getaffinity(0))
paths = [root / name for root in (before, after) for name in
         ("kyte_localkv_bench", "kyte_spdk_client_bench_current", "libkytestore_client.so.1")]
(output / "provenance.json").write_text(json.dumps({
    "head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
    "working_tree": "uncommitted", "trials": 3, "affinity": affinity,
    "crc_cpu": affinity[0], "device": "SPDK malloc, no physical NVMe",
    "comparison": "complete before versus complete after change, not isolated wire CRC cost",
    "sha256": {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in paths},
}, indent=2) + "\n")

crc_rows, rpc_rows = [], []
def run(root, name, args, trial, micro=False):
    env = dict(os.environ)
    env["LD_LIBRARY_PATH"] = str(root) + ":" + env.get("LD_LIBRARY_PATH", "")
    command = [str(root / name), *map(str, args)]
    if micro:
        command = ["taskset", "-c", str(affinity[0]), *command]
    result = subprocess.run(command, env=env, capture_output=True, text=True, timeout=90)
    variant = "before" if root == before else "after"
    label = f"{name}-{variant}-{'-'.join(map(str,args))}-{trial}"
    (output / (label + ".log")).write_text(result.stdout + result.stderr)
    if result.returncode:
        raise RuntimeError(f"{label} failed: {result.returncode}")
    lines = [line for line in ansi.sub("", result.stdout).splitlines()
             if line.startswith(("implementation,", "Crc32c,", "mode,", "chunks,", "auto,"))]
    rows = list(csv.DictReader(io.StringIO("\n".join(lines))))
    assert len(rows) == (1 if micro else 2), label
    return [dict(trial=trial, variant=variant, **row) for row in rows]

for trial in range(1, 4):
    order = (before, after) if trial % 2 else (after, before)
    for size in (4096, 1 << 20, 16 << 20, 64 << 20):
        for root in order:
            crc_rows.extend(run(root, "kyte_localkv_bench", ("crc", size, (512 << 20) // size), trial, True))
    for mode, size in (("chunks", 65536), ("chunks", 1 << 20), ("auto", 65536)):
        for root in order:
            rpc_rows.extend(run(root, "kyte_spdk_client_bench_current", (mode, 2, 64, 32, size), trial))
    for size, threads in ((4 << 20, 8), (16 << 20, 2), (64 << 20, 1)):
        rpc_rows.extend(run(after, "kyte_spdk_client_bench_current", ("chunks", 2, 64, threads, size), trial))
    print(f"completed trial {trial}", flush=True)

for size in (4096, 1 << 20, 16 << 20, 64 << 20):
    assert len({r["checksum"] for r in crc_rows if int(r["bytes"]) == size}) == 1
for name, rows in (("crc.csv", crc_rows), ("rpc.csv", rpc_rows)):
    with (output / name).open("w") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0])); writer.writeheader(); writer.writerows(rows)
print(f"PASS {len(crc_rows)} CRC and {len(rpc_rows)} RPC rows; checksums/content checked: {output}")
