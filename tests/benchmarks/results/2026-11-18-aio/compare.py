#!/usr/bin/env python3
"""Interleaved SDK/RPC/SPDK AIO trials on exclusive temporary image files."""
import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import re
import statistics
import subprocess
import tempfile
import time

CASES = {
    "4k": (8, 8, 4 << 10, 2048),
    "8k": (8, 8, 8 << 10, 1024),
    "16k": (8, 8, 16 << 10, 512),
    "32k": (8, 8, 32 << 10, 256),
    "64k": (8, 8, 64 << 10, 128),
    "128k": (8, 8, 128 << 10, 64),
    "64k-2ch": (2, 32, 64 << 10, 32),
    "64k-32ch": (32, 32, 64 << 10, 32),
    "1m": (2, 8, 1 << 20, 32),
    "16m": (2, 2, 16 << 20, 8),
    "64m": (2, 1, 64 << 20, 4),
}

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--build", type=Path, required=True)
    p.add_argument("--data-dir", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--cpus", default="14,16,18,20,24,26,28,30")
    p.add_argument("--trials", type=int, default=5)
    p.add_argument("--cases", default=",".join(CASES))
    a = p.parse_args()
    cases = a.cases.split(",")
    if a.trials < 1 or any(case not in CASES for case in cases):
        p.error("positive trials and known cases required")
    data = a.data_dir.resolve(strict=True)
    if not data.is_dir():
        p.error("data-dir must be an existing directory")
    os.sched_setaffinity(0, {int(cpu) for cpu in a.cpus.split(",")})
    a.output.mkdir(parents=True, exist_ok=False)
    variants = [("baseline", a.baseline.resolve()), ("dma", a.build.resolve())]
    mount = json.loads(subprocess.check_output(["findmnt", "-J", "-T", str(data), "-o", "TARGET,SOURCE,FSTYPE,OPTIONS"], text=True))
    source = mount["filesystems"][0]["source"]
    disk_stat = Path("/sys/class/block") / Path(source).name / "stat"
    manifest = {
        "head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "kernel": platform.platform(), "cpus": sorted(os.sched_getaffinity(0)),
        "data_dir": str(data), "mount": mount, "cases": {case: CASES[case] for case in cases},
        "trials": a.trials, "warmups": 1, "started": time.time(), "status": "running",
        "scope": "SPDK AIO regular files, preallocated fresh extents, verified live O_DIRECT descriptor; TCP loopback; no physical NVMe passthrough",
        "lifecycle": "volatile benchmark lifecycle; IO completion ACK, not durability/flush throughput",
        "disk_stats_scope": "whole guest block device around setup+IO+close, includes unrelated activity; not attributed benchmark bandwidth",
        "sha256": {}, "libraries": {}, "runs": [],
    }
    rows = []
    try:
        for name, directory in variants:
            cache = (directory / "CMakeCache.txt").read_text()
            for flag in ["KYTE_ENABLE_FAULT_INJECTION", "KYTE_ENABLE_COVERAGE"]:
                if f"{flag}:BOOL=OFF" not in cache:
                    raise RuntimeError("performance runs require coverage/fault injection OFF")
            for file in ["chunkserver_bench", "libkytestore_client.so.1", "CMakeCache.txt"]:
                path = directory / file
                manifest["sha256"][str(path)] = hashlib.sha256(path.read_bytes()).hexdigest()
            env = os.environ | {"LD_LIBRARY_PATH": str(directory) + ":" + os.environ.get("LD_LIBRARY_PATH", "")}
            libraries = subprocess.check_output(["ldd", str(directory / "chunkserver_bench")], env=env, text=True)
            if str(directory / "libkytestore_client.so.1") not in libraries:
                raise RuntimeError("Client library resolved outside variant build")
            manifest["libraries"][name] = libraries
        for case in cases:
            channels, threads, size, iterations = CASES[case]
            folder = a.output / case
            folder.mkdir()
            for trial in range(a.trials + 1):
                order = variants if trial % 2 == 0 else list(reversed(variants))
                for name, directory in order:
                    with tempfile.TemporaryDirectory(prefix="aio-trial-", dir=data) as image_dir:
                        command = [str(directory / "chunkserver_bench"), "--directory", image_dir,
                                   "--backend", "spdk-aio", "--mode", "chunks", "--channels", str(channels),
                                   "--batch", "64", "--threads", str(threads), "--bytes", str(size),
                                   "--iterations", str(iterations), "--metrics-output", str((folder / f"{trial}-{name}-stages.csv").resolve())]
                        env = os.environ | {"LD_LIBRARY_PATH": str(directory) + ":" + os.environ.get("LD_LIBRARY_PATH", "")}
                        run = {"case": case, "trial": trial, "variant": name, "command": command, "started": time.time()}
                        if disk_stat.exists():
                            run["disk_before"] = [int(v) for v in disk_stat.read_text().split()]
                        manifest["runs"].append(run)
                        result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=180)
                        run.update(returncode=result.returncode, elapsed=time.time()-run["started"])
                        if disk_stat.exists():
                            run["disk_after"] = [int(v) for v in disk_stat.read_text().split()]
                        (folder / f"{trial}-{name}.log").write_text(result.stdout + result.stderr)
                        if result.returncode or "direct_io=1" not in result.stderr:
                            raise RuntimeError(f"{case}/{trial}/{name}: failed or O_DIRECT was not verified")
                        image = Path(image_dir) / "device.img"
                        run["image_bytes"] = image.stat().st_size
                        run["allocated_bytes"] = image.stat().st_blocks * 512
                        lines = [line for line in re.sub(r"\x1b\[[0-9;]*m", "", result.stdout).splitlines()
                                 if line.startswith(("backend,", "spdk-aio,"))]
                        samples = list(csv.DictReader(io.StringIO("\n".join(lines))))
                        if len(samples) != 2:
                            raise RuntimeError("expected verified Append and Read results")
                        if trial:
                            rows.extend(dict(case=case, variant=name, trial=trial, **row) for row in samples)
                print(f"{case} trial={trial} passed", flush=True)
            for operation in ["append", "read"]:
                groups = [[row for row in rows if row["case"] == case and row["variant"] == name and row["op"] == operation]
                          for name, _ in variants]
                rates = [statistics.median(float(row["mib_s"]) for row in group) for group in groups]
                print(case, operation, rates, "change_percent", 100*(rates[1]/rates[0]-1), flush=True)
        manifest["status"] = "passed"
    finally:
        manifest["finished"] = time.time()
        (a.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        if rows:
            with (a.output / "results.csv").open("w") as out:
                writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
                writer.writeheader()
                writer.writerows(rows)

if __name__ == "__main__":
    main()
