#!/usr/bin/env python3
"""Seeded chaos runner; retains all evidence and returns nonzero on any invariant failure."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time
import traceback


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("suite", choices=("chunkserver", "metaserver", "cluster"))
    p.add_argument("--build-dir", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--backend", choices=("spdk-aio", "file"), default="spdk-aio")
    p.add_argument("--data-dir", type=Path, help="existing scratch directory for exclusive AIO images")
    p.add_argument("--seed", type=int, default=17001)
    p.add_argument("--trials", type=int, default=20)
    p.add_argument("--rounds", type=int, default=3)
    group = p.add_mutually_exclusive_group()
    group.add_argument("--replica-faults-only", action="store_true",
                       help="run the SPDK AIO repair, publication and reclamation fault matrix only")
    group.add_argument("--scrub-only", action="store_true",
                       help="exercise automatic repair past 300 seconds and foreground pressure on production SPDK AIO")
    group.add_argument("--create-scale", type=int, nargs=4, metavar=("BLOBS", "CONNECTIONS", "IO_DEPTH", "OPEN_HANDLES"),
                       help="run only the concurrent Create and crash/reopen test on kytestore_chunkserver")
    a = p.parse_args()
    if a.suite != "chunkserver":
        p.exit(77, f"UNSUPPORTED: {a.suite} has no service implementation yet.\n")
    if a.seed < 0 or not 0 < a.trials <= 100000 or not 0 < a.rounds <= 1000:
        p.error("invalid seed/trials/rounds")
    if (a.replica_faults_only or a.scrub_only) and a.backend != "spdk-aio":
        p.error("replica and scrub scenarios require --backend spdk-aio")
    build = a.build_dir.resolve(strict=True)
    config = (build / "CMakeCache.txt").read_text()
    if a.create_scale:
        blobs, connections, depth, handles = a.create_scale
        if (a.backend != "spdk-aio" or blobs < 3 or not 2 <= connections <= min(blobs, 65532)
                or not 2 <= depth <= 256 or not 2 <= handles <= 65536):
            p.error("create-scale needs SPDK AIO, at least 3 blobs, 2..min(blobs, 65532) connections, "
                    "2..256 IO depth and 2..65536 open handles")
    elif not a.scrub_only and "KYTE_ENABLE_FAULT_INJECTION:BOOL=ON" not in config:
        p.error("chaos requires a dedicated KYTE_ENABLE_FAULT_INJECTION=ON build")
    if a.backend == "spdk-aio":
        if "KYTE_ENABLE_SPDK:BOOL=ON" not in config:
            p.error("AIO chaos requires KYTE_ENABLE_SPDK=ON")
        if a.data_dir is None or not a.data_dir.is_dir():
            p.error("AIO chaos requires --data-dir pointing to an existing scratch directory")
        from aio import run
        binary = build / ("kytestore_chunkserver" if a.create_scale or a.scrub_only else "chunkserver_chaos")
        manifest = {"backend": "spdk-aio", "seed": a.seed, "trials": a.trials, "rounds": [], "command": sys.argv,
                    "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                    "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest()}
        if a.create_scale:
            manifest["create_scale"] = dict(blobs=blobs, connections=connections, io_depth=depth, open_handles=handles)
        else:
            manifest["scope"] = "scrub" if a.scrub_only else ("replica" if a.replica_faults_only else "full")
            manifest["client_sha256"] = {name: hashlib.sha256((build/name).read_bytes()).hexdigest()
                                         for name in ("kytestore_ut", "libkytestore_client.so")}
            fixtures = ("chaos/run.py", "chaos/aio.py", "chaos/append_decision.py", "chaos/crash.py",
                        "chaos/rpc_trace.py", "chaos/recovery_receipts.py", "chaos/replica_faults.py", "chaos/replica_lifecycle.py", "chaos/target_binding.py",
                        "benchmarks/replica_repair.py", "experiments/maintenance_scheduler.py")
            tests = Path(__file__).resolve().parents[1]
            manifest["fixture_sha256"] = {name: hashlib.sha256((tests/name).read_bytes()).hexdigest() for name in fixtures}
        a.output.mkdir(parents=True, exist_ok=False)
        failed = False
        try:
            for n in range(a.rounds):
                output = a.output.resolve() / f"round-{n}"
                output.mkdir()
                started = time.monotonic()
                row = {"seed": a.seed+n, "exit": 1}
                manifest["rounds"].append(row)
                try:
                    result = run(binary, output, a.data_dir.resolve(), a.seed+n, a.trials,
                                 create_scale=a.create_scale, replica_only=a.replica_faults_only, scrub_only=a.scrub_only)
                except Exception as error:
                    row["error"] = str(error)
                    traceback.print_exc()
                    result = 1
                row.update(exit=result, seconds=round(time.monotonic()-started, 3))
                (a.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
                if result != 0:
                    failed = True
                    break
        finally:
            manifest["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
            (a.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        return int(failed)
    binary = build / "chunkserver_chaos"
    a.output.mkdir(parents=True, exist_ok=False)
    output = a.output.resolve()
    manifest = {"suite": a.suite, "seed": a.seed, "trials": a.trials, "rounds": a.rounds,
                "backend": "Photon native AIO files", "schema": 1,
                "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(), "runs": []}
    try:
        for n in range(a.rounds):
            disk = output / f"round-{n}"; disk.mkdir()
            command = [str(binary), str(a.seed + n), str(a.trials), str(disk)]
            with (output / f"round-{n}.log").open("w") as log:
                result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, timeout=max(60, a.trials * 2))
            manifest["runs"].append({"seed": a.seed + n, "command": command, "exit": result.returncode})
            if result.returncode:
                raise RuntimeError(f"chaos failed: round {n}; artifacts retained at {output}")
            print(f"PASS seed={a.seed + n} trials={a.trials}", flush=True)
        manifest["status"] = "passed"
    finally:
        (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
