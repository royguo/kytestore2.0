#!/usr/bin/env python3
"""Compare periodic Chunk metadata snapshots on/off with one Release binary and client."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

from maintenance_scheduler import aio, measure, measurement_image_bytes


def metric(text, name, **labels):
    for fields, value in re.findall(rf"^kytestore_chunkserver_{name}\{{([^\n}}]*)\}} (\S+)$", text, re.M):
        if all(f'{key}="{label}"' in fields for key, label in labels.items()):
            return float(value)
    raise ValueError(f"missing metric {name} {labels}")


def collect(node, row):
    text = node.metrics()
    for field in ("periodic_total", "forced_total", "noops_total", "barrier_hold_seconds",
                  "barrier_wait_seconds", "snapshot_seconds",
                  "overlapping_appends_total"):
        row["chunk_meta_checkpoint_" + field] = metric(text, "chunk_meta_checkpoint_" + field)
    row["journal_segment_rotation_seconds"] = metric(text, "journal_segment_rotation_seconds")
    for op in ("read", "append"):
        labels = dict(operation=op)
        count = metric(text, "request_duration_seconds_count", **labels)
        row[op]["server_mean_us"] = 1e6 * metric(text, "request_duration_seconds_sum", **labels) / count
        labels["stage"] = "backend_io"
        samples = metric(text, "stage_duration_seconds_count", **labels)
        row[op]["backend_mean_us"] = 1e6 * metric(text, "stage_duration_seconds_sum", **labels) / samples
        row[op]["backend_samples"] = int(samples)
        if row["workload"] == "data_only":
            aio.require(count == samples == row[op]["n"], f"{op} RPC and backend sample populations differ")


def fio_control(args, cpu):
    # Each 16,328-byte data RPC covers four physical pages on the same Chunk.
    # Follow each sequential write with a read of those same four pages.
    pairs = 5000
    os.sched_setaffinity(0, {cpu})
    with tempfile.TemporaryDirectory(dir=args.data_dir, prefix="kyte-fio-pair-") as scratch:
        image = Path(scratch).resolve() / "extent"
        with image.open("xb") as extent:
            os.posix_fallocate(extent.fileno(), 0, pairs * 16384)
        common = ["fio", "--ioengine=libaio", "--direct=1", "--iodepth=1", "--bs=16k",
                  "--allow_file_create=0", "--output-format=json"]
        prepared = args.output / "fio-prepare.json"
        subprocess.run([*common, "--name=prepare", f"--filename={image}", "--rw=write", f"--size={pairs*16384}",
                        "--end_fsync=1", f"--output={prepared}"], check=True)
        job = json.loads(prepared.read_text())["jobs"][0]
        aio.require(job["error"] == 0 and job["write"]["io_bytes"] == pairs*16384, "incomplete fio extent preparation")
        log = Path(scratch) / "alternating.iolog"
        log.write_text(f"fio version 2 iolog\n{image} add\n{image} open\n" +
                       "".join(f"{image} write {i*16384} 16384\n{image} read {i*16384} 16384\n" for i in range(pairs)) +
                       f"{image} close\n")
        for number in range(1, args.rounds + 1):
            raw = args.output / f"fio-sequential-pair-{number}.json"
            subprocess.run([*common, "--name=alternating", f"--read_iolog={log}", "--replay_no_stall=1",
                            "--lat_percentiles=1", "--percentile_list=50:95:99:99.9", f"--output={raw}"], check=True)
            job = json.loads(raw.read_text())["jobs"][0]
            aio.require(job["error"] == 0 and job["read"]["total_ios"] == job["write"]["total_ios"] == pairs,
                        "incomplete alternating fio control")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("server", "client-lib", "output", "data-dir"):
        parser.add_argument("--" + key, type=Path, required=True)
    parser.add_argument("--separate-meta-dir", type=Path, help="additional mixed runs with metadata on another filesystem")
    parser.add_argument("--client-cpus", nargs="+", type=int, required=True)
    parser.add_argument("--seconds", type=int, default=10)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--fio-control", action="store_true", help="measure QD1 16 KiB sequential write/read pairs")
    args = parser.parse_args()
    host_cpus = os.sched_getaffinity(0)
    if args.seconds < 6 or args.rounds < 1 or host_cpus.intersection(args.client_cpus):
        parser.error("use >=6 seconds, positive rounds and separate host/client CPUs")
    if args.separate_meta_dir and args.separate_meta_dir.stat().st_dev == args.data_dir.stat().st_dev:
        parser.error("--separate-meta-dir must be on another filesystem")
    args.output.mkdir(parents=True, exist_ok=False)
    aio.IMAGE_ROOT = args.data_dir.resolve()
    scopes = [("mixed", "shared"), ("data_only", "shared")]
    if args.separate_meta_dir:
        scopes.append(("mixed", "separate"))
    variants = [(workload, placement, us) for workload, placement in scopes for us in (0, 100000)]
    manifest = dict(server_sha256=hashlib.sha256(args.server.read_bytes()).hexdigest(),
                    client_sha256=hashlib.sha256(args.client_lib.read_bytes()).hexdigest(),
                    host_cpus=sorted(host_cpus), client_cpus=args.client_cpus, seconds=args.seconds,
                    rounds=args.rounds, data_device=args.data_dir.stat().st_dev,
                    separate_meta_device=args.separate_meta_dir.stat().st_dev if args.separate_meta_dir else None)
    (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    with (args.output / "trials.jsonl").open("x") as out:
        for index in range(args.rounds):
            order = variants if index % 2 == 0 else reversed(variants)
            for workload, placement, us in order:
                os.sched_setaffinity(0, host_cpus)
                node = aio.AioServer(args.output / f"{index}-{workload}-{placement}-{us}", args.server.resolve(), index,
                                     measurement_image_bytes(args.seconds))
                sample_rate = 1 if workload == "data_only" else 64
                options = [f"--chunk-meta-checkpoint-interval-us={us}", "--chunk-meta-checkpoint-batch-records=16",
                           f"--metrics-sample-every={sample_rate}", "--request-timeout-us=5000000"]
                external = None
                try:
                    if placement == "separate":
                        external = tempfile.TemporaryDirectory(dir=args.separate_meta_dir, prefix="kyte-meta-")
                        node.meta = Path(external.name)
                        options.append("--meta-dir=" + str(node.meta))
                    node.start(extra=options)
                    row = measure(node, args.client_lib.resolve(), args.seconds, args.client_cpus, us > 0, workload == "mixed")
                    row.update(workload=workload, placement=placement, round=index + 1, interval_us=us,
                               sample_every=sample_rate)
                    collect(node, row)
                    node.stop()
                finally:
                    if node.process is not None:
                        node.stop(crash=True)
                    if external:
                        external.cleanup()
                shutil.rmtree(node.image_directory)
                print(json.dumps(row), file=out, flush=True)
                print(node.root.name, row["ops_per_s"], flush=True)
    if args.fio_control:
        fio_control(args, min(host_cpus))


if __name__ == "__main__":
    main()
