#!/usr/bin/env python3
"""Measure the mounted filesystem beneath SPDK AIO on a private, fully written file."""
import argparse
import csv
import json
import os
from pathlib import Path
import platform
import random
import shutil
import subprocess
import tempfile
from statistics import median


SIZES_KIB = (4, 8, 16, 32, 64, 128, 256, 512, 1024, 4096)
QUEUE_SIZES_KIB = (4, 16, 64, 256, 1024)


def profiles():
    for size in SIZES_KIB:
        for operation in ("read", "write", "randread", "randwrite"):
            yield operation, size, 1, "completion"
        yield "randwrite", size, 1, "dsync"
        if size in QUEUE_SIZES_KIB:
            yield "randwrite", size, 1, "fdatasync"
            for operation in ("randread", "randwrite"):
                yield operation, size, 32, "completion"


def jobfile(path, image, args, round_index):
    cases = list(profiles())
    random.Random(20261119 + round_index).shuffle(cases)
    lines = ["[global]", f"filename={image}", f"size={args.file_mib}m", "allow_file_create=0",
             "direct=1", "invalidate=1", "numjobs=1", "time_based=1", f"runtime={args.seconds}",
             "ramp_time=1", "lat_percentiles=1", "clat_percentiles=0", "percentile_list=50:95:99:99.9",
             f"randseed={20261119 + round_index}", "exitall_on_error=1"]
    for operation, size, depth, ack in cases:
        name = f"{operation}-{size}-{depth}-{ack}"
        lines += ["", f"[{name}]", "stonewall=1", f"rw={operation}", f"bs={size}k", f"iodepth={depth}",
                  "ioengine=libaio" if ack == "completion" else "ioengine=psync"]
        if ack == "dsync":
            lines.append("sync=dsync")
        if ack == "fdatasync":
            lines.append("fdatasync=1")
    path.write_text("\n".join(lines) + "\n")


def latency(stats, prefix):
    percentiles = stats["percentile"]
    return {prefix + "mean_us": stats["mean"] / 1000,
            **{f"{prefix}{name}_us": percentiles[f"{p:.6f}"] / 1000
               for name, p in (("p50", 50), ("p95", 95), ("p99", 99), ("p999", 99.9))}}


def read_trial(path, number):
    jobs = json.loads(path.read_text())["jobs"]
    assert len(jobs) == len(list(profiles()))
    for job in jobs:
        operation, size, depth, ack = job["jobname"].split("-")
        io = job["read" if "read" in operation else "write"]
        if job["error"] or not io["total_ios"] or io["short_ios"] or io["drop_ios"]:
            raise RuntimeError(f"failed or incomplete IO in {job['jobname']}")
        row = dict(trial=number, operation=operation, size_kib=int(size), queue_depth=int(depth), ack=ack,
                   ios=io["total_ios"], iops=io["iops"], mib_s=io["bw_bytes"] / 2**20,
                   depth_32_percent=job["iodepth_level"]["32"], **latency(io["lat_ns"], ""))
        if ack == "fdatasync":
            sync = job["sync"]
            # fio 3.33 stores the completed sync sample count in lat_ns.N.
            samples = sync["lat_ns"]["N"]
            if abs(samples - row["ios"]) > 1 or not samples:
                raise RuntimeError("fio did not issue one fdatasync per write")
            row.update(sync_ios=samples, **latency(sync["lat_ns"], "sync_"))
        yield row


def write_csv(path, rows):
    keys = list(dict.fromkeys(k for row in rows for k in row))
    with path.open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=keys)
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--file-mib", type=int, default=2048)
    parser.add_argument("--seconds", type=int, default=4)
    parser.add_argument("--trials", type=int, default=3)
    args = parser.parse_args()
    if not args.data_dir.is_dir() or args.file_mib < 128 or min(args.trials, args.seconds) < 1:
        parser.error("use an existing scratch directory, a file of at least 128 MiB and positive trials/seconds")
    fio = shutil.which("fio")
    version = subprocess.check_output([fio, "--version"], text=True).strip() if fio else ""
    if not version.startswith("fio-"):
        parser.error("requires the Linux Flexible I/O Tester")
    args.output.mkdir(parents=True, exist_ok=False)
    args.output = args.output.resolve()
    mount = subprocess.check_output(["findmnt", "-J", "-T", str(args.data_dir), "-o", "SOURCE,FSTYPE,TARGET,OPTIONS"], text=True)
    manifest = dict(fio=version, kernel=platform.release(), cpus=sorted(os.sched_getaffinity(0)),
                    mount=json.loads(mount)["filesystems"][0], file_mib=args.file_mib,
                    runtime_seconds=args.seconds, ramp_seconds=1, trials=args.trials)
    (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    rows = []
    with tempfile.TemporaryDirectory(prefix="kyte-fio-", dir=args.data_dir.resolve()) as scratch:
        image = Path(scratch) / "working-set"
        with image.open("xb") as stream:
            os.posix_fallocate(stream.fileno(), 0, args.file_mib << 20)
        subprocess.run([fio, "--name=prepare", f"--filename={image}", "--allow_file_create=0",
                        f"--size={args.file_mib}m", "--rw=write", "--bs=1m", "--ioengine=libaio",
                        "--iodepth=16", "--direct=1", "--refill_buffers=1", "--end_fsync=1",
                        "--output-format=json", f"--output={args.output / 'prepare.json'}"], check=True)
        prepared = json.loads((args.output / "prepare.json").read_text())["jobs"][0]
        if prepared["error"] or prepared["write"]["io_bytes"] != args.file_mib << 20:
            raise RuntimeError("incomplete working-set initialization")
        for number in range(1, args.trials + 1):
            config = args.output / f"round-{number}.fio"
            raw = args.output / f"round-{number}.json"
            jobfile(config, image, args, number)
            subprocess.run([fio, "--output-format=json", f"--output={raw}", str(config)], check=True)
            rows.extend(read_trial(raw, number))
            print(f"completed fio round {number}", flush=True)
    write_csv(args.output / "trials.csv", rows)
    summary = []
    for operation, size, depth, ack in profiles():
        group = [r for r in rows if (r["operation"], r["size_kib"], r["queue_depth"], r["ack"]) ==
                 (operation, size, depth, ack)]
        keys = ("operation", "size_kib", "queue_depth", "ack")
        summary.append({**{k: group[0][k] for k in keys}, "min_ios_per_trial": min(r["ios"] for r in group),
                        **{k: round(median(r[k] for r in group), 4) for k in group[0]
                           if k not in (*keys, "trial", "ios", "sync_ios")}})
    write_csv(args.output / "summary.csv", summary)


if __name__ == "__main__":
    main()
