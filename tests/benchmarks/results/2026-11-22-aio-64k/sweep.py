"""Measure the production SPDK AIO path with one 64 KiB SDK request per caller."""
import argparse
import csv
from datetime import datetime
import json
from pathlib import Path
import random
import subprocess
import tempfile


def now():
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def trial(binary, scratch, raw, block, position, callers, depth, cpus):
    # Keep low-concurrency Chunks at or below 128 MiB of user data.
    operations = 1024 if block == 0 else min(8192, 2048 * callers)
    name = f"{block:02d}-c{callers:02d}-d{depth:02d}"
    stages = raw / f"{name}-metrics.csv"
    with tempfile.TemporaryDirectory(prefix="aio-image-", dir=scratch) as image:
        command = ["taskset", "-c", cpus, str(binary), "--backend", "spdk-aio",
                   "--directory", image, "--mode", "chunks", "--bytes", "65536",
                   "--channels", str(callers), "--threads", str(callers), "--batch", "1",
                   "--iterations", str(operations // callers), "--io-depth", str(depth),
                   "--metrics-output", str(stages), "--sample-every", "64",
                   "--client-sample-every", "64"]
        start = now()
        with (raw / f"{name}.log").open("x") as log:
            status = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, timeout=180)
        end = now()
    (raw / f"{name}.json").write_text(json.dumps(dict(command=command, start=start, end=end),
                                                  indent=2) + "\n")
    status.check_returncode()
    output = (raw / f"{name}.log").read_text()
    if "direct_io=1" not in output:
        raise RuntimeError(f"{name}: missing direct I/O confirmation")
    rows = list(csv.DictReader(line for line in output.splitlines()
                               if line.startswith(("backend,mode,", "spdk-aio,chunks,"))))
    if [row["op"] for row in rows] != ["append", "read"]:
        raise RuntimeError(f"{name}: missing phase results")
    with stages.open() as stream:
        counters = {(r["op"], r["kind"], r["name"]): int(r["value"])
                    for r in csv.DictReader(stream)}
    for row in rows:
        op = row["op"]
        if int(row["operations"]) != operations or int(row["payload_bytes"]) != 65536:
            raise RuntimeError(f"{name}: incomplete workload")
        errors = counters[op, "counter", "io_errors"]
        if errors:
            raise RuntimeError(f"{name}: {op} reported {errors} IO errors")
        yield dict(block=block, position=position, callers=callers, io_depth=depth, op=op,
                   start=start, end=end, operations=operations, user_bytes=operations * 65536,
                   blob_bytes=counters[op, "counter", "write_bytes" if op == "append" else "read_bytes"],
                   mib_s=row["mib_s"], p50_us=row["p50_us"], p99_us=row["p99_us"],
                   cpu_s=row["cpu_s"], io_pending_peak=counters[op, "queue", "io_pending_peak"],
                   rpc_requests=row["rpc_requests"], submissions=row["submissions"],
                   busy_retries=row["busy_retries"], io_errors=errors,
                   staging_copy_bytes=counters[op, "counter", "staging_copy_bytes"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--scratch", type=Path, default=Path("/data00/tmp"))
    parser.add_argument("--cpus", default="8-15")
    args = parser.parse_args()
    args.output.mkdir()
    raw = args.output / "raw"
    raw.mkdir()
    cases = [(c, 32) for c in (1, 2, 4, 8, 16, 32, 64)] + [(64, 64)]
    with (args.output / "trials.csv").open("x", newline="", buffering=1) as stream:
        writer = None
        for block in range(6):
            order = cases.copy()
            random.Random(64100 + block).shuffle(order)
            for position, (callers, depth) in enumerate(order):
                for row in trial(args.binary.resolve(), args.scratch, raw, block, position,
                                 callers, depth, args.cpus):
                    if writer is None:
                        writer = csv.DictWriter(stream, fieldnames=list(row))
                        writer.writeheader()
                    writer.writerow(row)
            print(f"block {block} complete at {now()}", flush=True)


if __name__ == "__main__":
    main()
