"""Repeat the sustained 64 KiB workload against a separately running ChunkServer."""
import argparse
import csv
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "chaos"))
import aio


def now():
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path)
    parser.add_argument("client", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--scratch", type=Path, default=Path("/data00/tmp"))
    parser.add_argument("--boundary", action="store_true",
                        help="measure 4 callers and the 18-connection production limit on this build")
    args = parser.parse_args()
    args.out.mkdir()
    with tempfile.TemporaryDirectory(prefix="aio-volume-", dir=args.scratch) as images:
        aio.IMAGE_ROOT = images
        callers_per_case = (4, 18) if args.boundary else (8, 16)
        node = aio.AioServer(args.out / "server", args.server.resolve(), 0,
                             (9 if args.boundary else 11) << 30)
        node.cpu = 8
        try:
            # Restore production defaults overridden by the process test fixture.
            node.start(extra=("--chunk-meta-checkpoint-interval-us=60000000",
                              "--metrics-interval-seconds=30", "--request-timeout-us=5000000",
                              "--helper-cpus=16,17"))
            with (args.out / "trials.csv").open("x", newline="", buffering=1) as dst:
                writer = None
                for block in range(4):
                    for callers in (callers_per_case if block % 2 else reversed(callers_per_case)):
                        name = f"{block}-c{callers}"
                        count = 2048 if block else 1024 // callers
                        chunk = 1000 + block * 100 + callers * 2
                        command = ["taskset", "-c", "9-15", str(args.client.resolve()), str(node.port),
                                   str(callers), str(count), str(chunk)]
                        before = node.stats()
                        start = now()
                        with (args.out / f"{name}.log").open("x") as log:
                            run = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, timeout=160)
                        end = now()
                        (args.out / f"{name}.json").write_text(json.dumps(dict(
                            start=start, end=end, command=command, stats_before=before, stats_after=node.stats()
                        ), indent=2) + "\n")
                        run.check_returncode()
                        with (args.out / f"{name}.log").open() as log:
                            rows = list(csv.DictReader(line for line in log
                                                       if line.startswith(("op,", "append,", "read,"))))
                        if [r["op"] for r in rows] != ["append", "read"]:
                            raise RuntimeError(f"incomplete phases in {name}")
                        for row in rows:
                            if int(row["operations"]) != count * callers:
                                raise RuntimeError(f"incomplete operation count in {name}")
                            record = dict(block=block, callers=callers, start=start, end=end, **row)
                            if writer is None:
                                writer = csv.DictWriter(dst, fieldnames=list(record))
                                writer.writeheader()
                            writer.writerow(record)
                        print(name, end, flush=True)
            (args.out / "last-snapshot.prom").write_text(node.metrics())
        finally:
            node.stop()


if __name__ == "__main__":
    main()
