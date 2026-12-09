"""Compare real SDK CreateBlob calls across two revisions, using two MS processes and a durable PostgreSQL primary."""
import argparse
import csv
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests/chaos"))
from cluster_chaos import Cluster, postgres_fixture


def measure(driver, cluster, prefix, callers, calls, pct):
    cmd = [driver, cluster.address, prefix, str(callers), str(calls), str(pct)]
    row = subprocess.check_output(cmd, env=cluster.env, text=True, timeout=180).strip().split(",")
    if len(row) == 6:  # A comparison baseline can predate the successful-create rate column.
        created, occupied, rate = map(float, row[:3])
        row.append(f"{created * rate / (created + occupied):.2f}")
    if len(row) == 7:
        row.append("")  # Older drivers did not count first-pass verification failures.
    return row


def run(args):
    arms = [("baseline", args.baseline.resolve()), ("candidate", args.candidate.resolve())]
    with args.output.open("x", newline="") as output:
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow(["round", "arm", "callers", "occupied_pct", "created", "already_exists", "calls_per_s",
                         "p50_us", "p99_us", "occupied_p99_us", "successful_creates_per_s", "transient_lookups"])
        for trial in range(1, args.rounds + 1):
            order = arms if trial % 2 else reversed(arms)
            for arm, build in order:
                # Each SDK must speak the catalog wire version understood by the matching services.
                driver = build / "metaserver_create_rpc_bench"
                with postgres_fixture.private_database() as env, tempfile.TemporaryDirectory() as tmp:
                    cluster = Cluster(build, env, Path(tmp), Path(tmp), True, disk_count=0)
                    try:
                        cluster.bootstrap()
                        measure(driver, cluster, "warm", max(args.callers), max(128, max(args.callers)), 0)
                        for pct in args.occupied_pct:
                            for callers in args.callers:
                                result = measure(driver, cluster, f"case-{pct}-{callers}", callers, args.calls, pct)
                                writer.writerow([trial, arm, callers, pct, *result])
                                output.flush()
                        cluster.check_live()
                    finally:
                        cluster.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate", "output"):
        p.add_argument("--" + name, type=Path, required=True)
    p.add_argument("--calls", type=int, default=768)
    p.add_argument("--rounds", type=int, default=5)
    p.add_argument("--callers", type=int, nargs="+", default=[32, 64, 128])
    p.add_argument("--occupied-pct", type=int, nargs="+", default=[0, 10, 100])
    args = p.parse_args()
    if args.rounds < 1 or not 1 <= min(args.callers) <= max(args.callers) <= min(512, args.calls):
        p.error("choose at least one round and between 1 and min(calls, 512) callers")
    if args.calls > 1000000 or min(args.occupied_pct) < 0 or max(args.occupied_pct) > 100:
        p.error("choose at most one million calls and percentages from 0 to 100")
    run(args)
