"""Compare two complete UAW builds on disposable, independent SPDK AIO clusters."""

import argparse
from contextlib import ExitStack
import csv
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
from cluster_chaos import Cluster
from managed_mysql import ManagedMysql
from mysql_fixture import private_database


def at_barrier(stack, cmd, env, log):
    child = subprocess.Popen(cmd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log, text=True)

    def reap():
        if child.poll() is None:
            child.kill()
        child.wait(10)
        child.stdin.close()
        child.stdout.close()

    stack.callback(reap)
    if not select.select([child.stdout], [], [], 45)[0] or child.stdout.readline().strip() != "READY":
        raise RuntimeError(f"client {cmd[-1]} did not reach its barrier")
    return child


def trial(cluster, driver, name, report, log):
    def command(mode, suffix=""):
        return [driver, cluster.address, name + suffix, mode]

    def run(cmd):
        return subprocess.run(cmd, env=cluster.env, stdout=subprocess.PIPE, stderr=log, text=True,
                              timeout=90, check=True).stdout

    for row in csv.DictReader(run([cluster.build / "blob_append_bench", cluster.address, name + "-append",
                                   "4096", "4"]).splitlines()):
        report("append", row["offset"], row["append_us"])

    run(command("close"))
    with ExitStack() as stack:
        reader = at_barrier(stack, command("read"), cluster.env, log)
        victim = cluster.reader_disk(reader.pid)
        cluster.crash(victim)
        output, _ = reader.communicate("continue\n", timeout=90)
        if reader.returncode:
            raise RuntimeError("degraded reader failed")
        for phase, index, us in csv.reader(output.splitlines()):
            report(phase, index, us)
    cluster.start(victim)
    cluster.ready(victim)
    with ExitStack() as stack:
        writer = at_barrier(stack, command("orphan", "-lost"), cluster.env, log)
        writer.kill()
        writer.wait(10)
    for phase, index, us in csv.reader(run(command("takeover", "-lost")).splitlines()):
        report(phase, index, us)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("before", "after", "mysqld", "data-dir", "output"):
        parser.add_argument("--" + key, type=Path, required=True)
    parser.add_argument("--pairs", type=int, default=2)
    args = parser.parse_args()
    if args.pairs < 1:
        parser.error("--pairs must be positive")
    args.output.mkdir(parents=True, exist_ok=False)
    driver = args.after / "uaw_window_probe"
    with ManagedMysql(args.mysqld, args.output / "mysql.log") as db, (args.output / "samples.csv").open("w") as out:
        rows = csv.writer(out)
        rows.writerow(("pair", "build", "phase", "index_or_offset", "us"))
        for pair in range(args.pairs):
            cases = [("before", args.before), ("after", args.after)]
            for label, build in cases if pair % 2 == 0 else reversed(cases):
                logs = args.output / f"{pair}-{label}"
                logs.mkdir()
                with ExitStack() as stack:
                    env = stack.enter_context(private_database(db.env))
                    env = dict(env, LD_LIBRARY_PATH=os.pathsep.join([str(build), env.get("LD_LIBRARY_PATH", "")]))
                    disks = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=args.data_dir)))
                    cluster = Cluster(build, env, disks, logs, default_chunks=True)
                    cluster.disks = [f"cs{i}" for i in range(14)]
                    cluster.roles = ["rs", "ms", "ms2", *cluster.disks]
                    stack.callback(cluster.close)
                    cluster.bootstrap()
                    time.sleep(6)  # Both metadata servers refresh placement after the last disk registers.
                    with (logs / "sdk.log").open("w") as log:
                        trial(cluster, driver, f"window-{pair}-{label}",
                              lambda *values: rows.writerow((pair, label, *values)), log)
                    out.flush()
                    print(f"passed pair={pair} build={label}", flush=True)


if __name__ == "__main__":
    main()
