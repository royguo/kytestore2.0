"""Measure matched UAW workloads through the public SDK with disposable MySQL and SPDK AIO servers."""
import argparse
from contextlib import ExitStack
import csv
import hashlib
import os
from pathlib import Path
import tempfile
import time

from uaw_read_amplification import Cluster, ManagedMysql, admin, admin_port, at_barrier, private_database, snapshot

K = 1024
# Name, data rows, parity rows, stripe bytes, total application bytes, repeating Append sizes in bytes.
WRITES = (
    ("4k", 8, 3, 512*K, 512*K, (4*K,)),
    ("5k", 8, 3, 512*K, 5*512*K, (5*K,)),
    ("64k", 8, 3, 512*K, 2*512*K, (64*K,)),
    ("crossing", 8, 3, 512*K, 2*512*K+17, (4*K, 5*K, 63*K, 68*K, 256*K)),
    ("one-byte-tail", 8, 3, 512*K, 512*K+1, (512*K, 1)),
    ("512k", 8, 3, 512*K, 2*512*K, (512*K,)),
    ("4m", 8, 3, 512*K, 4*1024*K, (4*1024*K,)),
    ("4+2-4k", 4, 2, 256*K, 256*K, (4*K,)),
    ("4+2-5k", 4, 2, 256*K, 5*256*K, (5*K,)),
    ("2+1-4k", 2, 1, 64*K, 64*K, (4*K,)),
    ("6+2-4k", 6, 2, 384*K, 384*K, (4*K,)),
)


def configure(cluster, disks):
    for disk in disks:
        admin(admin_port(cluster, disk), "PUT", "/config", "metrics_interval_seconds=1")


def delta(before, after):
    rows = [tuple(a-b for a, b in zip(after[d], before[d])) for d in before]
    if any(min(row) < 0 for row in rows):
        raise RuntimeError("CS counter reset inside measurement")
    return tuple(map(sum, zip(*rows)))


def client(stack, exe, arguments, variant, log):
    _, env, directory = variant
    child = at_barrier(stack, [exe, *map(str, arguments)], env, log)
    library = (directory / "libkytestore_sdk.so").resolve(strict=True)
    if not any(line.endswith(" " + str(library)) for line in Path(f"/proc/{child.pid}/maps").read_text().splitlines()):
        raise RuntimeError(f"unexpected SDK library, expected {library.name} from {directory}")
    return child


def run_child(child):
    output, _ = child.communicate("continue\n", timeout=100)
    if child.returncode:
        raise RuntimeError(f"workload exited with status {child.returncode}")
    return list(csv.reader(output.splitlines()))


def write_args(cluster, name, seed, k, p, stripe, end, steps, start=0):
    return ["extend" if start else "write", cluster.address, name, seed, k, p, stripe, start, end,
            ",".join(map(str, steps))]


def write_matrix(cluster, variants, args, log):
    ports = {d: admin_port(cluster, d) for d in cluster.disks}
    with (args.output / "writes.csv").open("w", newline="", buffering=1) as out:
        results = csv.writer(out)
        results.writerow(("workload", "variant", "data", "parity", "stripe_bytes", "user_bytes", "application_calls",
                          "cs_completed", "cs_failed", "cs_payload_bytes", "spdk_page_write_bytes"))
        for i, (label, k, p, stripe, end, steps) in enumerate(WRITES):
            for variant in (variants if i % 2 == 0 else reversed(variants)):
                with ExitStack() as workload:
                    arguments = write_args(cluster, f"w-{i}-{variant[0]}", i+200, k, p, stripe, end, steps)
                    writer = client(workload, args.probe, arguments, variant, log)
                    counters = ("completed", "failed", "io_bytes", "write_bytes")
                    before = snapshot(ports, "append", counters)
                    ((_, calls, nbytes),) = run_child(writer)
                    diffs = delta(before, snapshot(ports, "append", counters))
                    if int(nbytes) != end or diffs[1] or diffs[2] < end or diffs[3] < diffs[2]:
                        raise RuntimeError(f"unexpected completed write counters for {label}: {diffs}")
                    results.writerow((label, variant[0], k, p, stripe, end, calls, *diffs))
            print(f"verified write workload {label}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("build", "mysqld", "probe", "data-dir", "output"):
        parser.add_argument("--"+key, type=Path, required=True)
    parser.add_argument("--compare-sdk", type=Path)
    parser.add_argument("--bindings", type=Path)
    parser.add_argument("--case", action="append", help="select a named read scenario; repeatable")
    parser.add_argument("--suite", choices=("writes", "reads"), required=True)
    parser.add_argument("--pairs", type=int, default=1, help="fresh reader pairs per selected scenario")
    args = parser.parse_args()
    if args.pairs < 1:
        parser.error("--pairs must be positive")
    args.output.mkdir(parents=True, exist_ok=False)
    with ExitStack() as stack:
        db = stack.enter_context(ManagedMysql(args.mysqld.resolve(), args.output/"mysql.log"))
        env = stack.enter_context(private_database(db.env))
        build = args.build.resolve()
        def library_env(path):
            search_path = os.pathsep.join(filter(None, (str(path), env.get("LD_LIBRARY_PATH"))))
            return dict(env, LD_LIBRARY_PATH=search_path)
        variants = [("current" if args.compare_sdk else "baseline", library_env(build), build)]
        if args.compare_sdk:
            path = args.compare_sdk.resolve()
            variants.append(("candidate", library_env(path), path))
        with (args.output / "sdk-sha256.txt").open("w") as manifest:
            for name, _, path in variants:
                print(name, hashlib.sha256((path/"libkytestore_sdk.so").read_bytes()).hexdigest(), file=manifest)
        scratch = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=args.data_dir)))
        # Keep injected CRC damage in place for both SDKs, including across a private CS restart.
        disk_options = ("--scrub-interval-us=0",) if args.suite == "reads" else ()
        cluster = Cluster(build, library_env(build), scratch, args.output, default_chunks=True, disk_options=disk_options)
        cluster.disks = [f"cs{i}" for i in range(14)]
        cluster.roles = ["rs", "ms", "ms2", *cluster.disks]
        stack.callback(cluster.close)
        cluster.bootstrap()
        configure(cluster, cluster.disks)
        time.sleep(6)
        log = stack.enter_context((args.output/"sdk.log").open("w"))
        if args.suite == "writes":
            write_matrix(cluster, variants, args, log)
        else:
            from uaw_read_scenarios import read_matrix
            read_matrix(cluster, variants, args, log)


if __name__ == "__main__":
    main()
