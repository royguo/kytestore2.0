"""Count successful CS reads and payload bytes for healthy and degraded public UAW PReads."""
import argparse
from contextlib import ExitStack
import csv
import http.client
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
from cluster_chaos import Cluster
from managed_mysql import ManagedMysql
from mysql_fixture import private_database
from uaw_window_compare import at_barrier


def admin_port(cluster, disk):
    log = cluster.log_path(disk).read_text()
    return int(re.search(r"admin 127\.0\.0\.1:(\d+)", log)[1])


def admin(port, method, path, body=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        headers = {"Content-Type": "application/x-www-form-urlencoded"} if body is not None else {}
        conn.request(method, path, body=body, headers=headers)
        reply = conn.getresponse()
        text = reply.read().decode()
        if reply.status == 503 and path == "/metrics":
            return ""
        if reply.status != 200:
            raise RuntimeError(f"{method} {path} returned {reply.status}: {text[:200]}")
        return text
    finally:
        conn.close()


def data_counter(text, operation, name):
    pattern = rf'^kytestore_chunkserver_{name}_total\{{[^}}]*operation="{operation}"[^}}]*\}} (\d+)$'
    match = re.search(pattern, text, re.M)
    if not match:
        raise RuntimeError(f"missing CS {operation} counter {name}")
    return int(match[1])


def snapshot(ports, operation="read", counters=("completed", "failed", "io_bytes")):
    """Read name counters for one operation, or (operation, name) pairs from the same sample."""
    # A scrape returns the last periodic sample. Require every disk to sample after this boundary.
    selected = [item if isinstance(item, tuple) else (operation, item) for item in counters]
    boundary = time.time()
    end = time.monotonic() + 12
    pending = dict(ports)
    result = {}
    while pending and time.monotonic() < end:
        for disk, port in list(pending.items()):
            text = admin(port, "GET", "/metrics")
            stamp = re.search(r"^kytestore_metrics_snapshot_timestamp_seconds\{[^}]*\} (\S+)$", text, re.M)
            if not stamp or float(stamp[1]) <= boundary:
                continue
            result[disk] = tuple(data_counter(text, op, name) for op, name in selected)
            del pending[disk]
        if pending:
            time.sleep(.15)
    if pending:
        raise RuntimeError(f"missing fresh snapshots from {list(pending)}")
    return result


def measure(reader, ports, prefix, calls, disks):
    before = snapshot(ports)
    output, _ = reader.communicate("continue\n", timeout=90)
    if reader.returncode:
        raise RuntimeError(f"{prefix} reader exited with {reader.returncode}")
    after = snapshot(ports)
    samples = list(csv.reader(output.splitlines()))
    if len(samples) != 104 or any(row[:2] != ["read", str(i)] for i, row in enumerate(samples)):
        raise RuntimeError("incomplete read workload")
    for _, index, elapsed in samples:
        calls.writerow((*prefix, index, elapsed))
    for disk in ports:
        delta = tuple(a - b for a, b in zip(after[disk], before[disk]))
        if min(delta) < 0:
            raise RuntimeError(f"counter reset on {disk}")
        disks.writerow((*prefix, disk, *delta))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("build", "mysqld", "data-dir", "output"):
        parser.add_argument("--" + key, required=True, type=Path)
    parser.add_argument("--compare-sdk", type=Path, help="library directory for an additional reader on the same Blob")
    parser.add_argument("--pairs", type=int, default=3)
    args = parser.parse_args()
    if args.pairs < 1 or not args.data_dir.is_dir():
        parser.error("use a positive pair count and an existing AIO image directory")
    args.output.mkdir(parents=True, exist_ok=False)
    with ExitStack() as stack:
        db = stack.enter_context(ManagedMysql(args.mysqld.resolve(), args.output / "mysql.log"))
        env = stack.enter_context(private_database(db.env))
        variants = [("current", env, args.build.resolve())]
        if args.compare_sdk:
            path = args.compare_sdk.resolve()
            if not (path / "libkytestore_sdk.so").is_file():
                raise ValueError("missing comparison SDK library")
            libraries = os.pathsep.join([str(path), env.get("LD_LIBRARY_PATH", "")])
            variants.append(("candidate", dict(env, LD_LIBRARY_PATH=libraries), path))
        images = stack.enter_context(tempfile.TemporaryDirectory(dir=args.data_dir))
        cluster = Cluster(args.build.resolve(), env, Path(images), args.output, default_chunks=True)
        cluster.disks = [f"cs{i}" for i in range(14)]
        cluster.roles = ["rs", "ms", "ms2", *cluster.disks]
        stack.callback(cluster.close)
        cluster.bootstrap()
        for disk in cluster.disks:
            admin(admin_port(cluster, disk), "PUT", "/config", "metrics_interval_seconds=1")
        time.sleep(6)  # Allow both MS processes to refresh placement.
        log = stack.enter_context((args.output / "reader.log").open("w"))
        disk_rows = csv.writer(stack.enter_context((args.output / "disks.csv").open("w", newline="")))
        calls = csv.writer(stack.enter_context((args.output / "calls.csv").open("w", newline="")))
        disk_rows.writerow(("pair", "mode", "reader", "disk", "completed", "failed", "payload_bytes"))
        calls.writerow(("pair", "mode", "reader", "index", "read_us"))
        probe = [cluster.build / "uaw_window_probe", cluster.address, "read-amplification"]
        subprocess.run([*probe, "close"], env=env, stdout=log, stderr=log, timeout=90, check=True)
        for pair in range(args.pairs):
            for degraded in ((False, True) if pair % 2 == 0 else (True, False)):
                mode = "degraded" if degraded else "healthy"
                with ExitStack() as cycle:
                    # Both SDKs warm the same data disk. Hold the failure and MS cut fixed across the pair.
                    order = variants if pair % 2 == 0 else reversed(variants)
                    readers = []
                    for name, reader_env, library_dir in order:
                        reader = at_barrier(cycle, [*probe, "read"], reader_env, log)
                        library = (library_dir / "libkytestore_sdk.so").resolve(strict=True)
                        mappings = Path(f"/proc/{reader.pid}/maps").read_text().splitlines()
                        if not any(line.endswith(" " + str(library)) for line in mappings):
                            raise RuntimeError(f"{name} reader did not load {library}")
                        readers.append((name, reader))
                    victims = {cluster.reader_disk(reader.pid) for _, reader in readers}
                    if len(victims) != 1:
                        raise RuntimeError(f"readers warmed different source disks: {victims}")
                    victim = victims.pop()
                    if degraded:
                        cluster.crash(victim)
                    ports = {d: admin_port(cluster, d) for d in cluster.disks if d in cluster.live}
                    for name, reader in readers:
                        measure(reader, ports, (pair, mode, name), calls, disk_rows)
                print(f"passed pair={pair} mode={mode}", flush=True)
                if degraded:
                    cluster.start(victim)
                    cluster.ready(victim)
                    admin(admin_port(cluster, victim), "PUT", "/config", "metrics_interval_seconds=1")


if __name__ == "__main__":
    main()
