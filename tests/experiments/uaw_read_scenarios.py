"""Pair public readers at the same MS cut before injecting faults on disposable ChunkServers."""
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from contextlib import ExitStack, contextmanager
import csv
from itertools import product
import mmap
import os
import signal
import subprocess
import threading
import time
from typing import NamedTuple

from uaw_read_amplification import admin_port, snapshot
from uaw_scenarios import K, client, configure, run_child, write_args


class Case(NamedTuple):
    name: str                  # Scenario name in exported measurements.
    fixture: str               # Published Blob layout and byte oracle from FIXTURES.
    offline: tuple = ()        # Physical slots stopped for the entire pair.
    slow: tuple = ()           # Physical slots paused for the first 80 ms of each reader.
    damage: str = ""           # Mutate a private page with either its old CRC or a new valid CRC.
    damaged_slot: int = 0      # Index in the MS plan, including parity and redo slots.
    offset: int = 0            # Absolute public Blob offset, in bytes.
    length: int = 4*K          # Successful bytes expected from each call.
    count: int = 24            # Calls per SDK, per phase.
    success: bool = True       # Required public outcome under the injected conditions.
    held: tuple = ()           # Additional slots paused until every call from this reader completes.


# Seed and maximum written extent are shared by independent writer and reader oracles.
FIXTURES = {
    "near": (301, 8, 3, 512*K, 508*K), "tiny": (302, 8, 3, 512*K, 4*K),
    "middle": (303, 8, 3, 512*K, 252*K), "full": (304, 8, 3, 512*K, 512*K),
    "4+2": (305, 4, 2, 256*K, 252*K), "2+1": (306, 2, 1, 64*K, 60*K),
    "crc": (307, 8, 3, 512*K, 508*K), "stale": (308, 8, 3, 512*K, 508*K),
    "growth": (309, 8, 3, 512*K, 508*K), "return": (310, 8, 3, 512*K, 508*K),
    "5k": (311, 8, 3, 512*K, 508*K), "bulk": (312, 8, 3, 512*K, 508*K),
}
# In 8+3 the ordinary rows are 0..7, formal parity 8..10, and the three redo streams 11..13.
CASES = (
    Case("healthy", "near"), Case("only-redo-offline", "near", (11, 12, 13)),
    Case("one-data", "near", (0,)), Case("two-data", "near", (0, 1)),
    Case("three-data", "near", (0, 1, 2)), Case("data-two-redo", "near", (0, 11, 12)),
    Case("two-data-one-redo", "near", (0, 1, 11)), Case("four-data", "near", (0, 1, 2, 3), count=8, success=False),
    Case("slow-data", "near", (0,), (1,)), Case("slow-redo", "near", (0,), (11, 12, 13)),
    Case("tiny-tail", "tiny", (0,)), Case("half-tail", "middle", (0,)),
    Case("full-stripe", "full", (0,)), Case("cross-packet", "near", (0,), offset=60*K, length=16*K),
    Case("4+2-two-data", "4+2", (0, 1)), Case("2+1-one-data", "2+1", (0,)),
    Case("crc-primary", "crc", damage="crc-page"), Case("crc-donor", "crc", (0,), damage="crc-page", damaged_slot=1),
    Case("stale-with-spares", "stale", (0,), damage="stale-page", damaged_slot=1),
    Case("stale-no-spares", "stale", (0, 11, 12), damage="stale-page", damaged_slot=1, count=8, success=False),
    Case("rejoin", "return", (0, 11, 12, 13), count=4, success=False),
    Case("published-growth", "growth", offset=508*K-4*K, length=8*K),
    Case("5k-writer-tail", "5k", (0,)), Case("bulk-writer-tail", "bulk", (0,)),
    Case("slow-data-held", "near", (0,), held=(1,)), Case("one-redo-held", "near", (0,), held=(11,)),
)


def restart(cluster, disk):
    if disk not in cluster.live:
        cluster.start(disk)
        cluster.ready(disk)
        configure(cluster, [disk])


@contextmanager
def stopped(cluster, disks):
    with ExitStack() as cleanup:
        for disk in disks:
            cluster.crash(disk)
            cleanup.callback(restart, cluster, disk)
        yield


@contextmanager
def paused(cluster, disks, duration=None):
    procs = [cluster.live[disk] for disk in disks]
    def resume():
        for proc in procs:
            proc.send_signal(signal.SIGCONT)
    if not procs:
        yield
        return
    for proc in procs:
        proc.send_signal(signal.SIGSTOP)
    timer = threading.Timer(duration, resume) if duration else None
    if timer:
        timer.start()
    try:
        yield
    finally:
        if timer:
            timer.join()
        resume()


def bindings(cluster, exe, blob_id):
    output = subprocess.check_output([exe, "routes", cluster.address, blob_id, "0"], env=cluster.env, text=True,
                                     stderr=subprocess.PIPE, timeout=10)
    disks = {did: role for role, (_, did) in cluster.ids.items()}
    return {int(slot): (disks[did], chunk, uid) for _, _, slot, _, did, _, _, chunk, uid, _ in
            (line.split() for line in output.splitlines())}


def first_rejoin_wave(reader, count):
    def receive():
        rows = [next(csv.reader([reader.stdout.readline()])) for _ in range(count)]
        if reader.stdout.readline().strip() != "READY":
            raise RuntimeError("reader failed to retain its handle for rejoin")
        return rows
    reader.stdin.write("continue\n")
    reader.stdin.flush()
    with ThreadPoolExecutor(max_workers=1) as pool:
        try:
            return pool.submit(receive).result(timeout=15)
        except FutureTimeout:
            reader.kill()
            raise


@contextmanager
def damage(cluster, probe, route, mode, seed, byte_offset):
    if not mode:
        yield
        return
    disk, chunk, uid = route
    # Locate and verify physical page zero in this test's private image, with the stopped disk as sole owner.
    # A proven original page is restored before the next fault can use the same Blob.
    marker = subprocess.check_output([probe, "marker", "-", "-", str(seed), str(byte_offset)], env=cluster.env)
    image = cluster.scratch / disk / "data" / "device.img"
    if not image.resolve().is_relative_to(cluster.scratch.resolve()) or len(marker) != 32:
        raise RuntimeError("invalid private fixture image or marker")
    with stopped(cluster, [disk]), image.open("r+b") as file:
        with mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as data:
            at = data.find(marker)
            if at < 0 or data.find(marker, at+1) >= 0:
                raise RuntimeError("ambiguous physical fixture marker")
            base = at - at % 4096
            original = data[base:base+4096]
        replacement = subprocess.check_output([probe, mode, chunk, uid, str(at-base)], input=original, env=cluster.env)
        if len(replacement) != 4096:
            raise RuntimeError("invalid fixture page length")
        if os.pwrite(file.fileno(), replacement, base) != len(replacement):
            raise RuntimeError("incomplete fixture page write")
        os.fdatasync(file.fileno())
    try:
        yield
    finally:
        with stopped(cluster, [disk]), image.open("r+b") as file:
            if os.pread(file.fileno(), 4096, base) != replacement:
                raise RuntimeError("unexpected modification of the sealed fixture page")
            if os.pwrite(file.fileno(), original, base) != len(original):
                raise RuntimeError("incomplete fixture page restore")
            os.fdatasync(file.fileno())


def read_matrix(cluster, variants, args, log):
    if not args.bindings or len(variants) != 2:
        raise ValueError("paired reads require --bindings and --compare-sdk")
    cases = list(CASES)
    if args.case:
        wanted = set(args.case)
        cases = [case for case in cases if case.name in wanted]
        if {case.name for case in cases} != wanted:
            raise ValueError("unknown read case")
    with ExitStack() as files:
        def table(name, header):
            writer = csv.writer(files.enter_context((args.output / name).open("w", newline="", buffering=1)))
            writer.writerow(header)
            return writer
        calls = table("read-calls.csv", ("case", "variant", "phase", "call", "status", "cause", "returned", "us", "pair"))
        disks = table("read-disks.csv", ("case", "variant", "phase", "slot", "completed", "failed", "payload_bytes",
                                         "append_payload_bytes", "append_page_bytes", "pair"))
        proof = table("read-digests.csv", ("case", "variant", "mismatches", "pair"))
        views = {}
        unexpected = []
        for pair, (n, case) in product(range(args.pairs), enumerate(cases)):
            seed, k, p, stripe, end = FIXTURES[case.fixture]
            seed += 1000*pair
            name = f"r-{case.fixture}-{pair}"
            if name not in views:
                with ExitStack() as cycle:
                    step = {"5k": 5*K, "bulk": end}.get(case.fixture, 4*K)
                    args_write = write_args(cluster, name, seed, k, p, stripe, end, (step,))
                    ((blob_id, _, _),) = run_child(client(cycle, args.probe, args_write, variants[0], log))
                    views[name] = bindings(cluster, args.bindings, blob_id)
            routes = views[name]
            slots = {disk: slot for slot, (disk, _, _) in routes.items()}
            if len(slots) != k + 2*p:
                raise RuntimeError("incomplete or colocated physical group")
            down = [routes[i][0] for i in case.offline]
            slow = [routes[i][0] for i in case.slow]
            with ExitStack() as trial:
                rejoin = case.name == "rejoin"
                cmd = ["rejoin" if rejoin else "read", cluster.address, name, seed, case.offset, case.length, case.count]
                order = variants if (n + pair) % 2 == 0 else list(reversed(variants))
                readers = [(v[0], client(trial, args.probe, cmd, v, log)) for v in order]
                if case.name == "published-growth":
                    extend = write_args(cluster, name, seed, k, p, stripe, end+64*K, (64*K,), start=end)
                    run_child(client(trial, args.probe, extend, variants[0], log))
                trial.enter_context(stopped(cluster, down))
                trial.enter_context(damage(cluster, args.probe, routes[case.damaged_slot], case.damage,
                                          seed, case.damaged_slot * (stripe // k)))
                for phase in range(2 if rejoin else 1):
                    if phase:
                        # Keep all redo offline. Only the returning original can now serve the requested row.
                        restart(cluster, routes[0][0])
                        time.sleep(5.2)  # Both existing handles cross the SDK's default five-second cooldown.
                    ports = {d: admin_port(cluster, d) for d in slots if d in cluster.live}
                    for variant, reader in readers:
                        counters = ("completed", "failed", "io_bytes", ("append", "io_bytes"), ("append", "write_bytes"))
                        before = snapshot(ports, counters=counters)
                        with paused(cluster, slow, .08), paused(cluster, [routes[i][0] for i in case.held]):
                            if rejoin and not phase:
                                rows = first_rejoin_wave(reader, case.count)
                            else:
                                rows = run_child(reader)
                                stats = rows.pop()
                                if stats[0] != "sdk":
                                    raise RuntimeError("reader omitted integrity counters")
                                proof.writerow((case.name, variant, stats[1], pair))
                        after = snapshot(ports, counters=counters)
                        if len(rows) != case.count:
                            raise RuntimeError("incomplete read workload")
                        for row in rows:
                            calls.writerow((case.name, variant, phase, *row, pair))
                            if (row[1] == "ok") != (case.success or phase == 1):
                                unexpected.append((case.name, variant, pair, row[0], row[1]))
                        for d in ports:
                            diffs = tuple(a-b for a, b in zip(after[d], before[d]))
                            if min(diffs) < 0:
                                raise RuntimeError("disk restarted during sample")
                            disks.writerow((case.name, variant, phase, slots[d], *diffs, pair))
            print(f"completed read scenario {case.name}, pair {pair}", flush=True)
        if unexpected:
            raise RuntimeError(f"{len(unexpected)} unexpected read outcomes, first five: {unexpected[:5]}")
