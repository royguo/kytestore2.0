"""Compare immediate EC Append packing through the public SDK and disposable MySQL / SPDK AIO processes."""
import argparse
from contextlib import ExitStack
import csv
import hashlib
from itertools import permutations
import os
from pathlib import Path
import subprocess
import tempfile
import time
from typing import NamedTuple

from uaw_read_amplification import Cluster, ManagedMysql, admin_port, private_database, snapshot
from uaw_read_scenarios import bindings, paused, stopped
from uaw_scenarios import client, configure, delta, run_child

K, M = 1024, 1024**2


class Case(NamedTuple):
    name: str                   # Workload label in the archive.
    layout: str                 # UAW, aligned EC or replication.
    k: int                      # Number of data slots for EC.
    p: int                      # Number of parity slots for EC.
    stripe: int                 # Logical bytes per EC stripe.
    prefix: int                 # Untimed seed length, also the complete read fixture for read cases.
    block: int                  # Bytes per application call; for MultiPRead the sum of four 4 KiB ranges.
    calls: int                  # Number of application calls per fresh SDK.
    op: str = "append"          # Public entry point or controlled fault scenario.
    memory: int = 0             # Managed memory cap in bytes, zero selects the SDK default.
    remaining: int = 0          # Desired free bytes after the writer opens, occupied by live read handles.


S = 512*K
CASES = (
    Case("uaw-4m", "uaw", 8, 3, S, S, 4*M, 6), Case("aw-4m", "aw", 8, 3, S, S, 4*M, 6),
    Case("uaw-2m", "uaw", 8, 3, S, S, 2*M, 8), Case("uaw-1m", "uaw", 8, 3, S, S, M, 12),
    Case("uaw-4+2", "uaw", 4, 2, 256*K, 256*K, 2*M, 8), Case("aw-2+1", "aw", 2, 1, 64*K, 64*K, M, 8),
    Case("uaw-cross", "uaw", 8, 3, S, 5*K, 3*M+5*K, 6),
    Case("uaw-4k", "uaw", 8, 3, S, S, 4*K, 128), Case("uaw-5k", "uaw", 8, 3, S, S, 5*K, 128),
    Case("uaw-64k", "uaw", 8, 3, S, S, 64*K, 64), Case("uaw-stripe", "uaw", 8, 3, S, S, S, 28),
    Case("replica-4k", "r", 0, 0, S, S, 4*K, 128), Case("replica-1m", "r", 0, 0, S, S, M, 12),
    Case("async-4k", "uaw", 8, 3, S, S, 4*K, 128, "async"),
    Case("pread-4k", "uaw", 8, 3, S, 4*M, 4*K, 128, "pread"),
    Case("pread-1m", "uaw", 8, 3, S, 4*M, M, 16, "pread"),
    Case("multipread", "uaw", 8, 3, S, 4*M, 16*K, 64, "multi"),
    Case("large-packet", "aw", 4, 2, M, M, 4*M, 5),
)


def probe_args(c, case, name, seed, op=None):
    return [c.address, name, seed, case.layout, case.k, case.p, case.stripe, case.prefix, case.block, case.calls,
            op or case.op, case.memory]


def checked_client(stack, args, case, variant, log):
    child = client(stack, args.probe, case, variant, log)
    path = (variant[2] / "libkytestore_client.so").resolve(strict=True)
    if not any(row.endswith(" " + str(path)) for row in Path(f"/proc/{child.pid}/maps").read_text().splitlines()):
        raise RuntimeError("unexpected physical Client library")
    return child


def csv_table(files, path, header):
    writer = csv.writer(files.enter_context(path.open("w", newline="", buffering=1)))
    writer.writerow(header.split())
    return writer


def setup(cluster):
    cluster.disks = [f"cs{i}" for i in range(14)]
    cluster.roles = ["rs", "ms", "ms2", *cluster.disks]
    cluster.bootstrap()
    configure(cluster, cluster.disks)
    time.sleep(6)


def byte_limits(cluster, variant, args, log, files):
    # Counts are physical Append receipts on all CSs for the timed input only. The probe also syncs and verifies
    # every byte through a fresh read handle. None exercises the public C++ default and zero the C runtime default.
    cases = (
        (Case("uaw8-4m", "uaw", 8, 3, S, S, 4*M, 1),
         ((None, 44), (0, 44), (1, 88), (M-1, 88), (3*M//2, 33), (2*M, 22), (4*M, 11))),
        (Case("aw4-4m", "aw", 4, 2, 256*K, 256*K, 4*M, 1), ((M, 24),)),
        (Case("uaw2-4m", "uaw", 2, 1, 64*K, 64*K, 4*M, 1), ((M, 12),)),
        (Case("aw2-segments", "aw", 2, 1, 16*K, 16*K, 4*M, 1), ((2*M, 12),)),
        (Case("aw4-large-stripe", "aw", 4, 2, 2*M, 2*M, 4*M, 1), ((M, 12), (4*M, 6))),
        (Case("uaw8-tail", "uaw", 8, 3, S, 5*K, 4*M, 1), ((M, 59),)),
        (Case("uaw8-async", "uaw", 8, 3, S, S, 2*M, 2, "async"), ((M, 44),)),
        (Case("uaw8-4k", "uaw", 8, 3, S, S, 4*K, 8), ((4*M, 32),)),
        (Case("replica-4m", "r", 0, 0, S, S, 4*M, 1), ((4*M, 3),)),
    )
    ports = {d: admin_port(cluster, d) for d in cluster.disks}
    out = csv_table(files, args.output/"byte-limits.csv",
                    "case stripe_bytes batch_bytes expected_append_rpcs observed_append_rpcs append_payload_bytes")
    selected = set(args.case or ())
    if selected.difference(case.name for case, _ in cases):
        raise ValueError("unknown byte-limit test case")
    for i, (case, settings) in enumerate(cases):
        if selected and case.name not in selected:
            continue
        for limit, expected in settings:
            name = f"{case.name}-{limit}"
            arguments = probe_args(cluster, case, name, 9031+i)
            if limit is not None:
                arguments.append(limit)
            with ExitStack() as cycle:
                child = checked_client(cycle, args, arguments, variant, log)
                before = snapshot(ports, "append")
                run_child(child)
                completed, failed, payload = delta(before, snapshot(ports, "append"))
            out.writerow((case.name, case.stripe, "default" if limit is None else limit, expected, completed, payload))
            if (completed, failed) != (expected, 0):
                raise RuntimeError(f"{name}: expected {expected} successful Append RPCs, got {completed}, failed {failed}")
            print("verified", name, completed, "Append RPCs", flush=True)


def perf(cluster, variants, args, log, files):
    lat = csv_table(files, args.output/"latency.csv", "case pair variant index wall_us")
    runs = csv_table(files, args.output/"runs.csv", "case pair variant app_calls app_bytes_per_call timed_us cpu_us")
    cs = csv_table(files, args.output/"counters.csv",
                   "case pair variant operation completed failed payload_bytes page_bytes")
    ports = {d: admin_port(cluster, d) for d in cluster.disks}
    extras = csv_table(files, args.output/"extra.csv", "case pair variant metric value auxiliary")
    cases = CASES
    if args.suite == "repeat":
        cases = (Case("uaw-4m", "uaw", 8, 3, S, S, 4*M, 12), Case("aw-4m", "aw", 8, 3, S, S, 4*M, 12),
                 Case("replica-4k", "r", 0, 0, S, S, 4*K, 512), Case("async-4k", "uaw", 8, 3, S, S, 4*K, 512, "async"))
    if args.suite in ("mixed", "isolation"):
        cases = tuple(Case(op, "uaw", 8, 3, S, S, 4*K, 240, op) for op in ("mixed-read", "mixed-write"))
    if args.suite == "peers":
        cases = tuple(Case(op, "uaw", 8, 3, S, S, 4*K, 240, op) for op in ("peer-read", "peer-write"))
    if args.suite == "isolation":
        cases += (Case("exclusive", "uaw", 8, 3, S, S, 4*M, 6),)
    if args.suite == "large":
        cases = tuple(Case("uaw-"+str(n)+"m", "uaw", 8, 3, S, S, n*M, 1) for n in (16, 32, 64))
    if args.suite == "rotation":
        # The standard chaos fixture limits each physical unit to 128 KiB.
        cases = (Case("rotation", "uaw", 8, 3, S, 0, 4*M, 2),)
    if args.suite == "budget":
        # Measure the charged fixed costs on this host before selecting the remaining workspace.
        calibration = Case("calibration", "uaw", 8, 3, S, S, 4*M, 1, memory=512*M)
        with ExitStack() as cycle:
            arguments = probe_args(cluster, calibration, "budget-calibration", 287)
            child = checked_client(cycle, args, arguments, variants[0], log)
            rows = run_child(child)
            fixed = int(next(row[1] for row in rows if row[0] == "budget"))
        cases = tuple(Case("remaining-"+str(extra//K)+"k", "uaw", 8, 3, S, S, 4*M, 2,
                           memory=fixed+8*M, remaining=extra) for extra in (544*K, 704*K, 896*K, 2*M))
    if args.memory:
        cases = tuple(Case("budget-"+str(n), "uaw", 8, 3, S, S, 4*M, 2, memory=n) for n in args.memory)
    if args.case:
        cases = tuple(c for c in cases if c.name in args.case)
        if {c.name for c in cases} != set(args.case):
            raise ValueError("unknown test case")
    for pair in range(args.pairs):
        sequence = cases if pair % 2 == 0 else reversed(cases)
        for case in sequence:
            ix = cases.index(case)
            # Balance temporal order by pair and by workload. Both SDKs use the same input for a given pair.
            order = variants if (ix+pair) % 2 == 0 else reversed(variants)
            if len(variants) == 3:
                order = tuple(permutations(variants))[(ix + pair) % 6]
            if len(variants) == 4:
                cycle = variants if (pair // 4) % 2 == 0 else variants[::-1]
                at = (ix + pair) % 4
                order = cycle[at:]+cycle[:at]
            for variant in order:
                name = f"p-{pair}-{ix}-{variant[0]}"
                with ExitStack() as cycle:
                    selected = variant
                    if case.remaining:
                        env = dict(variant[1], KYTE_PACK_TEST_REMAINING_BYTES=str(case.remaining))
                        selected = (variant[0], env, variant[2])
                    child = checked_client(cycle, args, probe_args(cluster, case, name, 7319+ix+pair), selected, log)
                    op = "read" if case.op in ("pread", "multi", "mixed-read") else "append"
                    if args.suite in ("isolation", "peers"):
                        op = "append"  # Isolate the competing writer even when the foreground performs reads.
                    keys = ("completed", "failed", "io_bytes", "read_bytes" if op == "read" else "write_bytes")
                    before = snapshot(ports, op, keys) if pair == 0 and args.suite != "mixed" else None
                    rows = run_child(child)
                    sample = [float(row[1]) for row in rows if row[0] == "latency"]
                    expected = case.calls // 8 if case.op == "async" else case.calls
                    if len(sample) != expected or rows[-1][0] != "cpu":
                        raise RuntimeError("missing samples")
                    key = (case.name, pair, variant[0])
                    for row in rows:
                        if row[0] in ("background", "budget"):
                            extras.writerow((*key, *row, *([""] if len(row) == 2 else [])))
                    for i, us in enumerate(sample):
                        lat.writerow((*key, i, us))
                    runs.writerow((*key, case.calls, case.block, round(sum(sample), 3), rows[-1][1]))
                    if before is not None:
                        values = delta(before, snapshot(ports, op, keys))
                        if values[1]:
                            raise RuntimeError(f"unexpected physical failure in {case.name}: {values}")
                        cs.writerow((*key, op, *values))
            print(f"verified {case.name} pair {pair+1}", flush=True)


def faults(cluster, variants, args, log, files):
    out = csv_table(files, args.output/"faults.csv", "case variant slot result evidence")
    for variant in variants:
        for index, (name, layout, op, slots) in enumerate((
                ("uaw-decode", "uaw", "decode", (0, 1)), ("aw-decode", "aw", "decode", (0,)),
                ("uaw-data-offline", "uaw", "fault", (0,)), ("aw-parity-offline", "aw", "fault", (8,)),
                ("uaw-lost-wave", "uaw", "lost", ()), ("aw-lost-wave", "aw", "lost", ()),
                ("uaw-tail-decode", "uaw", "decode", (0, 1)), ("uaw-paused", "uaw", "fault", (0,)))):
            if args.case and name not in args.case:
                continue
            seed = 8925+index
            decode_bytes = 4*M+(508*K if name == "uaw-tail-decode" else 0)
            case = Case(name, layout, 8, 3, S, decode_bytes if op == "decode" else S,
                        decode_bytes if op == "decode" else 4*M, 1, op)
            blob = name+"-"+variant[0]
            arguments = probe_args(cluster, case, blob, seed)
            with ExitStack() as cycle:
                lib = variant
                if op == "lost":
                    lib = (variant[0], dict(variant[1], LD_PRELOAD=str(args.receipt_shim.resolve())), variant[2])
                child = checked_client(cycle, args, arguments, lib, log)
                lookup = probe_args(cluster, case, blob, seed, "lookup")
                blob_id = subprocess.check_output([args.probe, *map(str, lookup)], env=variant[1], stderr=log,
                                                  text=True, timeout=15).strip()
                routes = bindings(cluster, args.bindings, blob_id)
                victims = [routes[i][0] for i in slots]
                with (paused(cluster, victims) if name == "uaw-paused" else stopped(cluster, victims)):
                    rows = run_child(child)
            if op in ("fault", "lost"):
                if rows[0][0] != "fault":
                    raise RuntimeError("missing failure proof")
                recover = probe_args(cluster, case, blob, seed, "recover")
                recovered = subprocess.check_output([args.probe, *map(str, recover)], env=variant[1], stderr=log,
                                                     text=True, timeout=70).strip()
                detail = rows[0][1:] + recovered.split(",")
            else:
                if len(rows) != 2 or rows[0][0] != "latency":
                    raise RuntimeError("missing byte check")
                detail = ["all bytes verified", rows[0][1]]
            out.writerow((name, variant[0], "+".join(map(str, slots)), op, " ".join(detail)))
            print("verified", name, variant[0], detail, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("build", "probe", "mysqld", "data-dir", "output"):
        parser.add_argument("--"+key, required=True, type=Path)
    parser.add_argument("--candidate", type=Path, help="second build for historical baseline comparisons")
    parser.add_argument("--bindings", type=Path)
    parser.add_argument("--receipt-shim", type=Path)
    parser.add_argument("--narrow", type=Path, help="optional two-stripe variant for the repeat suite")
    parser.add_argument("--guard", type=Path, help="SDK with the single-live-handle gate")
    parser.add_argument("--case", action="append")
    parser.add_argument("--memory", action="append", type=int)
    parser.add_argument("--pairs", type=int, default=4)
    suites = ("limits", "perf", "rotation", "faults", "mixed", "budget", "repeat", "large", "isolation", "peers")
    parser.add_argument("--suite", choices=suites, default="perf")
    args = parser.parse_args()
    if args.pairs < 1 or (args.suite == "faults" and (not args.bindings or not args.receipt_shim)):
        parser.error("use positive --pairs and provide --bindings and --receipt-shim for faults")
    args.output.mkdir(parents=True, exist_ok=False)
    with ExitStack() as stack:
        db = stack.enter_context(ManagedMysql(args.mysqld.resolve(), args.output/"mysql.log"))
        env = stack.enter_context(private_database(db.env))
        variants = []
        with (args.output/"libraries.csv").open("w") as f:
            f.write("variant,library,sha256\n")
            paths = [("current", args.build.resolve())]
            if args.candidate:
                paths.append(("packed", args.candidate.resolve()))
            if args.narrow:
                paths.append(("two", args.narrow.resolve()))
            if args.guard:
                paths.append(("guard", args.guard.resolve()))
            for label, path in paths:
                libs = os.pathsep.join(filter(None, (str(path), env.get("LD_LIBRARY_PATH"))))
                variants.append((label, dict(env, LD_LIBRARY_PATH=libs), path))
                for lib in ("libkytestore_sdk.so", "libkytestore_client.so"):
                    print(label, lib, hashlib.sha256((path/lib).read_bytes()).hexdigest(), sep=",", file=f)
        scratch = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=args.data_dir)))
        image_mib = 512 if args.suite in ("perf", "repeat", "peers") else 256
        if args.suite == "mixed" and len(variants) >= 3:
            image_mib = 512
        if args.suite == "isolation":
            image_mib = 1024
        cluster = Cluster(args.build.resolve(), variants[0][1], scratch, args.output,
                          default_chunks=args.suite != "rotation", image_mib=image_mib, format_timeout_s=120)
        stack.callback(cluster.close)
        setup(cluster)
        log = stack.enter_context((args.output/"sdk.log").open("w"))
        if args.suite == "limits":
            byte_limits(cluster, variants[0], args, log, stack)
        elif args.suite == "faults":
            faults(cluster, variants, args, log, stack)
        else:
            perf(cluster, variants, args, log, stack)
            if args.suite == "isolation" and args.guard and args.bindings:
                # Run correctness checks after timing, when stopping a source cannot affect the comparison.
                args.case = ["uaw-tail-decode", "uaw-data-offline"]
                faults(cluster, [item for item in variants if item[0] == "guard"], args, log, stack)


if __name__ == "__main__":
    main()
