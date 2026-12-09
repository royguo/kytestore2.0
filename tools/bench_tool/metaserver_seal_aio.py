"""Compare physical Seal/Freeze routes and check durable receipts while a real ChunkServer is suspended."""
import argparse
import csv
import re
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests/chaos"))
from cluster_chaos import Cluster
from postgres_fixture import private_database
from temporary_postgres import TemporaryPostgres


def outage(cluster, output):
    def event(action):
        if not select.select([proc.stdout], [], [], 30)[0]:
            raise TimeoutError(f"waiting for {action}")
        line = proc.stdout.readline().strip().split()
        if len(line) != 2 or line[0] != action:
            raise RuntimeError(f"expected {action}, got {line}")
        return line[1]

    def proceed():
        proc.stdin.write("go\n")
        proc.stdin.flush()

    with (output / "outage-stderr.log").open("w") as log:
        proc = subprocess.Popen([cluster.build / "metaserver_seal_outage", cluster.address], text=True,
                                env=cluster.env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log)
        victim = None
        try:
            disk = event("pause")
            victim = next(p for role, p in cluster.live.items() if cluster.ids.get(role, (None, None))[1] == disk)
            victim.send_signal(signal.SIGSTOP)
            proceed()
            healthy_ms = int(event("resume"))
            # Exceed the 2.5 s physical RPC budget so resumption also exercises ticket replay.
            time.sleep(3)
            victim.send_signal(signal.SIGCONT)
            proceed()
            recovered_ms = int(event("verified"))
            if proc.wait(5):
                raise RuntimeError("outage readback failed")
            with (output / "outage.csv").open("x") as result:
                result.write("healthy_slots,paused_slots,healthy_receipts_ms,returned_receipt_ms,readback_bytes\n")
                result.write(f"2,1,{healthy_ms},{recovered_ms},4096\n")
        finally:
            if victim:
                victim.send_signal(signal.SIGCONT)
            if proc.poll() is None:
                proc.kill()
            proc.wait()
            proc.stdin.close()
            proc.stdout.close()


def transport(cluster, output, count, rounds):
    sample = 0
    with (output / "transport.csv").open("x") as result:
        writer = csv.writer(result, lineterminator="\n")
        writer.writerow(("round", "route", "operation", "disks", "callers", "count", "per_second", "p50_us", "p99_us"))
        for trial in range(rounds):
            for depth in (1, 8):
                for op in ("seal", "freeze"):
                    routes = ("ms", "cold", "writer")
                    for route in routes[trial % 3:] + routes[:trial % 3]:
                        sample += 1
                        args = [cluster.build / "metaserver_seal_transport", cluster.address, route, op,
                                str(count), str(depth), str(10_000_000 + 4096 * sample)]
                        path = output / f"transport-{sample}.log"
                        with path.open("w") as log:
                            row = subprocess.check_output(args, env=cluster.env, stderr=log, text=True, timeout=90)
                        if route == "ms":
                            counters = dict(re.findall(r'physical_connections_total\{event="(\w+)"\} (\d+)', path.read_text()))
                            disks = min(count, len(cluster.disks))
                            if counters != {"dial": str(disks), "reuse": str(count - disks), "evict": "0"}:
                                raise ValueError(f"unexpected physical client reuse: {counters}")
                        fields = row.strip().split(",")
                        if len(fields) != 8 or fields[:2] != [route, op]:
                            raise ValueError(f"unexpected transport result: {row}")
                        writer.writerow([trial + 1, *fields])
                        result.flush()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", required=True, type=Path)
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--count", type=int, default=64)
    parser.add_argument("--scenario", choices=("all", "outage", "transport"), default="all")
    parser.add_argument("--physical-max-inflight", type=int, help="maximum background RPC packets per MS")
    parser.add_argument("--physical-claim-workers", type=int, choices=range(1, 17), default=1)
    args = parser.parse_args()
    if args.rounds < 1 or not 1 <= args.count <= 256:
        parser.error("expected positive rounds and 1..256 chunks per sample")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    ms_options = [f"--physical-claim-workers={args.physical_claim_workers}"]
    if args.physical_max_inflight is not None:
        ms_options.append(f"--physical-max-inflight={args.physical_max_inflight}")
    with TemporaryPostgres() as pg, private_database(pg.env) as env, tempfile.TemporaryDirectory(dir=args.data_dir) as tmp:
        cluster = Cluster(args.build.resolve(), env, Path(tmp), output, disk_count=4, image_mib=1024, second_metaserver=False,
                          disk_options=("--scrub-interval-us=10000",), ms_options=ms_options)
        try:
            cluster.bootstrap()
            if args.scenario != "transport":
                outage(cluster, output)
            if args.scenario != "outage":
                transport(cluster, output, args.count, args.rounds)
            cluster.check_live()
        finally:
            cluster.close()


if __name__ == "__main__":
    main()
