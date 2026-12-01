"""Measure one MS with its real RPC listener and worker, real PostgreSQL and immediate healthy CS receipts."""
import argparse
import csv
import os
from pathlib import Path
import subprocess
import sys
import threading
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ut"))
from postgres_fixture import private_database
from run_rootserver import TEST_SCOPE, Report, expect, running
from with_postgres import TemporaryPostgres


def postgres_cpu(pid):
    # Linux accounts waited-for children on the postmaster; include its still-running backends as well.
    def ticks(process):
        fields = Path(f"/proc/{process}/stat").read_text().rsplit(")", 1)[1].split()
        return sum(int(v) for v in fields[11:15])
    # A backend that exits while /proc is read moves its totals to the postmaster. Retry that boundary
    # to avoid counting its CPU twice or omitting it. The fixture owns the entire instance.
    for _ in range(8):
        before = ticks(pid)
        children = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
        total = before
        for child in children:
            try:
                total += ticks(child)
            except (FileNotFoundError, ProcessLookupError):
                break
        else:
            if ticks(pid) == before:
                return total / os.sysconf("SC_CLK_TCK")
    raise RuntimeError("could not sample the private PostgreSQL process tree")


def run_trial(build, env, options, pg_pid):
    root = build / "kytestore_rootserver"
    subprocess.run([root, "schema", "apply", f"--cluster-id={TEST_SCOPE}"], env=env, check=True)
    with patch.dict(os.environ, env), running(root) as port:
        for i in range(128):
            disk = Report(f"{1 + i // 16:032x}", f"{256 + i:032x}", 23000 + i, f"{1024 + i:032x}", period=3600)
            expect(port, disk.fields())
        command = [build / "metaserver_node_bench", f"127.0.0.1:{port}", options.workload,
                   str(options.clients), str(options.blobs), str(options.stripe_kib)]
        if options.physical_max_inflight is not None or options.group_window is not None:
            command.append(str(options.physical_max_inflight or 128))
        if options.group_window is not None:
            command.append(str(options.group_window))
        if options.expected_mib is not None:
            command.append(str(options.expected_mib))
        # Vary only the MS. The independently started RS retains its normal database pool.
        benchmark_env = env.copy()
        if options.memory_limit_mib is not None:
            benchmark_env["KYTE_BENCH_MS_MEMORY_MIB"] = str(options.memory_limit_mib)
        if options.rpc_workers is not None:
            benchmark_env["KYTE_BENCH_MS_RPC_WORKERS"] = str(options.rpc_workers)
        if options.ms_pool_size is not None:
            benchmark_env["KYTE_PG_POOL_SIZE"] = str(options.ms_pool_size)
        if options.arrival_blobs_per_second is not None:
            benchmark_env["KYTE_BENCH_BLOB_ARRIVALS_PER_SECOND"] = str(options.arrival_blobs_per_second)
        benchmark_env["KYTE_BENCH_DISK_DELAY_US"] = str(options.disk_delay_us)
        with subprocess.Popen(command, env=benchmark_env, stdout=subprocess.PIPE, text=True) as proc:
            lines = []
            timer = threading.Timer(240, proc.kill)
            timer.start()
            try:
                for line in proc.stdout:
                    lines.append(line)
                    if line.startswith("phase,"):
                        started = postgres_cpu(pg_pid)
                    if line.startswith("complete_seals,"):
                        pg_seconds = postgres_cpu(pg_pid) - started
                        elapsed = float(line.split(",")[2])
                if proc.wait() != 0:
                    raise subprocess.CalledProcessError(proc.returncode, command)
            finally:
                timer.cancel()
    rows = list(csv.DictReader(lines))
    rows.append(dict(phase="pg_cpu_cores", completed="", seconds=pg_seconds, per_second=pg_seconds / elapsed,
                     p50_us="", p99_us=""))
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--workload", choices=("phases", "mixed"), required=True)
    parser.add_argument("--clients", type=int, required=True)
    parser.add_argument("--blobs", type=int, required=True)
    parser.add_argument("--stripe-kib", choices=(256, 512), type=int, default=512)
    parser.add_argument("--physical-max-inflight", "--physical-workers", choices=range(1, 129), type=int)
    parser.add_argument("--memory-limit-mib", type=int, help="per-MS memory estimate used to size physical work")
    parser.add_argument("--disk-delay-us", type=int, default=0, help="simulated latency per physical CS packet")
    parser.add_argument("--rpc-workers", choices=range(1, 129), type=int, help="MS foreground RPC workers")
    parser.add_argument("--ms-pool-size", type=int, help="MS PostgreSQL connection pool size")
    parser.add_argument("--arrival-blobs-per-second", type=int, help="offer mixed Blob lifecycles at a fixed rate")
    parser.add_argument("--pg-shared-buffers-mib", type=int, default=TemporaryPostgres.DEFAULT_SHARED_BUFFERS_MIB)
    parser.add_argument("--pg-max-wal-mib", type=int, default=TemporaryPostgres.DEFAULT_MAX_WAL_MIB)
    parser.add_argument("--group-window", choices=range(65), type=int)
    parser.add_argument("--expected-mib", type=int, help="Blob size hint in MiB, requires an explicit group window")
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    if args.expected_mib is not None and (args.group_window is None or not 0 <= args.expected_mib <= 128 * 1024):
        parser.error("a size hint requires a group window and must be between zero and 131072 MiB")
    if not 0 <= args.disk_delay_us <= 1_000_000:
        parser.error("disk latency must be between 0 and 1000000 microseconds")
    if args.ms_pool_size is not None and args.ms_pool_size < 1:
        parser.error("MS PostgreSQL pool size must be positive")
    if args.arrival_blobs_per_second is not None and (
            args.workload != "mixed" or not 1 <= args.arrival_blobs_per_second <= 2**32 - 1):
        parser.error("a fixed arrival rate requires the mixed workload and a positive 32-bit rate")
    if args.pg_shared_buffers_mib < 1 or args.pg_max_wal_mib < 32:
        parser.error("the private PostgreSQL primary needs at least 1 MiB of buffers and two 16 MiB WAL segments")
    if args.rounds < 1 or not 1 <= args.clients <= 128 or not 1 <= args.blobs <= 4096:
        parser.error("expected positive rounds, 1..128 clients and 1..4096 Blobs")
    build, output = args.build.resolve(), args.output.resolve()
    # The operator can select a disk-backed directory with KYTE_TEST_PG_DATA_ROOT.
    with output.open("x") as results, TemporaryPostgres(shared_buffers_mib=args.pg_shared_buffers_mib,
                                                       max_wal_mib=args.pg_max_wal_mib) as pg:
        writer = None
        for trial in range(1, args.rounds + 1):
            with private_database(pg.env) as env:
                rows = run_trial(build, env, args, int((pg.data / "postmaster.pid").read_text().splitlines()[0]))
            for row in rows:
                entry = dict(round=trial, workload=args.workload, clients=args.clients, blobs=args.blobs,
                             stripe_kib=args.stripe_kib, pg_shared_buffers_mib=args.pg_shared_buffers_mib,
                             pg_max_wal_mib=args.pg_max_wal_mib, **row)
                entry["disk_delay_us"] = args.disk_delay_us
                if args.physical_max_inflight is not None:
                    entry["physical_max_inflight"] = args.physical_max_inflight
                if args.memory_limit_mib is not None:
                    entry["memory_limit_mib"] = args.memory_limit_mib
                if args.rpc_workers is not None:
                    entry["rpc_workers"] = args.rpc_workers
                if args.ms_pool_size is not None:
                    entry["ms_pool_size"] = args.ms_pool_size
                if args.arrival_blobs_per_second is not None:
                    entry["arrival_blobs_per_second"] = args.arrival_blobs_per_second
                if args.group_window is not None:
                    entry["group_window"] = args.group_window
                if args.expected_mib is not None:
                    entry["expected_mib"] = args.expected_mib
                if writer is None:
                    writer = csv.DictWriter(results, fieldnames=list(entry), lineterminator="\n")
                    writer.writeheader()
                writer.writerow(entry)
            results.flush()


if __name__ == "__main__":
    main()
