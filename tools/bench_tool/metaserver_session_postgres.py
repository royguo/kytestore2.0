"""Measure fresh writer Session closes and both maintenance queues on one standalone MetaServer."""
import argparse
import csv
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests/chaos"))
from cluster_chaos import Cluster, TEST_CLUSTER_ID, postgres_fixture


def sample(env):
    query = f"""
        WITH ts(t) AS (SELECT (extract(epoch FROM statement_timestamp()) * 1000000)::bigint),
        expiry AS (SELECT count(*), count(*) FILTER (WHERE available_at_us<=t) AS due,
                   coalesce(greatest(0,max(t-available_at_us)),0)/1000000.0 AS age
                   FROM ms_task_catalog_maintenance,ts WHERE cluster_id={TEST_CLUSTER_ID} AND action=14),
        gc AS (SELECT count(*), count(*) FILTER (WHERE available_at_us<=t) AS due,
               coalesce(greatest(0,max(t-available_at_us)),0)/1000000.0 AS age
               FROM ms_task_gc,ts WHERE cluster_id={TEST_CLUSTER_ID} AND object_kind=1)
        SELECT expiry.count,expiry.due,expiry.age,gc.count,gc.due,gc.age FROM expiry,gc
    """
    return postgres_fixture.sql(env, query).split("|")


def run(args):
    with postgres_fixture.private_database() as env, tempfile.TemporaryDirectory() as scratch:
        env.update(KYTE_PG_POOL_SIZE=str(args.workers))
        cluster = Cluster(args.server_build.resolve(), env, Path(scratch), Path(scratch),
                          disk_count=0, second_metaserver=False,
                          ms_options=(f"--rpc-workers={args.workers}", f"--session-lease-ms={args.lease_ms}",
                                      f"--metadata-gc-interval-seconds={args.gc_interval}"))
        try:
            cluster.bootstrap()
            with args.output.open("x", newline="") as out:
                writer = csv.writer(out, lineterminator="\n")
                writer.writerow(["phase", "elapsed_s", "expiry_rows", "due_expiry", "oldest_expiry_s",
                                 "gc_rows", "due_gc", "oldest_gc_s"])
                command = [args.driver.resolve(), cluster.address, "session-clients", str(args.clients),
                           str(args.count), str(args.rate)]
                started = time.monotonic()
                with subprocess.Popen(command, env=env) as load:
                    try:
                        while load.poll() is None:
                            if time.monotonic() - started > 60 + 2 * args.count / args.rate:
                                raise TimeoutError("Session load exceeded its budget")
                            time.sleep(args.sample_seconds)
                            writer.writerow(["load", round(time.monotonic() - started, 3), *sample(env)])
                            out.flush()
                        if load.returncode:
                            raise subprocess.CalledProcessError(load.returncode, command)
                    finally:
                        if load.poll() is None:
                            load.kill()
                until = time.monotonic() + args.drain_seconds
                while True:
                    stats = sample(env)
                    writer.writerow(["drain", round(time.monotonic() - started, 3), *stats])
                    out.flush()
                    if stats[0] == stats[3] == "0" or time.monotonic() >= until:
                        break
                    time.sleep(args.sample_seconds)
                # One record per Session, regardless of which due index currently owns it. There are
                # no abandoned writers or other Session clients in this fresh cluster.
                remaining = int(postgres_fixture.sql(env, f"SELECT count(*) FROM ms_records WHERE cluster_id={TEST_CLUSTER_ID} "
                    "AND record_key>=decode('01','hex') AND record_key<decode('02','hex')"))
                if args.require_drain and (int(stats[0]) or int(stats[3]) or remaining):
                    raise RuntimeError(f"Session drain incomplete: expiry={stats[0]} gc={stats[3]} records={remaining}")
                print(f"remaining_sessions={remaining}", flush=True)
                cluster.check_live()
        except Exception:
            for role in cluster.live:
                path = cluster.log_path(role)
                if path.exists():
                    with path.open("rb") as log:
                        log.seek(max(0, path.stat().st_size - 2000))
                        print(log.read().decode(errors="replace"), file=sys.stderr)
            raise
        finally:
            cluster.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-build", type=Path, required=True)
    parser.add_argument("--driver", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rate", type=int, default=800)
    parser.add_argument("--count", type=int, default=48000)
    parser.add_argument("--clients", type=int, default=32)
    parser.add_argument("--workers", type=int, default=24)
    parser.add_argument("--lease-ms", type=int, default=60000)
    parser.add_argument("--gc-interval", type=int, default=60)
    parser.add_argument("--sample-seconds", type=int, default=2)
    parser.add_argument("--drain-seconds", type=int, default=150)
    parser.add_argument("--require-drain", action="store_true")
    options = parser.parse_args()
    if not (1 <= options.clients <= 128 and options.clients <= options.count <= 1000000 and options.rate > 0 and
            1 <= options.workers <= 128 and 3000 <= options.lease_ms <= 86400000 and
            1 <= options.gc_interval <= 86400 and options.sample_seconds > 0 and options.drain_seconds >= 0):
        parser.error("invalid Session workload or maintenance interval")
    run(options)
