"""Run one public SDK against real RS/MS, PostgreSQL and eight volatile ChunkServers over TCP."""
import argparse
import csv
from concurrent.futures import ThreadPoolExecutor
import os
from contextlib import ExitStack
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ut"))
from aio_image import create_image
from postgres_fixture import private_database, sql
from run_rootserver import TEST_SCOPE, running, wait_placement_disks
from with_postgres import TemporaryPostgres


def trial(build, args, writers, size, env, tmp):
    cpus = sorted(os.sched_getaffinity(0))
    with patch.dict(os.environ, env), ExitStack() as stack:
        rs, ms, cs = (build / name for name in ("kytestore_rootserver", "kytestore_metaserver", "sdk_writer_mock_cs"))
        subprocess.run([rs, "schema", "apply", f"--cluster-id={TEST_SCOPE}"], check=True, stdout=sys.stderr)
        port = stack.enter_context(running(rs))
        rs_addr = f"127.0.0.1:{port}"
        seed = f"--rootserver-endpoints={rs_addr}"
        subprocess.run([ms, "schema", "apply", seed], check=True, stdout=sys.stderr)
        procs = []

        def start(name, cmd, pattern):
            path = tmp / (name + ".log")
            log = stack.enter_context(path.open("w"))
            proc = subprocess.Popen(cmd, stdout=log, stderr=log, cwd=tmp)
            procs.append(proc)

            def stop():
                proc.terminate()
                try:
                    proc.wait(10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            stack.callback(stop)
            until = time.monotonic() + 45
            while time.monotonic() < until:
                if proc.poll() is not None:
                    break
                match = re.search(pattern, path.read_text(errors="replace"))
                if match:
                    return match.groups()
                time.sleep(.05)
            raise RuntimeError(f"{name} failed to start: {path.read_text(errors='replace')[-3000:]}")

        meta_port, = start("ms", [ms, "serve", "--port=0", seed], r"listening 127\.0\.0\.1 (\d+)")
        expected = set()
        for i in range(8):
            data = tmp / f"disk{i}"
            # The host sizes capacity from this sparse file. The RAM backend never opens it.
            create_image(data, 1 << 20)
            owner = cpus[-1-i % len(cpus)]
            helper = cpus[(cpus.index(owner)-8) % len(cpus)]
            command = [cs, "0", f"--disk-data-dir={data}", f"--disk-meta-dir={tmp}/meta{i}",
                       f"--node-config-dir={tmp}/node{i}", "--format-spdk", seed, "--heartbeat-interval-seconds=30",
                       "--read-mib-per-second=0", "--write-mib-per-second=0", "--scrub-interval-us=0",
                       f"--cpu={owner}"]
            if owner != helper:
                command.append(f"--helper-cpus={helper}")
            expected.add(start(f"cs{i}", command, r"registered node=([0-9a-f]{32}) disk=([0-9a-f]{32})"))

        def healthy():
            if any(p.poll() is not None for p in procs):
                raise RuntimeError("test server exited")
        wait_placement_disks(port, expected, healthy)
        count = writers * args.waves
        cmd = [build / "sdk_writer_bench", rs_addr, writers, count, size, args.append_kib, args.io_threads, args.lanes]
        env["KYTE_BENCH_WAIT_FOR_RECEIPTS"] = "1"
        sdk_log = stack.enter_context((tmp / "sdk.log").open("w"))
        sdk = subprocess.Popen(list(map(str, cmd)), stdout=subprocess.PIPE, stdin=subprocess.PIPE, stderr=sdk_log,
                               text=True, cwd=tmp, env=env)
        def stop_sdk():
            if sdk.poll() is None:
                sdk.kill()
            sdk.wait()
            sdk.stdin.close()
            sdk.stdout.close()
        stack.callback(stop_sdk)
        # Read the two result lines on a worker so a failed SDK can never hang the harness.
        pool = ThreadPoolExecutor(1)
        try:
            lines = pool.submit(lambda: [sdk.stdout.readline(), sdk.stdout.readline()]).result(600)
        finally:
            pool.shutdown(wait=False)
        if not all(lines):
            detail = [line for line in (tmp / "sdk.log").read_text().splitlines() if "photon:0" not in line]
            raise RuntimeError(f"SDK exited {sdk.poll()}: " + "\n".join(detail[-15:]))
        row, = csv.DictReader(lines)
        # One 4+2 UAW Group spans four 64 MiB data units and owns two additional redo units.
        wanted = count * ((size + 255) // 256) * 8
        verification_end = time.monotonic()
        deadline = verification_end + 120
        while True:
            metrics = subprocess.check_output([ms, "metrics", seed, f"--endpoint=127.0.0.1:{meta_port}"], text=True)
            def counter(name):
                return int(re.search("^" + name + r" (\d+)$", metrics, re.M)[1])
            confirmed = counter("kytestore_metaserver_batched_seal_receipts_total")
            delivered = 0 if args.worker_only else counter("kytestore_metaserver_writer_seal_receipts_total")
            if confirmed > wanted or delivered > confirmed:
                raise RuntimeError(f"excess Seal confirmations {delivered}/{confirmed}/{wanted}")
            if confirmed == wanted:
                # This fresh namespace has only Seal tickets. Table::Ready occupies the indexed [0x0b, 0x0c) range.
                # A duplicate counter increment cannot hide an unfinished ticket, including one due in the future.
                pending = sql(env, f"SELECT EXISTS (SELECT 1 FROM ms_records WHERE namespace_id={TEST_SCOPE} "
                                   "AND record_key >= decode('0b','hex') AND record_key < decode('0c','hex'))")
                if pending == "f":
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError("MS still has outstanding work after reporting all expected Seal receipts")
            if time.monotonic() >= deadline:
                raise RuntimeError(f"missing durable confirmations {confirmed}/{wanted}")
            time.sleep(.05)
        wait_ms = round(1000 * (time.monotonic() - verification_end), 1)
        sdk.stdin.write("1\n")
        sdk.stdin.flush()
        if sdk.wait(10):
            raise RuntimeError("SDK failed during shutdown")
        return dict(**row, writer_seals=delivered, worker_seals=confirmed-delivered,
                    postcheck_wait_ms=wait_ms)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--build", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--worker-only", action="store_true", help="baseline MS predates writer delivery counters")
    p.add_argument("--log-dir", type=Path, help="retain per-process logs for diagnosis")
    p.add_argument("--writers", default="1,2,4,8,16,32,64")
    p.add_argument("--rounds", type=int, default=3)
    p.add_argument("--waves", type=int, default=1)
    p.add_argument("--total-mib", type=int, default=2048, help="target logical MiB per trial, capped by the per-Blob maximum")
    p.add_argument("--max-blob-mib", type=int, default=4096)
    p.add_argument("--append-kib", type=int, default=512)
    p.add_argument("--io-threads", type=int, default=8)
    p.add_argument("--lanes", type=int, choices=(1, 2), default=2)
    args = p.parse_args()
    writers = list(map(int, args.writers.split(",")))
    if min(writers) < 1 or min(args.rounds, args.waves, args.total_mib, args.max_blob_mib) < 1:
        p.error("counts and sizes must be positive")
    build = args.build.resolve()
    with args.output.open("x") as out, TemporaryPostgres() as pg:
        writer = None
        for trial_id in range(1, args.rounds+1):
            for n in writers:
                size = min(args.max_blob_mib, max(1, (args.total_mib+n*args.waves-1)//(n*args.waves)))
                with private_database(pg.env) as env, tempfile.TemporaryDirectory(prefix="sdk-writers.") as tmp:
                    try:
                        row = dict(round=trial_id, **trial(build, args, n, size, env, Path(tmp)))
                    finally:
                        if args.log_dir:
                            dest = args.log_dir / f"r{trial_id}-w{n}"
                            dest.mkdir(parents=True, exist_ok=True)
                            for log in Path(tmp).glob("*.log"):
                                shutil.copyfile(log, dest / log.name)
                if writer is None:
                    writer = csv.DictWriter(out, fieldnames=list(row), lineterminator="\n")
                    writer.writeheader()
                writer.writerow(row)
                out.flush()
                print(row, flush=True)


if __name__ == "__main__":
    main()
