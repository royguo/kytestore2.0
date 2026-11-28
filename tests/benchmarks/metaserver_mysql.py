"""Run each local MS workload in its own schema on an explicitly selected test MySQL."""
import csv
import hashlib
import io
import json
from pathlib import Path
import platform
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ut"))
from mysql_fixture import private_database, sql


def run(build, output, workload, threads, iterations, warmup, trials, id_range=None):
    binary = (build / "metaserver_mysql_bench").resolve(strict=True)
    output.mkdir(parents=True, exist_ok=False)
    writer = None
    with (output / "results.csv").open("w", newline="") as results:
        for trial in range(-warmup, trials):
            with private_database() as env:
                if trial == -warmup:
                    settings = sql(env, "SELECT VERSION(),@@innodb_page_size,@@innodb_flush_log_at_trx_commit,"
                                        "@@log_bin,@@sync_binlog,@@innodb_buffer_pool_size").split()
                    manifest = dict(workload=workload, threads=threads, iterations=iterations, warmup=warmup,
                                    trials=trials, machine=platform.machine(), id_range=id_range,
                                    binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                                    mysql=dict(zip(("version", "page_bytes", "flush_at_commit", "log_bin",
                                                    "sync_binlog", "buffer_pool_bytes"), settings)))
                    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
                with (output / f"trial-{trial}.log").open("w") as log:
                    raw = subprocess.check_output([binary, workload, str(threads), str(iterations),
                                                   *map(str, id_range or ())],
                                                  text=True, env=env, stderr=log)
            rows = csv.DictReader(io.StringIO(raw))
            if trial < 0:
                continue
            if writer is None:
                writer = csv.DictWriter(results, fieldnames=["trial", *rows.fieldnames])
                writer.writeheader()
            for row in rows:
                writer.writerow(dict(trial=trial + 1, **row))
            results.flush()
    return 0
