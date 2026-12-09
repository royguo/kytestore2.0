"""Run each local MS workload in its own database on a dedicated PostgreSQL primary."""
import csv
import hashlib
import io
import json
from pathlib import Path
import platform
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests/ut/integration"))
from postgres_fixture import private_database, sql


def run(build, output, workload, threads, iterations, warmup, trials, id_range=None, stage_profile=False):
    binary = (build / "metaserver_postgres_bench").resolve(strict=True)
    output.mkdir(parents=True, exist_ok=False)
    writer = None
    with (output / "results.csv").open("w", newline="") as results:
        for trial in range(-warmup, trials):
            with private_database() as env:
                if trial == -warmup:
                    settings = sql(env, "SELECT current_setting('server_version'),current_setting('block_size'),"
                                        "current_setting('fsync'),current_setting('synchronous_commit'),"
                                        "current_setting('full_page_writes'),current_setting('shared_buffers')").split("|")
                    manifest = dict(workload=workload, threads=threads, iterations=iterations, warmup=warmup,
                                    trials=trials, stage_profile=stage_profile, machine=platform.machine(), id_range=id_range,
                                    binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                                    postgres=dict(zip(("version", "page_bytes", "fsync", "synchronous_commit",
                                                       "full_page_writes", "shared_buffers"), settings)))
                    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
                if stage_profile:
                    label = f"warmup-{trial + warmup + 1}" if trial < 0 else f"trial-{trial + 1}"
                    env["KYTE_BENCH_STAGE_FILE"] = str((output / f"{label}-stages.csv").resolve())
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
