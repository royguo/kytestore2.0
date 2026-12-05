#!/usr/bin/env python3
"""Summarize per-process CSV runs; no pooling of latency percentiles."""
import csv
import json
import pathlib
import statistics
import sys


def metastore_summary(path):
    sidecar = pathlib.Path(str(path) + ".manifest.json")
    manifest = json.loads(sidecar.read_text()) if sidecar.is_file() else None
    if manifest is not None and not manifest["complete"]:
        sys.exit("metastore run is incomplete")
    trials = {}
    with path.open() as src:
        reader = csv.DictReader(src)
        fields = {"round", "phase", "callers", "engine", "ops_per_second", "p50_us", "p99_us", "retries"}
        if not fields.issubset(reader.fieldnames or ()):
            sys.exit("expected a metastore_bench CSV file")
        for row in reader:
            runs = trials.setdefault((row["phase"], int(row["callers"]), row["engine"]), {})
            rnd = int(row["round"])
            if rnd in runs:
                sys.exit("duplicate metastore trial")
            runs[rnd] = row
    if not trials:
        sys.exit("missing metastore trials")
    if manifest is not None:
        rounds = set(range(1, manifest["rounds"] + 1))
        phases = {phase for phase, _, _ in trials}
        keys = {(p, c, e) for p in phases for c in manifest["callers"] for e in manifest["engines"]}
        if trials.keys() != keys or any(runs.keys() != rounds for runs in trials.values()):
            sys.exit("missing metastore trials")
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(("operation", "callers", "engine", "rounds", "median_ops_per_second",
                  "median_p50_ms", "median_p99_ms", "total_retries"))
    for key, runs in sorted(trials.items()):
        def median(field):
            return statistics.median(float(row[field]) for row in runs.values())
        out.writerow((*key, len(runs), round(median("ops_per_second"), 2), round(median("p50_us") / 1000, 3),
                      round(median("p99_us") / 1000, 3), sum(int(row["retries"]) for row in runs.values())))


root = pathlib.Path(sys.argv[1])
if root.is_file():
    metastore_summary(root)
    sys.exit(0)
groups = {}
for path in sorted(root.glob('*.csv')):
    with path.open() as stream:
        rows = list(csv.DictReader(stream))
    if len(rows) != 1:
        continue
    row = rows[0]
    if 'records' in row:
        key = (row['implementation'], row['records'])
    elif 'implementation' in row:
        key = (row['implementation'], row['bytes'])
    else:
        key = (row['mode'], row['connections'])
    if 'mode' in row and int(row.get('extra_records', 0)):
        key += ('chunk_meta_checkpoint_us='+row['chunk_meta_checkpoint_interval_us'], 'extra='+row['extra_records'])
    if 'mode' in row and int(row.get('initial_bytes', row['bytes'])) != int(row['bytes']):
        key += ('seed='+row['initial_bytes'], 'read_offset='+row.get('read_offset', '0'))
    groups.setdefault(key, []).append(row)
for key, rows in groups.items():
    if 'records' in rows[0]:
        columns = ['iterations_s', 'ns_per_iteration', 'maxrss_KiB']
    elif 'implementation' in rows[0]:
        columns = ['MiB_s', 'ns_per_crc', 'checksum']
    else:
        columns = ['success_ops_s', 'p50_us', 'p99_us', 'p999_us', 'cpu_percent_one_core', 'maxrss_KiB', 'success', 'conflicts', 'errors']
    print('/'.join(key), 'runs='+str(len(rows)), ' '.join(column+'='+str(round(statistics.median(float(row[column]) for row in rows), 3)) for column in columns))
