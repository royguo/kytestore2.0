#!/usr/bin/env python3
"""Summarize per-process CSV runs; no pooling of latency percentiles."""
import csv
import pathlib
import statistics
import sys
root = pathlib.Path(sys.argv[1])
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
