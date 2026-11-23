#!/usr/bin/env python3
"""Serial, interleaved SDK/RPC/SPDK malloc comparison with matching Client libraries."""
import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import re
import statistics
import subprocess
import tempfile

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--baseline', type=Path, required=True)
p.add_argument('--build', type=Path, required=True)
p.add_argument('--output', type=Path, required=True)
p.add_argument('--cpus', default='14,16,18,20,24,26,28,30')
p.add_argument('--trials', type=int, default=5)
p.add_argument('--cases', default='chunks64k,auto64k,parallel64k,chunks1m,chunks16m,chunks64m')
a = p.parse_args()
os.sched_setaffinity(0, {int(cpu) for cpu in a.cpus.split(',')})
a.output.mkdir(parents=True, exist_ok=False)
variants = [('baseline', a.baseline.resolve()), ('dma', a.build.resolve())]
cases = {
    'chunks64k': ('chunks', 2, 32, 65536, 128),
    'auto64k': ('auto', 2, 32, 65536, 128),
    'parallel64k': ('chunks', 32, 32, 65536, 128),
    'chunks1m': ('chunks', 2, 8, 1 << 20, 32),
    'chunks16m': ('chunks', 2, 2, 16 << 20, 8),
    'chunks64m': ('chunks', 2, 1, 64 << 20, 4),
}
manifest = {'head': subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
            'kernel': platform.platform(), 'cpus': sorted(os.sched_getaffinity(0)),
            'trials': a.trials, 'warmups': 1, 'device': 'SPDK malloc, TCP loopback',
            'scope': 'no physical NVMe or cross-host network; affinity is not exclusive CPU isolation',
            'commands': [], 'sha256': {}, 'libraries': {}, 'status': 'running'}
for name, directory in variants:
    cache = (directory / 'CMakeCache.txt').read_text()
    assert 'KYTE_ENABLE_FAULT_INJECTION:BOOL=OFF' in cache and 'KYTE_ENABLE_COVERAGE:BOOL=OFF' in cache
    for file in ['chunkserver_bench', 'libkytestore_client.so.1']:
        path = directory / file
        manifest['sha256'][str(path)] = hashlib.sha256(path.read_bytes()).hexdigest()
    env = os.environ | {'LD_LIBRARY_PATH': str(directory) + ':' + os.environ.get('LD_LIBRARY_PATH', '')}
    manifest['libraries'][name] = subprocess.check_output(['ldd', str(directory / 'chunkserver_bench')], env=env, text=True)
    assert str(directory / 'libkytestore_client.so.1') in manifest['libraries'][name]
rows = []
try:
    for case in a.cases.split(','):
        mode, channels, threads, size, iterations = cases[case]
        folder = a.output / case
        folder.mkdir()
        for trial in range(a.trials + 1):
            order = variants if trial % 2 == 0 else list(reversed(variants))
            for name, directory in order:
                with tempfile.TemporaryDirectory(prefix='disk-', dir=folder) as disk:
                    command = [str(directory / 'chunkserver_bench'), '--directory', disk,
                               '--backend', 'spdk-malloc', '--mode', mode, '--channels', str(channels),
                               '--batch', '64', '--threads', str(threads), '--bytes', str(size),
                               '--iterations', str(iterations), '--metrics-output', str((folder / f'{trial}-{name}-stages.csv').resolve())]
                    env = os.environ | {'LD_LIBRARY_PATH': str(directory) + ':' + os.environ.get('LD_LIBRARY_PATH', '')}
                    manifest['commands'].append(command)
                    result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=180)
                    (folder / f'{trial}-{name}.log').write_text(result.stdout + result.stderr)
                    if result.returncode:
                        raise RuntimeError(f'{case}/{trial}/{name}: exit {result.returncode}')
                    lines = [line for line in re.sub(r'\x1b\[[0-9;]*m', '', result.stdout).splitlines()
                             if line.startswith(('backend,', 'spdk-malloc,'))]
                    data = list(csv.DictReader(io.StringIO('\n'.join(lines))))
                    assert len(data) == 2
                    if trial:
                        rows.extend(dict(case=case, variant=name, trial=trial, **row) for row in data)
            print(f'{case} trial={trial} passed', flush=True)
        for operation in ['append', 'read']:
            groups = [[row for row in rows if row['case'] == case and row['variant'] == name and row['op'] == operation]
                      for name, _ in variants]
            throughputs = [statistics.median(float(row['mib_s']) for row in group) for group in groups]
            print(case, operation, throughputs, 'change_percent', 100 * (throughputs[1] / throughputs[0] - 1), flush=True)
    manifest['status'] = 'passed'
finally:
    (a.output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    if rows:
        with (a.output / 'results.csv').open('w') as out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator='\n'); writer.writeheader(); writer.writerows(rows)
