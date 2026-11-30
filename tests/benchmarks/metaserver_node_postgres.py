"""Measure one MS with its real RPC listener and worker, real PostgreSQL and immediate healthy CS receipts."""
import argparse
import csv
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ut"))
from postgres_fixture import private_database
from run_rootserver import TEST_SCOPE, Report, expect, running
from with_postgres import TemporaryPostgres


def run_trial(build, env, output, options):
    root = build / "kytestore_rootserver"
    subprocess.run([root, "schema", "apply", f"--cluster-id={TEST_SCOPE}"], env=env, check=True)
    with patch.dict(os.environ, env), running(root) as port:
        for i in range(128):
            disk = Report(f"{1 + i // 16:032x}", f"{256 + i:032x}", 23000 + i, f"{1024 + i:032x}", period=3600)
            expect(port, disk.fields())
        command = [build / "metaserver_node_bench", f"127.0.0.1:{port}", options.workload,
                   str(options.clients), str(options.blobs), str(options.stripe_kib)]
        if options.physical_workers is not None or options.group_window is not None:
            command.append(str(options.physical_workers or 16))
        if options.group_window is not None:
            command.append(str(options.group_window))
        if options.expected_mib is not None:
            command.append(str(options.expected_mib))
        with tempfile.TemporaryDirectory(dir=output.parent) as audit_dir:
            result = subprocess.run(command, cwd=audit_dir, env=env, stdout=subprocess.PIPE,
                                    text=True, check=True, timeout=240)
    return list(csv.DictReader(result.stdout.splitlines()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--workload", choices=("phases", "mixed", "writer-seals"), required=True)
    parser.add_argument("--clients", type=int, required=True)
    parser.add_argument("--blobs", type=int, required=True)
    parser.add_argument("--stripe-kib", choices=(256, 512), type=int, default=512)
    parser.add_argument("--physical-workers", choices=range(1, 33), type=int)
    parser.add_argument("--group-window", choices=range(65), type=int)
    parser.add_argument("--expected-mib", type=int, help="Blob size hint in MiB, requires an explicit group window")
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    if args.expected_mib is not None and (args.group_window is None or not 0 <= args.expected_mib <= 128 * 1024):
        parser.error("a size hint requires a group window and must be between zero and 131072 MiB")
    if args.rounds < 1 or not 1 <= args.clients <= 128 or not 1 <= args.blobs <= 512:
        parser.error("expected positive rounds, 1..128 clients and 1..512 Blobs")
    build, output = args.build.resolve(), args.output.resolve()
    # The operator can select a disk-backed directory with KYTE_TEST_PG_DATA_ROOT.
    with output.open("x") as results, TemporaryPostgres() as pg:
        writer = None
        for trial in range(1, args.rounds + 1):
            with private_database(pg.env) as env:
                rows = run_trial(build, env, output, args)
            for row in rows:
                entry = dict(round=trial, workload=args.workload, clients=args.clients, blobs=args.blobs,
                             stripe_kib=args.stripe_kib, **row)
                if args.physical_workers is not None:
                    entry["physical_workers"] = args.physical_workers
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
