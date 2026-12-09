#!/usr/bin/env python3
"""Compare durable catalog transactions for Blob creation, name lookup, Chunk Group rotation and map reads."""
import argparse
import concurrent.futures
from contextlib import ExitStack, closing, contextmanager
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import secrets
import sys
import tempfile
import threading
import time

from metastore_catalog import (BASE, CREATE, PREPARE, PUBLISH, READ, U64, WIDTH, SqlCatalog, body, key,
                               name, operation, percentiles, timed_calls, transact, verify)

FIELDS = ("round", "engine", "callers", "phase", "operations", "ops_per_second", "p50_us", "p99_us", "retries",
          "prepare_p50_us", "prepare_p99_us", "commit_p50_us", "commit_p99_us", "prepare_retries", "commit_retries")


@contextmanager
def catalog(engine, scratch, settings):
    """Clean only the namespace or temporary subdirectory created by this trial."""
    with ExitStack() as stack:
        if engine == "rocksdb":
            from metastore_rocksdb import RocksCatalog, RocksDatabase
            path = stack.enter_context(tempfile.TemporaryDirectory(prefix="kyte-metastore-", dir=scratch))
            handles = stack.enter_context(ExitStack())
            store = handles.enter_context(closing(RocksDatabase(path)))
            connect = lambda: RocksCatalog(store)

            def reopen():
                nonlocal store
                handles.close()
                store = handles.enter_context(closing(RocksDatabase(path)))

            options = max(Path(path).glob("OPTIONS-*")).read_text().splitlines()
            version = next((v.split("=", 1)[1].strip() for v in options if v.strip().startswith("rocksdb_version=")),
                           "unreported")
            settings[engine] = dict(version=version, wal=True, sync=True, compression="none")
        else:
            namespace = secrets.randbits(62)
            connect = lambda: SqlCatalog(engine, namespace)
            reopen = lambda: None  # SQL observers open a new session to the running primary.
        with closing(connect()) as db:
            if engine != "rocksdb":
                settings[engine] = db.setup()
            if db.scan():
                raise RuntimeError("benchmark namespace is already occupied")
            db.new([(key(0, 2), U64.pack(BASE))])  # Ordered seal decisions stay in the publishing transaction.
            db.commit()
        try:
            yield connect, reopen
        finally:
            if engine != "rocksdb":
                with closing(connect()) as db:
                    db.clean()


def contracts(connect):
    """Verify contention, rollback and cross-connection snapshots outside the timed interval."""
    k, pending = b"\xffclaim\0", b"\xffuncommitted\0"
    gate = threading.Barrier(2, timeout=10)

    def claimant(candidate):
        with closing(connect()) as db:
            gate.wait()
            won = False

            def claim():
                nonlocal won
                won = db.claim(k, candidate)
            transact(db, claim, random.Random(19))
            return won

    candidates = (b"\0first\xff", b"\0second\xff")
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        wins = list(pool.map(claimant, candidates))
    assert sum(wins) == 1
    winner = candidates[wins.index(True)]
    with closing(connect()) as reader, closing(connect()) as writer:
        try:
            writer.new([(pending, b"part"), (k, b"overwrite")])
        except Exception as error:
            if not writer.duplicate(error):
                raise
            writer.rollback()
        else:
            raise AssertionError("fresh-key insertion overwrote its owner")
        reader.snapshot()
        assert reader.get(pending, False) is None and reader.get(k, False) == winner
        writer.put(k, b"new\0view")
        writer.commit()
        assert reader.get(k, False) == winner
        reader.commit()
        reader.snapshot()
        assert reader.get(k, False) == b"new\0view"
        assert reader.last(pending, pending) is None
        reader.commit()


def trial(engine, callers, count, rnd, scratch, settings):
    with catalog(engine, scratch, settings) as (connect, reopen):
        blobs = list(range(1, count + 1))
        random.Random(712 + rnd).shuffle(blobs)
        rows = []

        def measure(phase, call, parts=None):
            stats = timed_calls(connect, call, blobs, callers)
            detail = ([*percentiles(parts[0]), *percentiles(parts[1]), sum(parts[2]), sum(parts[3])]
                      if parts else [""] * 6)
            rows.append([rnd, engine, callers, phase, count, *stats, *detail])

        def write(db, phase, blob, rng):
            return transact(db, lambda: operation(db, phase, blob, cached_ids=True), rng)

        def read(db, action, rng):
            def run():
                db.snapshot()
                action()
            return transact(db, run, rng)

        def lookup(db, blob, rng):
            def check():
                assert db.get(key(3, suffix=name(blob)), False) == U64.pack(blob)
            return read(db, check, rng)

        measure("create_blob", lambda db, blob, rng: write(db, CREATE, blob, rng))
        measure("lookup_name", lookup)
        # Seed an active predecessor before measuring rotation. CS writes and placement are outside metastore.
        with closing(connect()) as db:
            for i in range(0, count, 16):
                db.new([(key(6, b), body(4800, b, b, PREPARE)) for b in blobs[i:i + 16]])
                db.commit()
        prepare_us, commit_us, prepare_retries, commit_retries = ([0] * count for _ in range(4))

        def add_group(db, blob, rng):
            start = time.perf_counter_ns()
            i = blob - 1
            prepare_retries[i] = write(db, PREPARE, blob, rng)
            prepared = time.perf_counter_ns()
            commit_retries[i] = write(db, PUBLISH, blob, rng)
            end = time.perf_counter_ns()
            prepare_us[i] = (prepared - start) / 1000
            commit_us[i] = (end - prepared) / 1000
            return prepare_retries[i] + commit_retries[i]

        measure("add_chunk_group", add_group, (prepare_us, commit_us, prepare_retries, commit_retries))
        measure("read_group", lambda db, blob, rng: read(db, lambda: operation(db, READ, blob), rng))
        # Replay committed mutations, then validate every key, binding, ticket and counter from a fresh connection.
        reopen()
        with closing(connect()) as observer:
            for phase in (CREATE, PREPARE, PUBLISH):
                write(observer, phase, blobs[0], random.Random(0))
            verify(observer, blobs, cached_ids=True)
        contracts(connect)
        return rows


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__, epilog="MySQL uses KYTE_MYSQL_{HOST,PORT,USER,PASSWORD,DATABASE}. "
        "PostgreSQL uses KYTE_BENCH_PG_DSN. Use dedicated test databases. "
        "For native MS transactions on PostgreSQL and FoundationDB, run tools/bench_tool/run.py metastore compare-ms --help.")
    engines = ["mysql", "postgres", "rocksdb"]
    parser.add_argument("--engines", nargs="+", choices=engines, default=["postgres"], help="default: postgres")
    parser.add_argument("--callers", type=int, nargs="+", default=[1, 8, 32])
    parser.add_argument("--groups", type=int, default=256, help="logical operations per phase in a measured trial")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--warmup", type=int, default=1, help="full unreported rounds")
    parser.add_argument("--revision", help="tested Git revision or build label to include in the manifest")
    parser.add_argument("--rocksdb-dir", type=Path, help="parent for private per-trial databases (default: OS temp)")
    parser.add_argument("--output", type=Path, help="create a CSV and adjacent .manifest.json (default: CSV to stdout)")
    args = parser.parse_args(argv)
    if not __debug__:
        parser.error("Python assertions must be enabled for verification")
    if not 1 <= min(args.callers) <= max(args.callers) <= args.groups or args.rounds < 1 or args.warmup < 0:
        parser.error("require 1 <= callers <= groups, positive rounds and nonnegative warmup")
    if len(set(args.engines)) != len(args.engines) or len(set(args.callers)) != len(args.callers):
        parser.error("duplicate engines or caller depths")
    if args.groups * (WIDTH + 1) >= BASE or (args.rocksdb_dir and not args.rocksdb_dir.is_dir()):
        parser.error("group IDs must fit fixture ranges and --rocksdb-dir must exist")
    keys = []
    if "mysql" in args.engines:
        keys.extend("KYTE_MYSQL_" + s for s in ("HOST", "PORT", "USER", "PASSWORD", "DATABASE"))
    if "postgres" in args.engines:
        keys.append("KYTE_BENCH_PG_DSN")
    missing = [k for k in keys if k not in os.environ]
    if missing:
        parser.error("missing connection settings: " + ", ".join(missing))
    settings = {}
    with ExitStack() as stack:
        sidecar = Path(str(args.output) + ".manifest.json") if args.output else None
        if sidecar and sidecar.exists():
            parser.error("the output manifest already exists")
        out = stack.enter_context(args.output.open("x", newline="")) if args.output else sys.stdout
        if sidecar:
            meta = stack.enter_context(sidecar.open("x"))
            driver = Path(__file__)
            sources = {"driver": driver, "catalog": driver.with_name("metastore_catalog.py"),
                       "rocksdb": driver.with_name("metastore_rocksdb.py")}
            manifest = dict(started_utc=datetime.now(timezone.utc).isoformat(), revision=args.revision,
                            python=platform.python_version(),
                            system=platform.system(), machine=platform.machine(), groups=args.groups,
                            callers=args.callers, warmup=args.warmup, rounds=args.rounds, engines=args.engines,
                            backend_settings=settings, complete=False,
                            driver_sha256={k: hashlib.sha256(p.read_bytes()).hexdigest() for k, p in sources.items()})
            meta.write(json.dumps(manifest, indent=2) + "\n")
            meta.flush()
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(FIELDS)
        for rnd in range(1 - args.warmup, args.rounds + 1):
            shift = (rnd - 1) % len(args.engines)
            order = args.engines[shift:] + args.engines[:shift]
            for callers in (args.callers if rnd % 2 else reversed(args.callers)):
                for engine in order:
                    rows = trial(engine, callers, args.groups, rnd, args.rocksdb_dir, settings)
                    if rnd > 0:
                        writer.writerows(rows)
                        out.flush()
        if args.output:
            manifest.update(complete=True, finished_utc=datetime.now(timezone.utc).isoformat())
            meta.seek(0)
            meta.truncate()
            meta.write(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    main()
