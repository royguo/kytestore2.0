"""Compare the same durable MS catalog transactions on private MySQL, PostgreSQL and FoundationDB instances.

Run with --help for connection settings. The probe uses a fresh random namespace in each trial.
"""
import argparse
import csv
import os
from pathlib import Path
import random
import secrets
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
from metastore_catalog import (BASE, CREATE, PREPARE, PUBLISH, READ, U64, WIDTH, SqlCatalog, body,
                               key, operation, timed_calls, transact, verify)


class FdbCatalog:
    def __init__(self, namespace):
        import fdb
        self.fdb = fdb
        self.db = fdb.open(os.environ["KYTE_BENCH_FDB_CLUSTER"])
        self.prefix = b"kyte-group-probe/" + U64.pack(namespace)
        self.tx = self.db.create_transaction()

    def setup(self):
        pass

    def get(self, k, lock=True):
        return self.tx.get(self.prefix + k).value

    def claim(self, k, value):
        if self.get(k) is not None:
            return False
        self.put(k, value)
        return True

    def put(self, k, v):
        self.tx[self.prefix + k] = v

    def new(self, rows):
        # KV Set overwrites an existing value. Check the complete immutable batch at one read version
        # and retain its read conflicts so a concurrent insert cannot replace an existing owner.
        checks = [self.tx.get(self.prefix + k) for k, _ in rows]
        if any(f.value is not None for f in checks):
            raise ValueError("collision in fresh keys")
        for k, v in rows:
            self.put(k, v)

    def last(self, lo, hi):
        return next(iter(self.tx.get_range(self.prefix + lo, self.prefix + hi + b"\0", limit=1, reverse=True))).value

    def scan(self):
        return {r.key[len(self.prefix):]: r.value for r in self.tx.get_range_startswith(self.prefix)}

    def clean(self):
        self.tx.clear_range_startswith(self.prefix)
        self.commit()

    def retry(self, error):
        if not isinstance(error, self.fdb.FDBError) or error.code != 1020:
            return False
        self.tx.reset()  # The same bounded jitter policy is applied to all three clients below.
        return True

    def commit(self):
        self.tx.commit().wait()
        self.tx = self.db.create_transaction()

    def close(self):
        self.tx.cancel()


def trial(engine, callers, count, lanes, rnd, out):
    ns = secrets.randbits(62)
    def connect():
        return FdbCatalog(ns) if engine == "fdb" else SqlCatalog(engine, ns)
    db = connect()
    owned = False
    try:
        db.setup()
        db.new([(key(0, seq, lane), U64.pack(BASE * (lane + 1))) for lane in range(lanes) for seq in range(1, 4)])
        db.commit()
        owned = True
        blobs = list(range(1, count + 1))
        random.Random(712 + rnd).shuffle(blobs)
        samples = []
        for phase, name in [(CREATE, "create_blob"), (PREPARE, "prepare_next"), (PUBLISH, "publish_next"),
                            (READ, "read_group")]:
            def call(db, blob, rng):
                return transact(db, lambda: operation(db, phase, blob, lanes), rng)
            samples.append([rnd, engine, callers, lanes, name, count, *timed_calls(connect, call, blobs, callers)])
            if phase == CREATE:
                for i in range(0, count, 16):
                    db.new([(key(6, b), body(4800, b, b, PREPARE)) for b in blobs[i:i+16]])
                    db.commit()
            if phase != READ:
                operation(db, phase, blobs[0], lanes)
                db.commit()
        verify(db, blobs, lanes)
        out.writerows(samples)
        sys.stdout.flush()
    finally:
        try:
            if owned:
                db.clean()
        finally:
            db.close()


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, epilog="Supply KYTE_MYSQL_{HOST,PORT,USER,PASSWORD,DATABASE}, "
                                    "KYTE_BENCH_PG_DSN or KYTE_BENCH_FDB_CLUSTER for the selected engines.")
    engines = ["mysql", "postgres", "fdb"]
    parser.add_argument("--engines", nargs="+", choices=engines, default=engines)
    parser.add_argument("--callers", nargs="+", type=int, default=[1, 8, 32])
    parser.add_argument("--groups", type=int, default=256)
    parser.add_argument("--counter-lanes", type=int, default=1,
                        help="use disjoint test-only Chunk, decision and ticket ID ranges per lane (production uses 1)")
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    if not __debug__:
        parser.error("run with Python assertions enabled to execute the catalog and result checks")
    if not 1 <= min(args.callers) <= max(args.callers) <= args.groups or args.rounds < 1:
        parser.error("require positive rounds and 1 <= callers <= groups")
    if not 1 <= args.counter_lanes <= min(args.groups, 256) or args.groups * (WIDTH + 1) >= BASE:
        parser.error("counter lanes must fit the fixture's disjoint ID ranges")
    if "fdb" in args.engines:
        import fdb
        fdb.api_version(710)
        fdb.open(os.environ["KYTE_BENCH_FDB_CLUSTER"])  # Initialize the shared network before starting workers.
    out = csv.writer(sys.stdout)
    out.writerow(["round", "engine", "callers", "counter_lanes", "phase", "operations",
                  "ops_per_second", "p50_us", "p99_us", "retries"])
    for rnd in range(args.rounds):
        shift = rnd % len(args.engines)
        order = args.engines[shift:] + args.engines[:shift]
        for callers in (args.callers if rnd % 2 == 0 else reversed(args.callers)):
            for engine in order:
                trial(engine, callers, args.groups, args.counter_lanes, rnd + 1, out)


if __name__ == "__main__":
    main()
