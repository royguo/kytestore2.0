"""Separate durable commit cost from Python/native call granularity using identical binary CreateBlob records."""
import argparse
from contextlib import closing
import csv
import ctypes as ct
from pathlib import Path
import random
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
from metastore_bench import catalog
from metastore_catalog import CREATE, operation, percentiles, timed_calls


class Entries(list):
    def claim(self, key, value):
        self.append((key, value))
        return True

    def new(self, rows):
        self.extend(rows)


class NativeEntry(ct.Structure):
    # The backing Python bytes remain alive in the prepared row list.
    _fields_ = [("key", ct.c_char_p), ("key_size", ct.c_size_t),
                ("value", ct.c_char_p), ("value_size", ct.c_size_t)]


def trial(connect, native, blobs, entries, packed, depth, sync, mode):
    with closing(connect()) as db:
        db.s.writeoptions_set_sync(db.s.writes, int(sync))
    body_ns, commit_ns = [0] * len(blobs), [0] * len(blobs)

    def create(db, i, rng):
        if mode == "individual":
            start = time.perf_counter_ns()
            for k, v in entries[i]:
                if not db.claim(k, v):
                    raise RuntimeError("unexpected duplicate key")
            prepared = time.perf_counter_ns()
            db.commit()
            body_ns[i], commit_ns[i] = prepared - start, time.perf_counter_ns() - prepared
        else:
            body, commit = ct.c_uint64(), ct.c_uint64()
            if native(db.s.db, db.s.writes, db.s.txopts, db.reads, packed[i], ct.byref(body), ct.byref(commit)):
                raise RuntimeError("native Create failed")
            body_ns[i], commit_ns[i] = body.value, commit.value
        return 0

    ops, p50, p99, _ = timed_calls(connect, create, blobs, depth)
    return (ops, p50, p99, percentiles([n / 1000 for n in body_ns])[0],
            percentiles([n / 1000 for n in commit_ns])[0])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("library", type=Path)
    parser.add_argument("scratch", type=Path)
    parser.add_argument("--count", type=int, default=512)
    parser.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args()
    native = ct.CDLL(str(args.library.resolve())).rocks_create
    native.argtypes = [ct.c_void_p] * 4 + [ct.POINTER(NativeEntry)] + [ct.POINTER(ct.c_uint64)] * 2
    native.restype = ct.c_int
    entries = [Entries() for _ in range(args.count)]
    for i, rows in enumerate(entries):
        operation(rows, CREATE, i + 1, cached_ids=True)
        assert len(rows) == 4
    packed = [(NativeEntry * 4)(*(NativeEntry(k, len(k), v, len(v)) for k, v in rows)) for rows in entries]
    expected = dict(pair for rows in entries for pair in rows)
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(["round", "callers", "sync", "ffi", "ops_per_second", "p50_us", "p99_us", "body_p50_us", "commit_p50_us"])
    for rnd in range(args.rounds + 1):
        rng = random.Random(124 + rnd)
        settings = [(d, sync, mode) for d in (1, 8) for sync in (True, False) for mode in ("individual", "batched")]
        rng.shuffle(settings)
        blobs = list(range(args.count))
        rng.shuffle(blobs)
        for depth, sync, mode in settings:
            with catalog("rocksdb", args.scratch, {}) as (connect, reopen):
                result = trial(connect, native, blobs, entries, packed, depth, sync, mode)
                reopen()
                with closing(connect()) as db:
                    persisted = db.scan()
                    assert len(persisted) == len(expected) + 1 and all(persisted[k] == v for k, v in expected.items())
                if rnd:
                    out.writerow([rnd, depth, int(sync), mode, *result])


if __name__ == "__main__":
    main()
