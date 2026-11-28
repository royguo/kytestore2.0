"""Compare the same durable MS catalog transactions on private MySQL, PostgreSQL and FoundationDB instances.

Run with --help for connection settings. The probe uses a fresh random namespace in each trial.
"""
import argparse
import concurrent.futures
import csv
import math
import os
import random
import secrets
import struct
import sys
import threading
import time

U64 = struct.Struct(">Q")
PAIR = struct.Struct(">QQ")
# Incompressible payloads isolate the cost of the same encoded record sizes across engines.
PAYLOAD = random.Random(4291).randbytes(4800)
WIDTH = 14  # Eight data, three parity and three redo units.
BASE = 1 << 32
CREATE, PREPARE, PUBLISH = 1, 2, 3
READ = 4


def key(family, owner=0, index=0, suffix=b""):
    return bytes([family]) + PAIR.pack(owner, index) + suffix


def body(size, *words):
    header = b"".join(U64.pack(w) for w in words)
    return header + PAYLOAD[:size - len(header)]


def receipt(blob, phase):
    return key(9, blob, phase)


def name(blob):
    return f"{blob:08x}".encode("ascii")


def physical_rows(group):
    return [(key(8, group + i + 1), U64.pack(group)) for i in range(WIDTH)]


def seal_rows(blob, group, first_task, revision):
    for slot in range(WIDTH):
        ticket = first_task + slot
        yield key(10, ticket), body(192, blob, group, slot, revision)
        yield key(11, revision, ticket), U64.pack(ticket)
        yield key(17, blob, group, U64.pack(ticket)), U64.pack(ticket)


class SqlCatalog:
    def __init__(self, engine, namespace):
        self.pg = engine == "postgres"
        self.ns = namespace
        if self.pg:
            import psycopg2
            self.db = psycopg2.connect(os.environ["KYTE_BENCH_PG_DSN"])
            self.db.set_session(isolation_level="SERIALIZABLE")
        else:
            import MySQLdb
            self.db = MySQLdb.connect(host=os.environ["KYTE_MYSQL_HOST"], port=int(os.environ["KYTE_MYSQL_PORT"]),
                                      user=os.environ["KYTE_MYSQL_USER"], passwd=os.environ["KYTE_MYSQL_PASSWORD"],
                                      db=os.environ["KYTE_MYSQL_DATABASE"], charset="latin1", use_unicode=False)
        self.cur = self.db.cursor()
        if not self.pg:
            self.cur.execute("SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE")

    def setup(self):
        if self.pg:
            self.cur.execute("SELECT current_setting('fsync'),current_setting('synchronous_commit'),"
                             "current_setting('full_page_writes')")
            assert self.cur.fetchone() == ("on", "on", "on")
            types = "k BYTEA NOT NULL,v BYTEA NOT NULL,PRIMARY KEY(ns,k))"
        else:
            self.cur.execute("SELECT @@innodb_flush_log_at_trx_commit,@@sync_binlog,@@log_bin")
            assert self.cur.fetchone() == (1, 1, 1)
            types = "k VARBINARY(1041) NOT NULL,v MEDIUMBLOB NOT NULL,PRIMARY KEY(ns,k)) ENGINE=InnoDB"
        self.cur.execute("CREATE TABLE IF NOT EXISTS kyte_group_probe(ns BIGINT NOT NULL," + types)
        self.commit()

    def get(self, k, lock=True):
        self.cur.execute("SELECT v FROM kyte_group_probe WHERE ns=%s AND k=%s" + (" FOR UPDATE" if lock else ""),
                         (self.ns, k))
        row = self.cur.fetchone()
        return None if row is None else bytes(row[0])

    def claim(self, k, value):
        suffix = (" ON CONFLICT(ns,k) DO NOTHING" if self.pg else
                  " ON DUPLICATE KEY UPDATE k=kyte_group_probe.k")
        self.cur.execute("INSERT INTO kyte_group_probe(ns,k,v) VALUES(%s,%s,%s)" + suffix, (self.ns, k, value))
        return self.cur.rowcount == 1

    def put(self, k, v):
        self.cur.execute("UPDATE kyte_group_probe SET v=%s WHERE ns=%s AND k=%s", (v, self.ns, k))

    def new(self, rows):
        params = [item for k, v in rows for item in (self.ns, k, v)]
        self.cur.execute("INSERT INTO kyte_group_probe(ns,k,v) VALUES" + ",".join(["(%s,%s,%s)"] * len(rows)), params)

    def last(self, lo, hi):
        self.cur.execute("SELECT v FROM kyte_group_probe WHERE ns=%s AND k BETWEEN %s AND %s ORDER BY k DESC LIMIT 1",
                         (self.ns, lo, hi))
        return bytes(self.cur.fetchone()[0])

    def scan(self):
        self.cur.execute("SELECT k,v FROM kyte_group_probe WHERE ns=%s", (self.ns,))
        return {bytes(k): bytes(v) for k, v in self.cur}

    def clean(self):
        self.cur.execute("DELETE FROM kyte_group_probe WHERE ns=%s", (self.ns,))
        self.commit()

    def retry(self, error):
        retryable = (getattr(error, "pgcode", None) in ("40001", "40P01") if self.pg else
                     bool(error.args and error.args[0] in (1205, 1213)))
        self.db.rollback()
        return retryable

    def commit(self):
        self.db.commit()

    def close(self):
        self.db.close()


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


def reserve(db, number, count, lane):
    k = key(0, number, lane)
    old = U64.unpack(db.get(k))[0]
    db.put(k, U64.pack(old + count))
    return old + 1


def operation(db, phase, blob, lanes):
    lane = (blob - 1) % lanes
    bk = key(2, blob)
    if phase == READ:
        data = db.get(bk, False)
        group = U64.unpack(db.last(key(7, blob), key(7, blob, 4096)))[0]
        assert group == blob and db.get(key(6, group), False) == body(4800, blob, group, PUBLISH)
        assert data[:8] == U64.pack(blob)
        return
    op = receipt(blob, phase)
    if not db.claim(op, b"pending"):
        prior = db.get(op)
        assert prior[:16] == PAIR.pack(blob, phase)
        return
    if phase == CREATE:
        assert db.claim(key(3, suffix=name(blob)), U64.pack(blob))
        db.new([(bk, body(192, blob, 0)), (key(4, blob, suffix=name(blob)), U64.pack(blob))])
    elif phase == PREPARE:
        assert db.get(bk) == body(192, blob, 0)
        assert db.get(key(6, blob)) == body(4800, blob, blob, PREPARE)
        group = reserve(db, 1, WIDTH + 1, lane)
        db.new([*physical_rows(group), (key(6, group), body(4800, blob, group, PREPARE))])
        db.put(bk, body(192, blob, group))
    else:
        _, group = PAIR.unpack_from(db.get(bk))
        assert db.get(key(6, group)) == body(4800, blob, group, PREPARE)
        assert db.get(key(6, blob)) == body(4800, blob, blob, PREPARE)
        db.put(key(6, blob), body(4800, blob, blob, PREPARE, 4096))  # Predecessor progress.
        revision = reserve(db, 2, 1, lane)
        first = reserve(db, 3, WIDTH, lane)
        db.new(list(seal_rows(blob, blob, first, revision)))
        db.new([(key(7, blob), U64.pack(blob))])
        db.put(key(6, blob), body(4800, blob, blob, PUBLISH))
        db.put(key(6, group), body(4800, blob, group, PUBLISH))
        db.put(bk, body(192, blob, group, first, revision))
    db.put(op, body(128 if phase == CREATE else 1000, blob, phase))


def verify(db, blobs, lanes):
    rows = db.scan()
    db.commit()
    allocated = [(set(), set(), set()) for _ in range(lanes)]
    for blob in blobs:
        record = rows.pop(key(2, blob))
        owner, group, first, rev = struct.unpack_from(">QQQQ", record)
        assert owner == blob and record == body(192, blob, group, first, rev)
        groups, tickets, revisions = allocated[(blob - 1) % lanes]
        groups.update(range(group, group + WIDTH + 1))
        tickets.update(range(first, first + WIDTH))
        revisions.add(rev)
        for k, v in [*physical_rows(group), *seal_rows(blob, blob, first, rev), (key(7, blob), U64.pack(blob)),
                     (key(3, suffix=name(blob)), U64.pack(blob)), (key(4, blob, suffix=name(blob)), U64.pack(blob)),
                     (key(6, group), body(4800, blob, group, PUBLISH)),
                     (key(6, blob), body(4800, blob, blob, PUBLISH))]:
            assert rows.pop(k) == v
        for phase in (CREATE, PREPARE, PUBLISH):
            assert rows.pop(receipt(blob, phase)) == body(128 if phase == CREATE else 1000, blob, phase)
    for lane, (groups, tickets, revisions) in enumerate(allocated):
        count = (len(blobs) + lanes - lane - 1) // lanes
        base = BASE * (lane + 1)
        for seq, ids, size in [(1, groups, count * (WIDTH + 1)), (2, revisions, count), (3, tickets, count * WIDTH)]:
            assert ids == set(range(base + 1, base + size + 1))
            assert rows.pop(key(0, seq, lane)) == U64.pack(base + size)
    assert not rows


def timed(connect, phase, blobs, concurrency, lanes):
    start = 0

    def start_timer():
        nonlocal start
        start = time.perf_counter_ns()

    gate = threading.Barrier(concurrency + 1, action=start_timer, timeout=30)

    def worker(shard):
        db = connect()
        latencies = []
        conflicts = 0
        rng = random.Random(9021 + shard)
        try:
            gate.wait()
            for blob in blobs[shard::concurrency]:
                start = time.perf_counter_ns()
                attempt = 0
                while True:
                    try:
                        operation(db, phase, blob, lanes)
                        db.commit()
                        break
                    except Exception as error:
                        if not db.retry(error):
                            raise
                        conflicts += 1
                        if time.perf_counter_ns() - start > 60_000_000_000:
                            raise RuntimeError(f"phase {phase}, Blob {blob}: contention exceeded 60 seconds") from error
                        time.sleep(rng.uniform(0, min(0.2, 0.0005 * 2 ** min(9, attempt))))
                        attempt += 1
                latencies.append((time.perf_counter_ns() - start) / 1000)
            return latencies, conflicts, time.perf_counter_ns()
        finally:
            db.close()

    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [pool.submit(worker, i) for i in range(concurrency)]
        gate.wait()
        samples = [f.result() for f in futures]
    wall = (max(end for _, _, end in samples) - start) / 1e9
    lat = sorted(v for group, _, _ in samples for v in group)
    return (round(len(lat) / wall, 2), round(lat[(len(lat)-1)//2]), round(lat[math.ceil(len(lat)*.99)-1]),
            sum(retries for _, retries, _ in samples))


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
            samples.append([rnd, engine, callers, lanes, name, count, *timed(connect, phase, blobs, callers, lanes)])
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
