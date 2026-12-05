"""Shared catalog transactions, SQL adapter and timing for metastore storage benchmarks."""
import concurrent.futures
import math
import os
import random
import struct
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
                             "current_setting('full_page_writes'),current_setting('server_version'),"
                             "current_setting('shared_buffers')")
            fsync, sync, full, version, cache = self.cur.fetchone()
            assert (fsync, sync, full) == ("on", "on", "on"), "PostgreSQL durable commit settings required"
            settings = dict(version=version, fsync=fsync, synchronous_commit=sync,
                            full_page_writes=full, shared_buffers=cache)
            types = "k BYTEA NOT NULL,v BYTEA NOT NULL,PRIMARY KEY(ns,k))"
        else:
            self.cur.execute("SELECT @@innodb_flush_log_at_trx_commit,@@sync_binlog,@@log_bin,"
                             "VERSION(),@@innodb_buffer_pool_size")
            flush, sync, binlog, version, cache = self.cur.fetchone()
            assert (flush, sync, binlog) == (1, 1, 1), "MySQL durable redo and binary logging required"
            settings = dict(version=version.decode(), innodb_flush_log_at_trx_commit=flush, sync_binlog=sync,
                            log_bin=binlog, innodb_buffer_pool_bytes=cache)
            types = "k VARBINARY(1041) NOT NULL,v MEDIUMBLOB NOT NULL,PRIMARY KEY(ns,k)) ENGINE=InnoDB"
        self.cur.execute("CREATE TABLE IF NOT EXISTS kyte_group_probe(ns BIGINT NOT NULL," + types)
        self.commit()
        return settings

    def snapshot(self):
        # Map reads must observe Blob, mapping and Group from the same committed view.
        if self.pg:
            self.cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        else:
            self.cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            self.cur.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")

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
        row = self.cur.fetchone()
        return None if row is None else bytes(row[0])

    def scan(self):
        self.cur.execute("SELECT k,v FROM kyte_group_probe WHERE ns=%s", (self.ns,))
        return {bytes(k): bytes(v) for k, v in self.cur}

    def clean(self):
        self.cur.execute("DELETE FROM kyte_group_probe WHERE ns=%s", (self.ns,))
        self.commit()

    def duplicate(self, error):
        return getattr(error, "pgcode", None) == "23505" if self.pg else error.args[:1] == (1062,)

    def retry(self, error):
        retryable = (getattr(error, "pgcode", None) in ("40001", "40P01") if self.pg else
                     bool(error.args and error.args[0] in (1205, 1213)))
        self.db.rollback()
        return retryable

    def rollback(self):
        self.db.rollback()

    def commit(self):
        self.db.commit()

    def close(self):
        self.db.close()


def reserve(db, number, count, lane):
    k = key(0, number, lane)
    old = U64.unpack(db.get(k))[0]
    db.put(k, U64.pack(old + count))
    return old + 1


def operation(db, phase, blob, lanes=1, *, cached_ids=False):
    lane = (blob - 1) % lanes
    bk = key(2, blob)
    if phase == READ:
        data = db.get(bk, False)
        group = U64.unpack(db.last(key(7, blob), key(7, blob, 4096)))[0]
        assert group == blob and db.get(key(6, group), False) == body(4800, blob, group, PUBLISH)
        assert data[:8] == U64.pack(blob)
        return
    op = receipt(blob, phase)
    result = body(128 if phase == CREATE else 1000, blob, phase)
    # CreateBlob knows its successful receipt before claiming the name on the cache-hit path.
    final_claim = cached_ids and phase == CREATE
    if not db.claim(op, result if final_claim else b"pending"):
        prior = db.get(op)
        assert prior[:16] == PAIR.pack(blob, phase)
        return
    if phase == CREATE:
        assert db.claim(key(3, suffix=name(blob)), U64.pack(blob))
        db.new([(bk, body(192, blob, 0)), (key(4, blob, suffix=name(blob)), U64.pack(blob))])
    elif phase == PREPARE:
        assert db.get(bk) == body(192, blob, 0)
        assert db.get(key(6, blob)) == body(4800, blob, blob, PREPARE)
        group = BASE + (blob - 1) * (WIDTH + 1) + 1 if cached_ids else reserve(db, 1, WIDTH + 1, lane)
        db.new([*physical_rows(group), (key(6, group), body(4800, blob, group, PREPARE))])
        db.put(bk, body(192, blob, group))
    else:
        _, group = PAIR.unpack_from(db.get(bk))
        assert db.get(key(6, group)) == body(4800, blob, group, PREPARE)
        assert db.get(key(6, blob)) == body(4800, blob, blob, PREPARE)
        db.put(key(6, blob), body(4800, blob, blob, PREPARE, 4096))  # Predecessor progress.
        revision = reserve(db, 2, 1, lane)
        first = BASE + (blob - 1) * WIDTH + 1 if cached_ids else reserve(db, 3, WIDTH, lane)
        db.new(list(seal_rows(blob, blob, first, revision)))
        db.new([(key(7, blob), U64.pack(blob))])
        db.put(key(6, blob), body(4800, blob, blob, PUBLISH))
        db.put(key(6, group), body(4800, blob, group, PUBLISH))
        db.put(bk, body(192, blob, group, first, revision))
    if not final_claim:
        db.put(op, result)


def verify(db, blobs, lanes=1, *, cached_ids=False):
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
            if not cached_ids or seq == 2:
                assert rows.pop(key(0, seq, lane)) == U64.pack(base + size)
    assert not rows


def timed_calls(connect, call, blobs, concurrency):
    start = 0

    def start_timer():
        nonlocal start
        start = time.perf_counter_ns()

    gate = threading.Barrier(concurrency + 1, action=start_timer, timeout=30)

    def worker(shard):
        try:
            db = connect()
        except BaseException:
            gate.abort()
            raise
        latencies = []
        conflicts = 0
        rng = random.Random(9021 + shard)
        try:
            gate.wait()
            for blob in blobs[shard::concurrency]:
                start = time.perf_counter_ns()
                conflicts += call(db, blob, rng)
                latencies.append((time.perf_counter_ns() - start) / 1000)
            return latencies, conflicts, time.perf_counter_ns()
        finally:
            db.close()

    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [pool.submit(worker, i) for i in range(concurrency)]
        try:
            gate.wait()
        except threading.BrokenBarrierError:
            for future in futures:
                error = future.exception()
                if error is not None and not isinstance(error, threading.BrokenBarrierError):
                    raise error
            raise
        samples = [f.result() for f in futures]
    wall = (max(end for _, _, end in samples) - start) / 1e9
    lat = [v for group, _, _ in samples for v in group]
    return round(len(lat) / wall, 2), *percentiles(lat), sum(retries for _, retries, _ in samples)


def percentiles(samples):
    ordered = sorted(samples)
    return round(ordered[(len(ordered) - 1) // 2]), round(ordered[math.ceil(len(ordered) * .99) - 1])


def transact(db, action, rng):
    """Retry only a confirmed lock/serialization abort, within one logical operation's latency."""
    start = time.monotonic()
    retries = 0
    while True:
        try:
            action()
            db.commit()
            return retries
        except Exception as error:
            if not db.retry(error):
                raise
            if time.monotonic() - start >= 60:
                raise RuntimeError("catalog transaction exceeded the contention retry budget") from error
            time.sleep(rng.uniform(0, min(0.2, 0.0005 * 2 ** min(9, retries))))
            retries += 1
