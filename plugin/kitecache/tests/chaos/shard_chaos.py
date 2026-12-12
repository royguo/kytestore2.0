"""Exercise the public KiteCache contract across independently renewing shard writers."""
from concurrent.futures import ThreadPoolExecutor
import signal
import time

from bucket_chaos import pause


def key_for(bucket, count):
    # The public FNV-1a mapping must be reproducible by a router outside the SDK.
    for i in range(100000):
        key = f"item-{i}"
        h = 14695981039346656037
        for byte in key.encode():
            h = ((h ^ byte) * 1099511628211) & ((1 << 64) - 1)
        if h % count == bucket:
            return key
    raise AssertionError((bucket, count))


def state(client, shard, revision, ids, *previous):
    """Every sample must be a complete old set, unavailable, or a complete new set."""
    deadline = time.monotonic() + 15
    while True:
        seen = client.ask("local")
        assert seen[:2] == ("local", shard), seen
        current = (seen[2], seen[4:])
        if seen[3] and current == (revision, ids):
            return seen[3]
        if seen[3]:
            assert current in previous, (seen, revision, ids, previous)
        else:
            assert not seen[4:], seen
        assert time.monotonic() < deadline, (seen, revision, ids)
        time.sleep(0.02)


def read(client, key, expected):
    deadline = time.monotonic() + 10
    while True:
        result = client.ask(f"get {key}")
        if result == ("get", 0, expected):
            return
        assert result[1] in (4, 8, 11) and time.monotonic() < deadline, (key, result, expected)
        time.sleep(0.03)


def exercise_shards(start, new_namespace):
    ok = ("status", 0)
    local = ("io", 0, 0, 0, 0, 0, 0)

    def member(ns, shards=2, buckets=8, reader=False):
        c = start(ns=ns, cap=16 << 20, shards=shards, buckets=buckets, role="reader" if reader else "writer")
        reply = c.line()
        assert reply[0] == "open", reply
        c.sdk_id = reply[3]
        return c

    def route(reader, bucket, expected):
        deadline = time.monotonic() + 10
        while True:
            seen = reader.ask(f"owner {bucket}")
            assert reader.ask("io") == local
            if seen == ("owner", 0, expected.sdk_id):
                return
            assert seen[1] in (0, 11) and time.monotonic() < deadline, (seen, expected.sdk_id)
            time.sleep(0.02)

    # More slots than one MS batch. The two binding calls must still produce one local set and one renewal stream.
    large = new_namespace()
    interrupted = start(ns=large, cap=16 << 20, shards=1, buckets=1025, mode="lose-second")
    assert interrupted.line() == ("error", 12)
    interrupted.close()
    wide = member(large, 1, 1025)
    token = state(wide, 0, 0, tuple(range(1025)))
    before = wide.ask("counters")
    assert before[1] == 1 and before[3:] == (2, 0), before
    t0 = time.monotonic()
    for i in (0, 1023, 1024):
        key = key_for(i, 1025)
        assert wide.ask(f"put {key} 91") == ok and wide.ask("io") == local
        assert wide.ask(f"get {key}") == ("get", 0, 91) and wide.ask("io") == local
    time.sleep(0.85)
    after = wide.ask("counters")
    assert after[1] == 1 and after[3:] == (2, 0), after
    assert 1 <= after[2] - before[2] <= 1 + int((time.monotonic() - t0) / 0.2), (before, after)
    assert state(wide, 0, 0, tuple(range(1025))) == token
    wide.close()
    print("PASS second batch reply loss, 1025 buckets on one lease and one renewal stream", flush=True)

    # The RS transaction limit is independent of the number of slots an SDK can hold.
    ns = new_namespace()
    whole = tuple(range(1025))
    first = member(ns, 2, len(whole))
    state(first, 0, 0, whole)
    second = member(ns, 2, len(whole))
    even, odd = whole[::2], whole[1::2]
    state(first, 0, 0, even, (0, whole))
    state(second, 1, 0, odd)
    request = "move 0 boundary " + " ".join(f"{i} {i % 2} {1 - i % 2}" for i in range(1024))
    assert first.ask(request + " 1024 0 1") == ("move", 1, 0)
    assert second.ask(request) == ("move", 0, 1)
    assert first.ask(request) == ("move", 0, 1)
    state(first, 0, 1, odd + (1024,), (0, even))
    state(second, 1, 1, even[:-1], (0, odd))
    second.close()
    state(first, 0, 1, whole, (1, odd + (1024,)))
    returning = start(ns=ns, cap=16 << 20, shards=2, buckets=len(whole), mode="stale-map")
    assert returning.line()[0] == "open"
    state(first, 0, 1, odd + (1024,), (1, whole))
    state(returning, 1, 1, even[:-1])
    returning.close()
    first.close()
    print("PASS 1024-bucket exchange, oversized rejection, two-batch takeover and retry of stale paged map", flush=True)

    # Two independent controllers race the same revision. The uninvolved writer must keep its fence.
    group = new_namespace()
    x = member(group, 3, 6)
    state(x, 0, 0, tuple(range(6)))
    y = member(group, 3, 6)
    state(x, 0, 0, (0, 2, 3), (0, tuple(range(6))))
    state(y, 1, 0, (1, 4, 5))
    z = member(group, 3, 6)
    state(x, 0, 0, (0, 3), (0, (0, 2, 3)))
    state(y, 1, 0, (1, 4), (0, (1, 4, 5)))
    stable = state(z, 2, 0, (2, 5))
    moving = key_for(0, 6)
    assert x.ask(f"put {moving} 73") == ok
    assert x.ask("fault block") == ("armed", 1)
    commands = ["move 0 race-a 0 0 1 4 1 0", "move 0 race-b 0 0 1 4 1 0"]
    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(client.ask, cmd) for client, cmd in zip((x, y), commands)]
        replies = [f.result() for f in futures]
    assert sorted(replies) == [("move", 0, 1), ("move", 4, 0)], replies
    winner = commands[replies.index(("move", 0, 1))]
    assert z.ask(winner.replace("0 0 1 4 1 0", "4 1 0 0 0 1")) == ("move", 0, 1)
    # The source has stopped admitting writes but is still draining. It must keep renewing
    # even when a transfer spans a full TTL. The target must not expose any partial set.
    assert x.ask("wait-sync") == ("blocked",)
    try:
        previous = x.ask("counters")[2]
        until = time.monotonic() + 5
        while True:
            seen = y.ask("local")
            if seen[3:] == (0,):
                break
            assert seen[2] == 0 and seen[4:] == (1, 4) and time.monotonic() < until, seen
            time.sleep(0.02)
        time.sleep(0.7)
        assert x.ask("counters")[2] > previous
        for client in (x, y):
            assert client.ask("local")[3:] == (0,)
            assert client.ask(f"put {moving} 89") == ("status", 8)
        assert z.ask("local")[3:] == (stable, 2, 5)
    finally:
        assert x.ask("resume-sync") == ("resumed",)
    state(x, 0, 1, (3, 4), (0, (0, 3)))
    state(y, 1, 1, (0, 1), (0, (1, 4)))
    assert state(z, 2, 1, (2, 5), (0, (2, 5))) == stable
    read(y, moving, 73)
    for client in (z, y, x):
        client.close()
    print("PASS concurrent CAS, blocked drain beyond TTL, atomic admission and unchanged third shard", flush=True)

    # A logical reassignment to a vacant role leaves the same effective writer in place.
    sparse = new_namespace()
    one = member(sparse, 2, 1)
    saved = state(one, 0, 0, (0,))
    assert one.ask("put single 57") == ok
    assert one.ask("move 0 vacant 0 0 1") == ("move", 0, 1)
    assert state(one, 0, 1, (0,), (0, (0,))) == saved
    observer = member(sparse, 2, 1, reader=True)
    route(observer, 0, one)
    read(observer, "single", 57)
    assert observer.ask("io") == local
    two = member(sparse, 2, 1)
    state(one, 0, 1, (), (1, (0,)))
    state(two, 1, 1, (0,))
    read(two, "single", 57)
    route(observer, 0, two)
    read(observer, "single", 57)
    two.crash()
    state(one, 0, 1, (0,), (1, ()))
    read(one, "single", 57)
    route(observer, 0, one)
    read(observer, "single", 57)
    observer.close()
    one.close()
    print("PASS more shards than buckets, assignment to an empty role and fallback without a revision change", flush=True)

    ns = new_namespace()
    ids = tuple(range(8))
    even, odd = ids[::2], ids[1::2]
    keys = [key_for(i, 8) for i in ids]
    a = member(ns)
    initial = state(a, 0, 0, ids)
    for i, key in enumerate(keys):
        assert a.ask(f"put {key} {i + 10}") == ok and a.ask("io") == local
    assert a.ask("flush") == ok
    b = member(ns)
    first = state(a, 0, 0, even, (0, ids))
    assert first > initial
    state(b, 1, 0, odd)
    standby = member(ns)
    reader = member(ns, reader=True)
    assert standby.ask("local") == ("local", 0, 0, 0)
    assert reader.ask("local")[3:] == (0,)
    assert reader.ask("move 0 read-only 0 0 1") == ("move", 29, 0)
    read(b, keys[0], 10)
    assert b.ask(f"put {keys[0]} 99") == ok
    read(a, keys[0], 99)
    assert b.ask(f"put {keys[0]} 10") == ok
    for i, key in enumerate(keys):
        read(b if i % 2 else a, key, i + 10)
        read(reader, key, i + 10)
    assert reader.ask("counters")[1:] == (0, 0, 0, 0)
    assert standby.ask("counters")[1:] == (0, 0, 0, 0)
    print("PASS shard refill restores independent heads and excludes read-only and standby members", flush=True)

    for command, code in (("0 dup 0 0 1 0 0 1", 1), ("0 no-op 1 1 1", 1), ("0 bad-id 8 0 1", 5),
                          ("0 bad-role 0 0 2", 5), ("0 empty", 1), ("1 ahead 0 0 1", 4),
                          ("0 stale 0 0 1 3 0 1", 4)):
        assert a.ask("move " + command) == ("move", code, 0), command
    assert state(a, 0, 0, even) == first
    swap = "move 0 exchange 0 0 1 2 0 1 5 1 0 7 1 0"
    undo = "move 1 revert 0 1 0 2 1 0 5 0 1 7 0 1"
    left, right = (4, 5, 6, 7), (0, 1, 2, 3)
    assert a.ask(swap) == ("move", 0, 1)
    assert b.ask(swap) == ("move", 0, 1)
    assert b.ask("move 0 exchange 0 0 1") == ("move", 4, 0)
    assert a.ask("move 0 late 4 0 1") == ("move", 4, 0)
    second = state(a, 0, 1, left, (0, even))
    assert second > first
    state(b, 1, 1, right, (0, odd))
    for i, key in enumerate(keys):
        read(a if i in left else b, key, i + 10)
        read(reader, key, i + 10)
        read(b if i in left else a, key, i + 10)
    assert b.ask(f"put {keys[0]} 100") == ok and b.ask("flush") == ok
    print("PASS atomic two-way assignment, exact replay, stale source, duplicate and invalid IDs", flush=True)

    # Pause after MS has accepted a complete new set. Another RS revision now supersedes that set.
    assert a.ask("fault block-bind") == ("armed", 1)
    assert b.ask(undo) == ("move", 0, 2)
    assert a.ask("wait-sync") == ("blocked",)
    assert a.ask("local")[3:] == (0,) and a.ask(f"get {keys[4]}")[1] == 8
    assert b.ask(swap.replace("0 exchange", "2 again")) == ("move", 0, 3)
    assert a.ask("resume-sync") == ("resumed",)
    state(a, 0, 3, left)
    state(b, 1, 3, right, (1, right), (2, odd))
    read(reader, keys[0], 100)
    assert a.ask("fault lost-bind") == ("armed", 1)
    assert b.ask(undo.replace("1 revert", "3 back")) == ("move", 0, 4)
    state(a, 0, 4, even, (3, left))
    state(b, 1, 4, odd, (3, right))
    read(a, keys[0], 100)
    read(reader, keys[0], 100)
    print("PASS superseded recovery is never exposed and a lost binding reply rolls back the grant", flush=True)

    # Moving every bucket is legal. An elected writer with zero holdings differs from a standby.
    assert b.ask("move 4 empty 0 0 1 2 0 1 4 0 1 6 0 1") == ("move", 0, 5)
    state(a, 0, 5, (), (4, even))
    state(b, 1, 5, ids, (4, odd))
    assert a.ask("flush") == ok and a.ask(f"put {keys[4]} 66") == ok
    read(b, keys[4], 66)
    assert a.ask(f"put {keys[4]} 14") == ok
    assert b.ask("move 5 undo-empty 0 1 0 2 1 0 4 1 0 6 1 0") == ("move", 0, 6)
    old = state(a, 0, 6, even, (5, ()))
    state(b, 1, 6, odd, (5, ids))
    read(a, keys[0], 100)
    print("PASS empty shard and full reacquisition preserve every bucket's published head", flush=True)

    # A former writer resumes an upload after the replacement has published another value.
    assert a.ask(f"put {keys[0]} 101") == ok and a.ask("block-flush") == ("blocked",)
    pause(a.p)
    try:
        newer = state(standby, 0, 6, even)
        assert newer > old
        read(standby, keys[0], 100)
        assert standby.ask(f"put {keys[0]} 102") == ok and standby.ask("flush") == ok
    finally:
        a.p.send_signal(signal.SIGCONT)
    assert a.ask("resume-flush")[1] != 0 and a.ask(f"get {keys[0]}")[1] in (4, 8, 11)
    a.close()
    read(reader, keys[0], 102)
    b.crash()
    state(standby, 0, 6, ids, (6, even))
    route(reader, 1, standby)
    for i, key in enumerate(keys):
        read(standby, key, 102 if not i else i + 10)
    replacement = member(ns)
    state(standby, 0, 6, even, (6, ids))
    state(replacement, 1, 6, odd)
    for i, key in enumerate(keys):
        read(reader, key, 102 if not i else i + 10)
    reader.close()
    replacement.close()
    standby.close()
    print("PASS stale upload after takeover, whole-shard loss and refill with three SDK roles", flush=True)
