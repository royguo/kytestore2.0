"""Exercise the installed KiteCache API across real TCP peers, including delayed and lost replies."""
from concurrent.futures import ThreadPoolExecutor
import signal
import time

from bucket_chaos import pause
from shard_chaos import key_for, read, state


def exercise_forwarding(start, new_namespace, cluster):
    ok = ("status", 0)
    cached = ("io", 0, 0, 0, 0, 0, 0)
    quiet = (60000, 1, 1, 95, 90, 8, 30000)

    def member(ns, shards=3, buckets=6, capacity=24 << 20, **kwargs):
        client = start(ns=ns, shards=shards, buckets=buckets, cap=capacity, eviction=quiet, **kwargs)
        reply = client.line()
        assert reply[0] == "open", reply
        return client

    def calls(client):
        return client.ask("peer-calls")[1]

    ns = new_namespace()
    a, b, c = [member(ns) for _ in range(3)]
    # Membership can change while each new process opens. Wait for the final shard geometry.
    state(a, 0, 0, (0, 3), (0, tuple(range(6))), (0, (0, 2, 3)))
    state(b, 1, 0, (1, 4), (0, (1, 4, 5)))
    state(c, 2, 0, (2, 5))
    x, y, z = [key_for(i, 6) for i in range(3)]
    for local, remote, key in ((a, b, x), (b, c, y), (c, a, z)):
        assert local.ask(f"put {key} 31") == ok
        read(remote, key, 31)
        assert remote.ask("io") == cached
    before = [calls(client) for client in (a, b, c)]
    # A single peer hop in either direction, even when two writers serve each other concurrently.
    with ThreadPoolExecutor(2) as pool:
        tasks = [pool.submit(src.ask, f"put {key} 32") for src, key in ((a, y), (b, x))]
        assert [task.result() for task in tasks] == [ok, ok]
    assert a.ask("io") == b.ask("io") == cached
    assert a.ask(f"get {x}") == b.ask(f"get {y}") == ("get", 0, 32)
    assert [calls(client) for client in (a, b, c)] == [before[0] + 1, before[1] + 1, before[2]]
    assert c.ask(f"get {x}") == ("get", 0, 32)
    assert c.ask(f"exist {x}") == ("exist", 0, 1)
    assert b.ask(f"touch {x} 75") == ok
    time.sleep(0.11)
    assert c.ask(f"exist {x}") == ("exist", 0, 0)
    assert b.ask(f"get {x}") == ("get", 2, 0)
    assert c.ask(f"touch {x} 10") == ("status", 2)
    assert b.ask(f"put {x} 44 75") == ok
    time.sleep(0.11)
    assert a.ask(f"get {x}") == ("get", 2, 0)
    assert b.ask(f"put {x} 45 60000") == c.ask(f"touch {x} 0") == ok
    assert b.ask(f"del {x}") == c.ask(f"del {x}") == ok
    assert a.ask(f"exist {x}") == ("exist", 0, 0)
    print("PASS bidirectional single-hop writer KV, third writer visibility, TTL, misses and idempotent delete",
          flush=True)

    # Cached foreground routing and ownership checks work in the valid lease window.
    rs, ms = cluster.live["rs"], cluster.live["ms"]
    pause(rs)
    try:
        pause(ms)
        try:
            assert b.ask(f"put {x} 48") == ok
            assert c.ask(f"get {x}") == ("get", 0, 48)
        finally:
            ms.send_signal(signal.SIGCONT)
    finally:
        rs.send_signal(signal.SIGCONT)
    reader = member(ns, role="reader")
    read(reader, x, 48)
    for command in (f"put {x} 86", f"del {x}", f"touch {x} 500"):
        assert reader.ask(command) == ("status", 29)
    assert reader.ask("fault reader-delete") == ("armed", 1)
    assert reader.ask(f"get {x}") == ("get", 4, 0)
    assert a.ask(f"get {x}") == ("get", 0, 48)
    reader.close()
    print("PASS hot writer traffic with RS and MS paused and owner rejection of a reader mutation", flush=True)

    # Both bytes after the key NUL and zero-length values must survive forwarding.
    count = calls(a)
    binary = a.ask("binary foo")
    assert binary[0] == "binary" and binary[1] % 3 != 0 and calls(a) == count + 5, binary
    boundary = (1 << 20) - len(x) - 37
    assert b.ask(f"bulk-put {x} {boundary}") == ("bulk", 0, 1)
    assert c.ask(f"bulk-get {x} {boundary}") == ("bulk", 0, 1)
    count = calls(b)
    assert b.ask(f"bulk-put {x} {boundary + 1}") == ("bulk", 30, 0)
    assert calls(b) == count
    assert a.ask(f"bulk-get {x} {boundary}") == ("bulk", 0, 1)
    assert a.ask(f"bulk-put {x} {(1 << 20) + 1}") == ("bulk", 0, 1)
    assert b.ask(f"get {x}") == ("get", 30, 0)
    assert b.ask(f"put {x} 51") == ok
    print("PASS binary keys, empty values, exact frame limit, oversized requests and replies", flush=True)

    for command, response in ((f"put {x} 52", ("status", 12)), (f"get {x}", ("get", 11, 0)),
                              (f"exist {x}", ("exist", 11, 0)), (f"touch {x} 60000", ("status", 12)),
                              (f"del {x}", ("status", 12))):
        count = calls(c)
        assert c.ask("fault lost-peer") == ("armed", 1)
        assert c.ask(command) == response, command
        assert calls(c) == count + 1
        expected = ("get", 2, 0) if command.startswith("del ") else ("get", 0, 52)
        assert a.ask(f"get {x}") == expected
    print("PASS lost write replies stay ambiguous without replay and interrupted reads preserve outputs", flush=True)

    # Stall the real TCP response after the owner has applied the write. The sender must not
    # confuse a timeout with a pre-admission refusal, even if the committed value is visible.
    count = calls(b)
    assert a.ask("fault block-peer-reply") == ("armed", 1)
    with ThreadPoolExecutor(1) as pool:
        reply = pool.submit(b.ask, f"put {x} 60")
        try:
            assert a.ask("wait-sync") == ("blocked",)
            assert a.ask(f"get {x}") == ("get", 0, 60)
            assert reply.result(timeout=4) == ("status", 12)
        finally:
            assert a.ask("resume-sync") == ("resumed",)
    assert calls(b) == count + 1
    read(b, x, 60)
    print("PASS real peer timeout after an applied Put, no replay and successful reconnect", flush=True)

    # Hold a packet after route selection. The origin must be free to install the new revision.
    # The previous owner must refuse the delayed call without recursively forwarding to the new owner.
    before = [calls(client) for client in (a, b, c)]
    assert c.ask(f"block-put {x} 71") == ("blocked",)
    # The second packet targets a bucket whose owner stays the same but the revision changes.
    assert a.ask(f"block-put {y} 72") == ("blocked",)
    try:
        assert b.ask("move 0 transit 0 0 1") == ("move", 0, 1)
        state(a, 0, 1, (3,), (0, (0, 3)))
        state(b, 1, 1, (0, 1, 4), (0, (1, 4)))
        state(c, 2, 1, (2, 5), (0, (2, 5)))
    finally:
        one, two = c.ask("resume-put"), a.ask("resume-put")
    assert one == two == ok, (one, two)
    assert [calls(client) for client in (a, b, c)] == [before[0] + 2, before[1], before[2] + 2]
    assert b.ask(f"get {y}") == ("get", 0, 72)
    assert b.ask(f"get {x}") == ("get", 0, 71)
    assert a.ask(f"get {x}") == ("get", 0, 71)
    assert b.ask("flush") == ok
    b.crash()
    state(a, 0, 1, (0, 1, 3), (1, (3,)))
    state(c, 2, 1, (2, 4, 5), (1, (2, 5)))
    read(c, x, 71)
    assert c.ask(f"put {x} 72") == ok
    replacement = member(ns)
    state(a, 0, 1, (3,), (1, (0, 1, 3)))
    state(replacement, 1, 1, (0, 1, 4))
    state(c, 2, 1, (2, 5), (1, (2, 4, 5)))
    read(c, x, 72)
    read(a, x, 72)
    for client in (a, replacement, c):
        client.close()
    print("PASS in-flight reassignment, bounded retry from origin, writer death, fallback and refill", flush=True)

    ns = new_namespace()
    small = dict(shards=2, buckets=2, capacity=16)
    left, right = [member(ns, **small) for _ in range(2)]
    state(left, 0, 0, (0,), (0, (0, 1)))
    state(right, 1, 0, (1,))
    # FNV-1a hashes a,c,e to bucket zero. Only the owner may evict or change its charge.
    assert left.ask("put a 123") == ok
    read(right, "a", 123)
    assert right.ask("put c 456") == ok
    assert right.ask("get a") == ("get", 0, 123)
    assert right.ask("put e 789") == ok
    assert right.ask("put a 12345678") == ("status", 25)
    assert left.ask("exist c") == ("exist", 0, 0)
    assert left.ask("get a") == ("get", 0, 123)
    assert left.ask("usage 0")[2] == right.ask("usage 0")[2] == 8
    assert left.ask("eviction")[4:6] == (1, 1) and right.ask("eviction")[4:6] == (0, 0)
    left.close()
    right.close()
    print("PASS peer Get promotes LRU, pressure eviction and quota accounting run only at the owner", flush=True)

    ns = new_namespace()
    wide = dict(shards=2, buckets=2, mode="wide-peer")
    left, right = [member(ns, **wide) for _ in range(2)]
    state(left, 0, 0, (0,), (0, (0, 1)))
    state(right, 1, 0, (1,))
    assert left.ask("put a 61") == ok
    read(right, "a", 61)
    assert right.ask("bulk-put a 1200000") == ("bulk", 0, 1)
    assert right.ask("bulk-get a 1200000") == ("bulk", 0, 1)
    print("PASS configurable 2 MiB peer frame allows larger remote Put and Get", flush=True)

    # The same SDK IDs and hash geometry exist simultaneously in two independent directories.
    other = new_namespace()
    first, second = [member(other, **wide) for _ in range(2)]
    state(first, 0, 0, (0,), (0, (0, 1)))
    state(second, 1, 0, (1,))
    assert first.ask("put a 11") == ok
    read(second, "a", 11)
    assert second.ask("put a 12") == ok
    assert right.ask("bulk-get a 1200000") == ("bulk", 0, 1)
    assert right.ask("del a") == ok
    assert left.ask("get a") == ("get", 2, 0)
    assert second.ask("get a") == ("get", 0, 12)
    for client in (left, right, first, second):
        client.close()
    print("PASS overlapping SDK IDs and identical keys stay isolated across two live namespaces", flush=True)
