"""Drive the public eviction settings and counter API against actual shard leases and remote files."""
import time

from shard_chaos import key_for, state


def wait_for(client, command, predicate):
    deadline = time.monotonic() + 15
    while True:
        value = client.ask(command)
        if predicate(value):
            return value
        assert time.monotonic() < deadline, (command, value)
        time.sleep(0.03)


def exercise_eviction(start, new_namespace):
    ok = ("status", 0)
    idle = ("eviction", 0, 0, 0, 0, 0, 0, 0)
    # Interval, buckets per round, keys per batch, high and low percentages, L0 threshold, cooldown.
    slow = (60000, 1, 1, 95, 90, 8, 30000)

    def member(ns, cap, settings, shards=1, buckets=1, **kwargs):
        client = start(ns=ns, cap=cap, shards=shards, buckets=buckets, eviction=settings, **kwargs)
        reply = client.line()
        assert reply[0] == "open", reply
        return client

    # Capacity pressure must wake the sleeping worker. The admission decision preserves the hot key.
    ns = new_namespace()
    owner = member(ns, 8, slow)
    assert owner.ask("put a 11") == owner.ask("put b 22") == ok
    assert owner.ask("get a") == ("get", 0, 11)
    assert owner.ask("put a 123456789") == ("status", 25)
    assert owner.ask("eviction") == idle
    assert owner.ask("put c 33") == ok
    assert owner.ask("io") == ("io", 0, 0, 0, 0, 0, 0)
    assert owner.ask("eviction") == ("eviction", 0, 0, 0, 1, 1, 0, 0)
    assert owner.ask("exist b") == ("exist", 0, 0) and owner.ask("get a") == ("get", 0, 11)
    owner.close()
    print("PASS hard capacity wakes one sleeping worker, rejects oversized items and preserves the MRU", flush=True)

    # No further Put, Flush, or Close is needed for the expired object to disappear from remote storage.
    ns = new_namespace()
    owner = member(ns, 1 << 20, (75, 1, 4, 95, 90, 8, 0), threshold=1)
    assert owner.ask("put dead 741 1400") == ok and owner.ask("flush") == ok
    assert owner.ask("files") == ("files", 2, 1, 1)
    before = owner.ask("head")
    # Fail the first upload after compaction. Idle owners must retry without a fresh user mutation.
    assert owner.ask("fault full") == ("armed", 1)
    result = wait_for(owner, "eviction", lambda v: v[3] == 1 and v[6] == 1)
    assert result[4:6] == (0, 0) and not result[7], result
    wait_for(owner, "head", lambda v: v[1] == 0 and v[3:] != before[3:])
    wait_for(owner, "files", lambda v: v == ("files", 0, 0, 1))
    owner.crash()
    replacement = member(ns, 1 << 20, slow, threshold=1)
    state(replacement, 0, 0, (0,))
    assert replacement.ask("get dead") == ("get", 2, 0)
    replacement.close()
    print("PASS idle TTL cleanup retries failed publication and releases remote SST and BlobDB files",
          flush=True)

    # The next owner must resume pending deletes even with an empty policy and very few L0 files.
    ns = new_namespace()
    owner = member(ns, 1 << 20, slow, threshold=1)
    assert owner.ask("put lone 412") == owner.ask("flush") == ok
    assert owner.ask("del lone") == owner.ask("flush") == ok
    assert owner.ask("eviction") == idle and owner.ask("files")[2] == 1
    owner.close()
    successor = member(ns, 1 << 20, (100, 1, 1, 95, 90, 100, 0), threshold=1)
    state(successor, 0, 0, (0,))
    assert successor.ask("get lone") == ("get", 2, 0)
    result = wait_for(successor, "eviction", lambda v: v[6] == 1)
    assert result[3:] == (0, 0, 0, 1, 0), result
    wait_for(successor, "files", lambda v: v == ("files", 0, 0, 1))
    successor.close()
    print("PASS a new writer reclaims the final deleted value even when both indexes reopen empty", flush=True)

    # Trigger on the exact high watermark. One key per visit requires hysteresis across two rounds.
    ns = new_namespace()
    owner = member(ns, 20, (300, 1, 1, 80, 40, 8, 1500))
    for key in "abcd":
        assert owner.ask(f"put {key} 11") == ok
    assert owner.ask("get a") == ("get", 0, 11)
    result = wait_for(owner, "eviction", lambda v: v[4] == 2)
    assert result[2] >= 2 and result[3:] == (0, 2, 0, 1, 0), result
    for key in "abcd":
        assert owner.ask(f"exist {key}") == ("exist", 0, int(key in "ad"))
    # The second removal must remain pending during cooldown and compact without another Put.
    result = wait_for(owner, "eviction", lambda v: v[6] == 2)
    assert result[3:] == (0, 2, 0, 2, 0), result
    assert owner.ask("flush") == ok
    owner.close()
    owner = member(ns, 20, slow)
    for key in "abcd":
        assert owner.ask(f"exist {key}") == ("exist", 0, int(key in "ad"))
    owner.close()
    print("PASS bounded LRU passes reach the low watermark, honor cooldown and recover with new settings", flush=True)

    # Three policy SSTs, one data SST. Even after explicit Flush has acknowledged every user revision,
    # a physical rewrite needs its own publication. Pause that upload to exercise the local KV path.
    ns = new_namespace()
    owner = member(ns, 1 << 20, (900, 1, 8, 95, 90, 3, 30000))
    assert owner.ask("put a 11") == owner.ask("put b 22") == owner.ask("flush") == ok
    original = set(owner.ask("sst-ids")[1:])
    assert len(original) == 2
    for key in "ab":
        assert owner.ask(f"get {key}")[1] == 0 and owner.ask("flush") == ok
    assert len(owner.ask("sst-ids")) == 5
    before = owner.ask("head")
    assert owner.ask("fault block") == ("armed", 1)
    assert owner.ask("wait-sync") == ("blocked",)
    assert owner.ask("get b") == ("get", 0, 22) and owner.ask("head") == before
    assert owner.ask("resume-sync") == ("resumed",)
    wait_for(owner, "head", lambda v: v[3:] != before[3:])
    compacted = wait_for(owner, "sst-ids", lambda v: len(v) == 3)
    assert len(original.intersection(compacted[1:])) == 1, (original, compacted)
    assert owner.ask("eviction")[6:] == (1, 0)
    owner.crash()
    restored = member(ns, 1 << 20, slow)
    state(restored, 0, 0, (0,))
    assert restored.ask("get a") == ("get", 0, 11) and restored.ask("get b") == ("get", 0, 22)
    restored.close()
    print("PASS policy-only compaction keeps the data SST and republishes while foreground reads continue", flush=True)

    # Rotate over all buckets. The pressure on bucket 0 must never select a victim in bucket 1.
    ns = new_namespace()
    fast = (100, 1, 8, 80, 40, 8, 0)
    owner = member(ns, 40, fast, buckets=2)
    follower = member(ns, 40, fast, buckets=2)
    reader = member(ns, 40, fast, buckets=2, role="reader")
    for key in ("item-0", "item-1", "item-3"):
        assert owner.ask(f"put {key} 1") == ok
    assert key_for(0, 2) == "item-1"
    result = wait_for(owner, "eviction", lambda v: v[4] == 1)
    assert result[2] <= result[1] and not result[7]
    assert owner.ask("exist item-1") == ("exist", 0, 0)
    assert owner.ask("exist item-0") == ("exist", 0, 1) and owner.ask("exist item-3") == ("exist", 0, 1)
    assert follower.ask("eviction") == reader.ask("eviction") == idle
    owner.close()
    state(follower, 0, 0, (0, 1))
    wait_for(follower, "eviction", lambda v: v[2] >= 2)
    assert reader.ask("eviction") == idle
    follower.close()
    reader.close()
    print("PASS per-bucket isolation, round-robin maintenance, inactive readers and standby promotion", flush=True)

    # Race queued pressure writes against transfer, then admit requests under a fresh grant.
    ns = new_namespace()
    left = member(ns, 16, slow, 2, 2)
    state(left, 0, 0, (0, 1))
    right = member(ns, 16, slow, 2, 2)
    state(left, 0, 0, (0,), (0, (0, 1)))
    state(right, 1, 0, (1,))
    assert left.ask("pressure-start") == ("started",)
    wait_for(left, "eviction", lambda v: v[5] >= 100)
    assert right.ask("move 0 drain 0 0 1") == ("move", 0, 1)
    state(left, 0, 1, (), (0, (0,)))
    state(right, 1, 1, (0, 1), (0, (1,)))
    assert left.ask("pressure-stop")[1] > 0 and left.ask("eviction")[7] == 0
    assert left.ask("put item-1 7") == ("status", 8)
    assert right.ask("put item-1 7") == ok and right.ask("get item-1") == ("get", 0, 7)
    assert right.ask("move 1 return 0 1 0") == ("move", 0, 2)
    state(left, 0, 2, (0,), (1, ()))
    assert left.ask("get item-1") == ("get", 0, 7)
    assert left.ask("put item-3 9") == ok and left.ask("get item-3") == ("get", 0, 9)
    right.close()
    left.close()
    print("PASS concurrent pressured writes drain on shard transfer and restart without stale jobs", flush=True)
