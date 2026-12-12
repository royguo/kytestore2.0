"""Prove that signal classification and a fenced, bucket-local rebuild protect other data."""
import ctypes
import subprocess

from chunk_client import open_client
from cluster_chaos import Binding
from eviction_chaos import wait_for
from shard_chaos import key_for, state


def delete_sole_chunk(cluster, client):
    # Limit destructive faults to the disposable cluster. Check the physical identity and UID before deletion.
    _, high, low = client.ask("file-id 0 blob")
    probe = cluster.build / "cluster_binding_probe"
    routes = subprocess.check_output([probe, "routes", cluster.address, f"{high:016x}{low:016x}", "0"],
                                     env=cluster.env, text=True, timeout=8)
    [slot] = [Binding(*row.split()) for row in routes.splitlines()]
    assert slot.eligible == "1" and int(slot.uid) and slot.host == "127.0.0.1", slot
    assert any(cluster.ports[role] == int(slot.port) and cluster.ids[role] == (slot.node, slot.disk)
               for role in cluster.disks), slot
    lib, handle = open_client(cluster.build / "libkytestore_client.so", int(slot.port))
    try:
        lib.kytestore_chunk_delete.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_uint64, ctypes.c_void_p]
        error = ctypes.create_string_buffer(256)
        code = lib.kytestore_chunk_delete(handle, int(slot.unit), int(slot.uid), error)
        assert code == 0, (code, error.value)
    finally:
        lib.kytestore_client_close(handle)


def exercise_recovery(start, new_namespace, cluster):
    ok = ("status", 0)
    target, survivor = [key_for(i, 2) for i in range(2)]
    size = 192 * 1024
    whole = (0, 1)

    def member(ns, mode="open"):
        c = start(ns=ns, mode=mode, cap=4 << 20, shards=1, buckets=2, threshold=16384,
                  eviction=(60000, 1, 64, 95, 90, 8, 30000))
        reply = c.line()
        assert reply[0] == "open", reply
        state(c, 0, 0, whole)
        return c

    def populate(ns):
        client = member(ns)
        assert client.ask(f"bulk-put {target} {size}") == ("bulk", 0, 1)
        assert client.ask(f"put {survivor} 77") == ok
        assert client.ask("flush") == ok
        assert client.ask("files") == ("files", 2, 1, 1)
        return client

    ns = new_namespace()
    populate(ns).close()
    c = member(ns)
    before = c.ask("local")
    delete_sole_chunk(cluster, c)
    failed = c.ask(f"bulk-get {target} {size}")
    assert failed == ("bulk", 11, 0), failed
    assert c.ask(f"get {survivor}") == ("get", 0, 77)
    wait_for(c, "rebuilds", lambda v: v == ("rebuilds", 1))
    assert c.ask("local") == before and c.ask(f"get {target}") == ("get", 2, 0)
    assert c.ask(f"put {target} 93") == ok and c.ask("flush") == ok
    c.crash()
    c = member(ns)
    assert c.ask(f"get {target}") == ("get", 0, 93)
    assert c.ask(f"get {survivor}") == ("get", 0, 77)
    c.close()
    print("PASS real ChunkServer deletion of the only value replica, fenced rebuild and cold reopen", flush=True)

    # Remove an actual object with the installed SDK. Reopening must publish an empty head for
    # the damaged bucket only. Restart twice to prove the replacement is reachable.
    for kind in ("sst", "blob", "policy", "directory"):
        ns = new_namespace()
        c = populate(ns)
        assert c.ask(f"unlink-file 0 {kind}") == ok
        c.crash()
        c = member(ns)
        assert c.ask("rebuilds") == ("rebuilds", 1)
        assert c.ask(f"get {target}") == ("get", 2, 0)
        assert c.ask(f"get {survivor}") == ("get", 0, 77)
        assert c.ask("usage 0")[2] == 0
        assert c.ask(f"put {target} 92") == ok and c.ask("flush") == ok
        c.crash()
        c = member(ns)
        assert c.ask("rebuilds") == ("rebuilds", 0)
        assert c.ask(f"get {target}") == ("get", 0, 92) and c.ask(f"get {survivor}") == ("get", 0, 77)
        c.close()
        print(f"PASS missing {kind} resets one bucket, publishes a fresh head and survives another crash", flush=True)

    # The public SDK fault shim affects the next cold PRead. Each fixture starts without a warm
    # BlobDB cache. A reversible read fault must never publish a new empty head.
    for fault in ("read-unavailable", "read-timeout", "read-busy", "lost-chunk-once"):
        ns = new_namespace()
        populate(ns).close()
        c = member(ns)
        before = c.ask("local")
        assert c.ask(f"fault {fault}") == ("armed", 1)
        first = c.ask(f"bulk-get {target} {size}")
        if fault == "lost-chunk-once":
            assert first == ("bulk", 0, 1), first
        else:
            assert first[1] in (8, 11), (fault, first)
        assert c.ask(f"bulk-get {target} {size}") == ("bulk", 0, 1)
        assert c.ask("flush") == ok and c.ask("rebuilds") == ("rebuilds", 0)
        assert c.ask("local") == before and c.ask(f"get {survivor}") == ("get", 0, 77)
        c.close()
        print(f"PASS {fault} preserves the live database, writer fence and both buckets", flush=True)

    for fault in ("lost-chunk", "broken-chunk", "bad-crc"):
        ns = new_namespace()
        populate(ns).close()
        c = member(ns)
        before = c.ask("local")
        assert c.ask(f"fault {fault}") == ("armed", 1)
        failed = c.ask(f"bulk-get {target} {size}")
        assert failed == ("bulk", 11, 0), (fault, failed)
        assert c.ask(f"put {survivor} 83") == ok
        assert c.ask(f"get {survivor}") == ("get", 0, 83)
        wait_for(c, "rebuilds", lambda v: v == ("rebuilds", 1))
        assert c.ask("local") == before
        assert c.ask(f"get {target}") == ("get", 2, 0)
        assert c.ask(f"put {target} 91") == ok and c.ask("flush") == ok
        c.crash()
        c = member(ns)
        assert c.ask(f"get {target}") == ("get", 0, 91)
        assert c.ask(f"get {survivor}") == ("get", 0, 83)
        c.close()
        print(f"PASS live {fault} rebuilds only the lost bucket without changing the shard fence", flush=True)

    for mode in ("fail-restore", "fail-refresh"):
        ns = new_namespace()
        populate(ns).close()
        c = member(ns, mode=mode)
        before = c.ask("local")
        assert c.ask(f"get {survivor}") == ("get", 0, 77)
        wait_for(c, f"bulk-get {target} {size}", lambda v: v == ("bulk", 0, 1))
        assert c.ask("rebuilds") == ("rebuilds", 0) and c.ask("local") == before
        c.close()
        print(f"PASS {mode} retries the original directory while its sibling serves", flush=True)

    ns = new_namespace()
    populate(ns).close()
    c = member(ns)
    before = c.ask("local")
    assert c.ask("fault lost-chunk-block") == ("armed", 1)
    assert c.ask(f"bulk-get {target} {size}") == ("bulk", 11, 0)
    assert c.ask("wait-sync") == ("blocked",)
    try:
        assert c.ask(f"put {target} 99") == ("status", 11)
        assert c.ask("usage 0")[1] == 11 and c.ask("rebuilds") == ("rebuilds", 0)
        assert c.ask(f"put {survivor} 80") == ok and c.ask(f"get {survivor}") == ("get", 0, 80)
        assert c.ask("local") == before
        assert c.ask("fault full") == ("armed", 1)
    finally:
        assert c.ask("resume-sync") == ("resumed",)
    wait_for(c, "rebuilds", lambda v: v == ("rebuilds", 1))
    assert c.ask("local") == before and c.ask(f"get {target}") == ("get", 2, 0)
    assert c.ask("flush") == ok
    c.crash()
    c = member(ns)
    assert c.ask(f"get {survivor}") == ("get", 0, 80)
    assert c.ask(f"get {target}") == ("get", 2, 0)
    c.close()
    print("PASS paused and failed replacement keeps the damaged bucket closed until a successful retry", flush=True)
