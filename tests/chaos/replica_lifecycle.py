#!/usr/bin/env python3
"""Exercise the single-node publication contract through two SPDK AIO endpoints."""
import argparse
import concurrent.futures
import ctypes as c
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools/bench_tool"))
from replica_repair import aio, append, client, control, verify, INTERNAL, PAGE

class ChunkInfo(c.Structure):
    _fields_ = [(k, c.c_uint32) for k in ("size", "version")] + [
        (k, c.c_uint64) for k in ("id", "eof", "capacity", "seal_time", "sn")] + [
        (k, c.c_uint32) for k in ("summary", "flags", "preallocate", "phase", "health")] + [
        ("readable_end", c.c_uint64), ("seal_revision", c.c_uint64), ("final_size", c.c_uint64),
        ("target_seal_time", c.c_uint64), ("uid", c.c_uint64), ("reasons", c.c_uint32), ("range_count", c.c_uint32),
        ("ranges", c.c_uint64 * 16), ("writer_epoch", c.c_uint64), ("freeze_operation_id", c.c_uint64)]


def observe(library, node, chunk):
    with client(library, node.port) as (lib, handle):
        info = ChunkInfo(size=c.sizeof(ChunkInfo), version=6)
        lib.kytestore_chunk_get_info.argtypes = [c.c_void_p, c.c_uint64, c.POINTER(ChunkInfo), c.c_void_p]
        error = c.create_string_buffer(256)
        code = lib.kytestore_chunk_get_info(handle, chunk, c.byref(info), error)
        aio.require(code == 0, f"public GetInfo: {code} {error.value}")
        return dict(eof=info.eof, phase=info.phase, health=info.health, readable_end=info.readable_end, sn=info.sn)


def command(probe, node, chunk, name, first, second, *decision):
    args = [probe, "--case", "replica_control", node.port, chunk, name, first, second, *decision]
    run = subprocess.run(list(map(str, args)), capture_output=True, text=True, check=True, timeout=15)
    match = re.search(r"CONTROL (\d+) (\d+)", run.stdout)
    aio.require(match, f"missing {name} receipt: {run.stdout}")
    return tuple(map(int, match.groups()))


def run(build, root):
    probe = aio.replica_probe(build)
    binary, library = build / "kytestore_chunkserver", build / "libkytestore_client.so"
    source = aio.AioServer(root/"source", binary, 71)
    target = aio.AioServer(root/"target", binary, 72)
    target.cpu = sorted(os.sched_getaffinity(0))[1]
    plan = root/"topology"
    plan.touch()
    options = ["--scrub-interval-us=0", "--request-timeout-us=3000000", "--chunk-meta-checkpoint-interval-us=50000"]
    length, revision = 4*PAGE+39, 23
    data = hashlib.shake_256(b"sealed lifecycle oracle").digest(length)
    observations = {}

    def start(site=None):
        target.command_prefix = [str(probe), "--case", "replica_target", site] if site else []
        target.start(extra=[*options, f"--mock-repair-topology={plan}"])

    def contents(node, chunk):
        with client(library, node.port) as session:
            verify(session, chunk, data[:PAGE])
            verify(session, chunk, data[2*PAGE:], 2*PAGE)
        aio.require(node.call(3, chunk, PAGE, 1)[0] == 22, "discard was returned as verified user content")

    def selected(node, chunk):
        return int.from_bytes(node.ok(INTERNAL|12, chunk)[:8], "big")

    try:
        source.start(extra=options)
        for chunk in (31, 32, 33):
            source.ok(1, chunk, length)
            with client(library, source.port) as session:
                append(session, chunk, source.unique_id(chunk), data)
            uid = source.unique_id(chunk)
            before = observe(library, source, chunk)
            aio.require(command(probe, source, chunk, "seal", length, 0, revision, uid ^ 1) == (4, (1 << 64)-1),
                        "seal accepted an incorrect instance")
            aio.require(observe(library, source, chunk) == before, "stale decision changed metadata")
            aio.require(command(probe, source, chunk, "seal", length, 0, revision, uid) == (0, length), "seal failed")
            source.ok(6, chunk, PAGE, PAGE, unique_id=uid)
            sealed = observe(library, source, chunk)
            aio.require(command(probe, source, chunk, "seal", length, 0, revision, uid) == (0, length) and
                        sealed == observe(library, source, chunk), "idempotent seal changed the directory")
            aio.require(command(probe, source, chunk, "seal", length+1, 0, revision, uid) == (4, length),
                        "conflicting seal decision lost the observed EOF")
        plan.write_text("".join(f"{i} {length} {length} sealed 0 replica - 127.0.0.1 {source.port} {i} - {revision} 1+1 {source.node_id} {source.disk_id}\n"
                                for i in (31, 32, 33)))
        for chunk, site in [(31, None), (32, "repair.before_replace_pause"), (33, "repair.after_replace_pause")]:
            start(site)
            if site:
                with concurrent.futures.ThreadPoolExecutor(1) as pool:
                    job = pool.submit(control, probe, target, chunk, 2)
                    target.wait_hit(site, timeout=15)
                    aio.require(target.call(7, chunk)[0] == 8 and target.call(3, chunk, 0, 1)[0] == 8,
                                "partial install visible")
                    target.stop(crash=True)
                    lost = job.result()
                    aio.require(lost["code"] == 12, f"lost install receipt {lost}")
                start()
            if not site or "before" in site:
                aio.require(target.call(7, chunk)[0] == 2, "uncommitted install visible after restart")
                until = time.monotonic()+8
                while True:
                    result = control(probe, target, chunk, 2)
                    if result["code"] == 0:
                        break
                    aio.require(result["code"] == 8 and time.monotonic()<until, str(result))
                    time.sleep(.02)
                aio.require(result["verified"] == length and result["published"], str(result))
            state = observe(library, target, chunk)
            uid = selected(target, chunk)
            aio.require((state["phase"], state["health"], state["eof"], state["readable_end"]) == (1, 0, length, length)
                        and uid != selected(source, chunk), "incorrect installed descriptor")
            contents(target, chunk)
            aio.require(control(probe, target, chunk, 2)["code"] == 3, "duplicate install replaced a live replica")
            until = time.monotonic()+5
            while target.checkpoint_head()[0] < state["sn"]:
                aio.require(time.monotonic()<until, "published instance missing from checkpoint")
                time.sleep(.02)
            target.stop(crash=True)
            start()
            aio.require(selected(target, chunk)==uid and observe(library, target, chunk)==state, "checkpoint selected a different instance")
            contents(target, chunk)
            if not site:
                aio.require(command(probe, target, chunk, "quarantine", revision+1, state["sn"])[0]==4, "stale quarantine accepted")
                aio.require(command(probe, target, chunk, "quarantine", revision, state["sn"])[0]==0, "quarantine failed")
                target.stop(crash=True)
                start()
                isolated = observe(library, target, chunk)
                aio.require((isolated["phase"], isolated["health"], isolated["eof"], isolated["readable_end"])==(1, 2, length, 0)
                            and target.call(3, chunk, 0, 1)[0]==20, "quarantine failed to survive restart")
                fixed = control(probe, target, chunk, 1)
                aio.require(fixed["published"] and fixed["uid"]!=uid, str(fixed))
                contents(target, chunk)
                aio.require(command(probe, target, chunk, "quarantine", revision, state["sn"])[0]==4, "stale observation isolated replacement")
                for op, offset, size in ((5, 0, 0), (6, 0, PAGE)):
                    aio.require(target.call(op, chunk, offset, size, unique_id=uid)[0]==4, "old instance mutated replacement")
                    aio.require(target.call(op, chunk, offset, size, unique_id=0)[0]==1, "zero UID accepted")
                contents(target, chunk)
                target.ok(5, chunk, unique_id=fixed["uid"])
                target.wait_reclaimed(chunk, timeout=9)
                target.ok(1, chunk, length)
                fresh = observe(library, target, chunk)
                aio.require((fresh["phase"],fresh["health"],fresh["eof"])==(0,0,0) and selected(target,chunk)!=fixed["uid"],
                            "ID reuse adopted previous data")
                with client(library, target.port) as session:
                    append(session, chunk, target.unique_id(chunk), data)
                target.finalize(chunk, length, revision, 0)
                for op, offset, size in ((5, 0, 0), (6, 0, PAGE)):
                    aio.require(target.call(op, chunk, offset, size, unique_id=fixed["uid"])[0]==4, "old instance mutated recreated chunk")
                with client(library, target.port) as session:
                    verify(session, chunk, data)
            target.stop()
            observations[site or "normal"] = dict(uid=uid, state=state, verified_data_bytes=length-PAGE,
                                                   discarded_pages=1, source_sha256=hashlib.sha256(data).hexdigest())
        return observations
    finally:
        for node in (target, source):
            node.stop()
            if node.process is None:
                shutil.rmtree(node.image_directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("build-dir", "data-dir", "output"):
        parser.add_argument("--"+name, type=Path, required=True)
    args = parser.parse_args()
    aio.IMAGE_ROOT = str(args.data_dir.resolve())
    root = Path(tempfile.mkdtemp(prefix="replica-lifecycle.", dir=aio.IMAGE_ROOT))
    result = run(args.build_dir.resolve(), root)
    args.output.write_text(json.dumps(dict(cases=result, artifacts=str(root)), indent=2)+"\n")
    print("PASS seal targets, ordinary reads, install crash boundaries, checkpoint, quarantine, replacement, deletion and ID reuse")


if __name__ == "__main__":
    main()
