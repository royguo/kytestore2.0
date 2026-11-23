#!/usr/bin/env python3
"""Compare first and subsequent Append on spdk blobs, then verify recovery."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import statistics
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
import aio

WRITE_BYTES = 4096
APPENDS = 8


def latency(samples):
    ordered = sorted(samples)
    return dict(n=len(ordered), mean_us=round(statistics.mean(ordered), 2),
                p50_us=round(statistics.median(ordered), 2), p95_us=round(ordered[math.ceil(.95*len(ordered))-1], 2))


def contents(chunk, step):
    return aio.pattern(124, chunk * APPENDS + step, WRITE_BYTES)


def run_trial(binary, root, capacity, objects, thick, host_cpus, client_cpus):
    os.sched_setaffinity(0, host_cpus)
    pages = (capacity + aio.PAYLOAD - 1) // aio.PAYLOAD + 1
    clusters = (pages * aio.PAGE + (1 << 20) - 1) >> 20
    node = aio.AioServer(root, binary, 124, (2 * objects * clusters + 16) << 20)
    options = ["--chunk-meta-checkpoint-interval-us=60000000", "--metrics-interval-seconds=30",
               "--metrics-sample-every=0", "--request-timeout-us=5000000", f"--max-open-handles={2*objects}"]
    success = False
    try:
        node.start(extra=options)
        os.sched_setaffinity(0, client_cpus)
        first, later = [], []
        with node.connect() as stream:
            for chunk in range(1, 2*objects+1):
                node.ok(1, chunk, capacity, int(thick), stream=stream)
            for chunk in range(1, objects+1):
                for step in range(APPENDS):
                    wire = node.append_frame(chunk, step * WRITE_BYTES, WRITE_BYTES, contents(chunk, step))
                    start = time.perf_counter_ns()
                    stream.sendall(wire)
                    code, detail = aio.response(stream)
                    elapsed_us = (time.perf_counter_ns() - start) / 1000
                    aio.require(code == 0, f"Append failed with {code}: {detail!r}")
                    (first if step == 0 else later).append(elapsed_us)
        aio.require(node.checkpoint_head() == (0, 0), "checkpoint changed the restart fixture")
        node.stop(crash=True)
        os.sched_setaffinity(0, host_cpus)
        start = time.perf_counter()
        node.start(extra=options)
        ready_ms = (time.perf_counter() - start) * 1000
        os.sched_setaffinity(0, client_cpus)
        recovery = re.search(r'recovery candidates=(\d+) pages=(\d+) damaged=(\d+) empty_fast_paths=(\d+)',
                             node.logs[-1].read_text())
        aio.require(recovery is not None, "missing recovery summary")
        candidates, pages, damaged, fast = map(int, recovery.groups())
        aio.require(candidates == 2*objects and damaged == 0, "incomplete recovery")
        with node.connect() as stream:
            for chunk in range(1, 2*objects+1):
                expected = b"".join(contents(chunk, step) for step in range(APPENDS)) if chunk <= objects else b""
                length, observed_capacity, state, _, chunk_journal_sn, _, preallocate = aio.decode_info(node.ok(7, chunk, stream=stream))[:7]
                aio.require((length, observed_capacity, state, chunk_journal_sn, preallocate) == (len(expected), capacity, 0, chunk, int(thick)),
                            f"recovered metadata differs for chunk {chunk}")
                if expected:
                    aio.require(node.ok(3, chunk, 0, length, stream=stream) == expected,
                                f"recovered bytes differ for chunk {chunk}")
            # An empty replacement has the same Chunk ID as the old CRC-valid data.
            node.ok(5, 1, stream=stream, unique_id=node.unique_id(1))
            node.ok(1, 1, capacity, int(thick), stream=stream)
            # A rejected Append past EOF leaves an empty replica ready for offset zero.
            empty_id = 2 * objects
            payload = contents(empty_id, 0)
            aio.require(node.call(2, empty_id, 2*aio.PAYLOAD+17, len(payload), payload, stream=stream)[0] == 16,
                        "Append past EOF must return OffsetMismatch")
            node.ok(2, empty_id, 0, len(payload), payload, stream=stream)
        node.stop(crash=True)
        os.sched_setaffinity(0, host_cpus)
        node.start(extra=options)
        os.sched_setaffinity(0, client_cpus)
        length, observed_capacity, state, _, chunk_journal_sn, _, preallocate = aio.decode_info(node.ok(7, 1))[:7]
        aio.require((length, observed_capacity, state, preallocate) == (0, capacity, 0, int(thick))
                    and chunk_journal_sn > 2*objects, "replacement did not recover as a new, empty object")
        aio.require(node.call(3, 1, 0, 1)[0] == 17, "read of an empty replacement must return ReadPastEnd")
        length, _, state, _, chunk_journal_sn, _, _ = aio.decode_info(node.ok(7, empty_id))[:7]
        aio.require((length, state, chunk_journal_sn) == (len(payload), 0, empty_id)
                    and node.ok(3, empty_id, 0, length) == payload, "first Append after the rejected gap did not recover")
        node.stop()
        success = True
        return dict(first=latency(first), subsequent=latency(later), ready_ms=round(ready_ms, 1),
                    recovery_pages=pages, empty_fast_paths=fast, verified_objects=candidates,
                    verified_bytes=objects*APPENDS*WRITE_BYTES, verified_empty_recreation=True,
                    verified_append_after_offset_mismatch=True)
    finally:
        if node.process is not None:
            node.stop(crash=True)
        if success:
            shutil.rmtree(node.image_directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("control", "scan", "output", "data-dir"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--client-cpus", type=int, nargs="+", required=True)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--objects", type=int, default=96, help="objects per written/empty cohort")
    parser.add_argument("--capacity", type=int, default=64 << 10, help="logical capacity in user bytes per object")
    args = parser.parse_args()
    host_cpus = os.sched_getaffinity(0)
    if args.rounds < 1 or not 1 <= args.objects <= 32768 or host_cpus.intersection(args.client_cpus):
        parser.error("use positive rounds, 1..32768 objects and distinct host/client CPU sets")
    if args.capacity < WRITE_BYTES * APPENDS:
        parser.error("capacity must accommodate all eight appends")
    aio.IMAGE_ROOT = args.data_dir.resolve(strict=True)
    args.output.mkdir(parents=True, exist_ok=False)
    binaries = {"control": args.control.resolve(strict=True), "scan": args.scan.resolve(strict=True)}
    rows = []
    with (args.output / "trials.jsonl").open("x") as records:
        for n in range(args.rounds):
            for thick in ((False, True) if n % 2 == 0 else (True, False)):
                order = ("control", "scan") if (n + thick) % 2 == 0 else ("scan", "control")
                for policy in order:
                    name = f"{n+1}-{policy}-{'thick' if thick else 'thin'}"
                    row = run_trial(binaries[policy], args.output / name, args.capacity, args.objects,
                                    thick, host_cpus, args.client_cpus)
                    expected_fast_paths = args.objects if not thick or policy == "control" else 0
                    aio.require(row["empty_fast_paths"] == expected_fast_paths, f"{name}: unexpected recovery policy")
                    row.update(round=n+1, policy=policy, preallocate=thick)
                    rows.append(row)
                    print(json.dumps(row), file=records, flush=True)
    summary = dict(rounds=args.rounds, written_objects_per_trial=args.objects, empty_objects_per_trial=args.objects,
                   capacity=args.capacity, user_bytes_per_append=WRITE_BYTES, appends_per_written_object=APPENDS,
                   host_cpus=sorted(host_cpus), client_cpus=args.client_cpus, backend="SPDK AIO, local TCP, QD1",
                   binary_sha256={k: hashlib.sha256(p.read_bytes()).hexdigest() for k,p in binaries.items()},
                   trials=rows)
    (args.output / "results.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()
