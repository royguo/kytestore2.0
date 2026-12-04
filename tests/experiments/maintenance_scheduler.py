#!/usr/bin/env python3
"""Compare two real ChunkServer hosts on private SPDK AIO images, with lifecycle churn."""
import argparse
import concurrent.futures
import ctypes as c
import json
import os
import re
from pathlib import Path
import shutil
import statistics
import struct
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
import aio
from crash import seal_fields


class ClientOptions(c.Structure):
    _fields_ = [("size", c.c_uint32), ("abi", c.c_uint32), ("host", c.c_char_p),
                ("port", c.c_uint16), ("reserved", c.c_uint16), ("requests", c.c_uint32),
                ("timeout", c.c_uint64), ("bytes", c.c_uint64)]


def open_client(library, port):
    lib = c.CDLL(str(library))
    options = ClientOptions()
    lib.kytestore_client_options_init(c.byref(options))
    options.port = port
    client = c.c_void_p()
    error = c.create_string_buffer(256)
    if lib.kytestore_client_open(c.byref(options), c.byref(client), error):
        raise RuntimeError(error.value)
    args = [c.c_void_p, c.c_uint64, c.c_uint64, c.c_void_p, c.c_uint64]
    lib.kytestore_chunk_append.argtypes = [c.c_void_p,c.c_uint64,c.c_uint64,c.c_uint64,c.c_void_p,c.c_uint64,c.c_void_p]
    lib.kytestore_chunk_read_into.argtypes = [*args, c.POINTER(c.c_uint64), c.c_void_p]
    lib.kytestore_client_close.argtypes = [c.c_void_p]
    return lib, client


def checkpoint_chunk_journal_sn(metrics):
    value = re.search(r'^kytestore_chunkserver_chunk_meta_checkpoint_base_chunk_journal_sn\{[^\n]*\} (\d+)$', metrics, re.M)
    aio.require(value, "checkpoint chunk_journal_sn metric missing")
    return int(value[1])


def measurement_image_bytes(seconds):
    # Leave room for sequential Appends throughout the timed run and for lifecycle churn.
    return (64 + 128 * seconds) << 20


def measure(node, library, seconds, client_cpus, periodic_chunk_meta_checkpoint, lifecycle_churn=True):
    data_bytes = 4 * aio.PAYLOAD
    chunks = (1, 2) if lifecycle_churn else (1,)
    capacity = (node.image.stat().st_size - (32 << 20)) // len(chunks) // aio.PAGE * aio.PAYLOAD
    for chunk in chunks:
        node.ok(1, chunk, capacity)
    if periodic_chunk_meta_checkpoint and not lifecycle_churn:
        deadline = time.monotonic() + 5
        while checkpoint_chunk_journal_sn(node.metrics(after=time.time())) != len(chunks):
            aio.require(time.monotonic() < deadline, "initial chunk_meta_checkpoint never published")
            time.sleep(.01)
    os.sched_setaffinity(0, client_cpus)
    lib, client = open_client(library, node.port)
    gate = threading.Barrier(len(chunks) + 1)
    start = time.monotonic()
    cutoff = start + seconds

    def data(chunk):
        uid = node.unique_id(chunk)
        samples = {"read": [], "append": []}
        count, error = c.c_uint64(), c.create_string_buffer(256)
        dst = c.create_string_buffer(data_bytes)
        values = [bytes([2 * chunk + i]) * data_bytes for i in (0, 1)]
        offset = 0
        gate.wait()
        while time.monotonic() < cutoff:
            value = values[len(samples["read"]) % 2]
            at = time.perf_counter_ns()
            if lib.kytestore_chunk_append(client, chunk, uid, offset, value, data_bytes, error):
                raise RuntimeError(error.value)
            samples["append"].append((time.perf_counter_ns() - at) / 1000)
            at = time.perf_counter_ns()
            if lib.kytestore_chunk_read_into(client, chunk, offset, dst, data_bytes, c.byref(count), error):
                raise RuntimeError(error.value)
            samples["read"].append((time.perf_counter_ns() - at) / 1000)
            aio.require(count.value == data_bytes and dst.raw == value, "read differs from last acknowledged Append")
            offset += data_bytes
        return samples

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(chunks)) as workers:
            futures = [workers.submit(data, chunk) for chunk in chunks]
            gate.wait()
            created = 0
            lifecycle = {"create": [], "seal": [], "delete": []}
            slowest = {}
            while lifecycle_churn and time.monotonic() < cutoff:
                chunk = 100 + created
                for name in lifecycle:
                    at = time.perf_counter_ns()
                    if name == "create":
                        node.ok(1, chunk, aio.PAYLOAD)
                    elif name == "seal":
                        decision = seal_fields(1, 1, node.uids[chunk])
                        node.ok(15, chunk, 0, len(decision), decision)
                    else:
                        node.ok(5, chunk, unique_id=node.uids[chunk])
                    latency = (time.perf_counter_ns() - at) / 1000
                    lifecycle[name].append(latency)
                    if name not in slowest or latency > slowest[name]["us"]:
                        slowest[name] = {"elapsed_s": round(time.monotonic() - start, 3), "us": round(latency, 1)}
                created += 1
                time.sleep(.2)
            results = [f.result() for f in futures]
    finally:
        lib.kytestore_client_close(client)
    metrics = node.metrics(after=time.time())
    chunk_journal_sn = checkpoint_chunk_journal_sn(metrics)
    if periodic_chunk_meta_checkpoint:
        aio.require(chunk_journal_sn >= len(chunks) + 3 * max(0, created - 1), "chunk_meta_checkpoint did not cover lifecycle churn")
    else:
        aio.require(chunk_journal_sn == 0, "unexpected journal rotation in the chunk_meta_checkpoint-disabled control")
    row = {"creates": created, "anchored_chunk_journal_sn": chunk_journal_sn, "slowest_lifecycle": slowest}
    for metric in ("chunk_meta_checkpoint_periodic_total", "chunk_meta_checkpoint_forced_total",
                   "chunk_meta_checkpoint_barrier_hold_seconds", "chunk_meta_checkpoint_barrier_wait_seconds",
                   "chunk_meta_checkpoint_snapshot_seconds", "chunk_meta_checkpoint_overlapping_appends_total",
                   "journal_segment_rotations_total", "chunk_meta_checkpoint_contended_append_max_seconds"):
        match = re.search(rf'^kytestore_chunkserver_{metric}\{{[^\n]*\}} (\S+)$', metrics, re.M)
        if match:
            row[metric] = float(match[1])
    for name, values in lifecycle.items():
        if not values:
            continue
        ordered = sorted(values)
        row[name] = {"n": len(ordered), "p50_us": round(statistics.median(ordered), 1),
                     "p99_us": round(ordered[int(.99 * len(ordered))], 1)}
    for queue in ("io_wait", "io_pending"):
        match = re.search(rf'^kytestore_chunkserver_queue_peak\{{[^\n]*queue="{queue}"[^\n]*\}} ([0-9]+)$', metrics, re.M)
        row[queue + "_peak"] = int(match[1])
    match = re.search(r'^kytestore_chunkserver_sampled_poll_gap_max_seconds\{[^\n]*\} ([^\n]+)$', metrics, re.M)
    row["sampled_poll_gap_max_us"] = round(float(match[1]) * 1000000, 1)
    operations = 0
    for op in ("read", "append"):
        times = sorted(t for result in results for t in result[op])
        row[op] = {"n": len(times), "mean_us": round(statistics.fmean(times), 1), "p50_us": round(statistics.median(times), 1),
                   "p99_us": round(times[int(.99 * len(times))], 1)}
        operations += len(times)
    row["ops_per_s"] = round(operations / seconds, 1)
    return row


def measure_creates(node, count, host_cpus, client_cpus):
    options = ["--chunk-meta-checkpoint-interval-us=0", "--journal-segment-records=32",
               "--chunk-meta-checkpoint-batch-records=16", "--io-depth=8", "--max-open-handles=16",
               "--fiber-stack-kib=256", "--max-connections=36", "--request-timeout-us=8000000"]
    node.start(extra=options)
    os.sched_setaffinity(0, client_cpus)
    seconds, retries = node.create_many(count, 32)
    deadline = time.monotonic() + 8
    while True:
        cutoff = checkpoint_chunk_journal_sn(node.metrics(after=time.time()))
        if cutoff >= count - 32:
            break
        aio.require(time.monotonic() < deadline, "full segments failed to trigger checkpoint")
    samples = (1, count // 2, count)
    for chunk in samples:
        node.ok(2, chunk, 0, 8, struct.pack("!Q", chunk))
    node.stop(crash=True)
    os.sched_setaffinity(0, host_cpus)
    node.start(extra=options)
    os.sched_setaffinity(0, client_cpus)
    chunk_journal_sns = set()
    with node.connect() as stream:
        for chunk in range(1, count + 1):
            length, capacity, state, _, chunk_journal_sn, _, thick = aio.decode_info(node.ok(7, chunk, stream=stream))[:7]
            aio.require((length, capacity, state, thick) == (8 if chunk in samples else 0, aio.PAYLOAD, 0, 0),
                        f"incorrect reopened chunk {chunk}")
            chunk_journal_sns.add(chunk_journal_sn)
        for chunk in samples:
            aio.require(node.ok(3, chunk, 0, 8, stream=stream) == struct.pack("!Q", chunk), "data mismatch")
    aio.require(chunk_journal_sns == set(range(1, count + 1)), "lost or duplicate create chunk_journal_sn")
    return dict(creates=count, create_seconds=seconds, creates_per_s=count / seconds, busy_retries=retries,
                anchored_chunk_journal_sn=cutoff, verified_after_restart=len(chunk_journal_sns), verified_payloads=len(samples))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "current", "client-lib", "output", "data-dir"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--client-cpus", type=int, nargs="+", required=True)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--seconds", type=int, default=8)
    parser.add_argument("--create-count", type=int, default=0,
                        help="exercise 32 concurrent clients, 32-record segments and restart on real AIO Blobs")
    parser.add_argument("--no-periodic-chunk-meta-checkpoint", action="store_true",
                        help="run the same mixed workload without periodic chunk_meta_checkpoint or post-rotation pruning")
    args = parser.parse_args()
    host_cpus = os.sched_getaffinity(0)
    if (args.seconds < 6 or args.rounds < 1 or host_cpus.intersection(args.client_cpus) or
            (args.create_count and args.create_count < 64)):
        parser.error("use >=6 seconds and distinct client and host CPU sets")
    args.output.mkdir(parents=True)
    aio.IMAGE_ROOT = args.data_dir
    with (args.output / "trials.jsonl").open("x") as records:
        for n in range(args.rounds):
            order = ("baseline", "current") if n % 2 == 0 else ("current", "baseline")
            for variant in order:
                os.sched_setaffinity(0, host_cpus)
                image_bytes = (args.create_count + 16) << 20 if args.create_count else measurement_image_bytes(args.seconds)
                node = aio.AioServer(args.output / f"{n}-{variant}", getattr(args, variant).resolve(), n, image_bytes)
                try:
                    if args.create_count:
                        row = measure_creates(node, args.create_count, host_cpus, args.client_cpus)
                    else:
                        chunk_meta_checkpoint_us = 0 if args.no_periodic_chunk_meta_checkpoint else 100000
                        node.start(extra=[f"--chunk-meta-checkpoint-interval-us={chunk_meta_checkpoint_us}", "--chunk-meta-checkpoint-batch-records=16",
                                          "--request-timeout-us=5000000"])
                        row = measure(node, args.client_lib.resolve(), args.seconds, args.client_cpus, chunk_meta_checkpoint_us > 0)
                        row["chunk_meta_checkpoint_interval_us"] = chunk_meta_checkpoint_us
                    node.stop()
                finally:
                    if node.process is not None:
                        node.stop(crash=True)
                shutil.rmtree(node.image_directory)
                row.update(round=n + 1, variant=variant)
                print(json.dumps(row), file=records, flush=True)
                print(json.dumps(row), flush=True)


if __name__ == "__main__":
    main()
