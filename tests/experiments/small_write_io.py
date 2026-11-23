#!/usr/bin/env python3
"""Count spdk blob submissions and Linux AIO image operations for one logical write."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import signal
import subprocess
import time
from typing import NamedTuple

from chunk_meta_checkpoint import aio, metric


class Case(NamedTuple):
    name: str
    initial_length: int
    size: int
    capacity: int = 4 << 20
    preallocate: bool = True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("server", "data-dir", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--first-appends", action="store_true", help="trace first and second writes to small spdk blobs")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    aio.IMAGE_ROOT = args.data_dir.resolve()
    node = aio.AioServer(args.output / "host", args.server.resolve(), 4096)
    p = aio.PAYLOAD
    cases = [
        Case("page_payload", 6*p, p),
        Case("append_page_boundary", p, 4096),
        Case("append_cached_tail", 4096, 4096),
        Case("append_last_payload_byte", 2*p-1, 4096),
        Case("append_cluster_boundary", 255*p, 4096),
        Case("first_append", 0, 4096),
    ]
    if args.first_appends:
        cases = [Case(f"{stage}_{kind}", length, 4096, 64 << 10, thick)
                 for kind, thick in (("thick", True), ("thin", False))
                 for stage, length in (("first", 0), ("second", 4096))]
    rows, tracer = [], None
    try:
        node.start(extra=["--metrics-sample-every=1", "--request-timeout-us=5000000"])
        for chunk, case in enumerate(cases, 1):
            node.ok(1, chunk, case.capacity, int(case.preallocate))
            if case.initial_length:
                node.ok(2, chunk, 0, case.initial_length, b"a" * case.initial_length)
        trace = args.output / "submits.log"
        with (args.output / "strace.log").open("w") as stderr:
            tracer = subprocess.Popen(["strace", "-f", "-yy", "-v", "-s", "0", "-ttt", "-e",
                                       "trace=io_submit,fsync,fdatasync", "-o", str(trace),
                                       "-p", str(node.process.pid)], stderr=stderr)
        deadline = time.monotonic() + 4
        while not int(re.search(r"TracerPid:\s+(\d+)", Path(f"/proc/{node.process.pid}/status").read_text())[1]):
            aio.require(tracer.poll() is None and time.monotonic() < deadline, "strace could not attach")
            time.sleep(.01)
        before = node.metrics(after=time.time())
        journal = node.meta / "chunk_op_journal"
        journal_size = journal.stat().st_size
        for chunk, (name, length, size, capacity, preallocate) in enumerate(cases, 1):
            body = bytes([chunk]) * size
            start = time.time_ns()
            code, message = node.call(2, chunk, length, size, body)
            finish = time.time_ns()
            aio.require(code == 0, f"{name}: {code} {message!r}")
            after = node.metrics(after=time.time())
            labels = dict(operation="append", stage="backend_io")
            count = int(metric(after, "stage_duration_seconds_count", **labels) -
                        metric(before, "stage_duration_seconds_count", **labels))
            counters = {key: int(metric(after, key + "_total", operation="append") -
                                 metric(before, key + "_total", operation="append"))
                        for key in ("read_bytes", "write_bytes", "tail_hits", "tail_misses",
                                    "page_copy_bytes", "tail_cache_fill_bytes")}
            aio.require(journal.stat().st_size == journal_size, "data write appended a lifecycle record")
            expected = b"a" * length + body
            aio.require(node.ok(3, chunk, 0, len(expected)) == expected, f"{name}: readback mismatch")
            rows.append(dict(case=name, op="append", offset=length, capacity=capacity, preallocate=preallocate,
                             user_bytes=size, prefix_length=length,
                             backend_data_submissions=count, started_ns=start, finished_ns=finish, **counters))
            before = after
        tracer.send_signal(signal.SIGINT)
        tracer.wait(timeout=5)
        tracer = None
        lines = trace.read_text().splitlines()
        for row in rows:
            operations = []
            for line in lines:
                stamp = re.search(r'\b(\d{10}\.\d+)\s+', line)
                if not stamp or not row['started_ns'] <= round(float(stamp[1])*1e9) <= row['finished_ns']:
                    continue
                if str(node.image) not in line:
                    continue
                for opcode, args_text in re.findall(r'aio_lio_opcode=IOCB_CMD_(\w+)(.*?)(?=,?\s*\{aio_data=|\}\])', line):
                    lengths = re.findall(r'iov_len=(\d+)', args_text)
                    size = sum(map(int, lengths))
                    if not lengths and (nbytes := re.search(r'aio_nbytes=(\d+)', args_text)):
                        size = int(nbytes[1])
                    operations.append(dict(op=opcode.lower(), bytes=size))
                if re.search(r'\b(fsync|fdatasync)\(', line):
                    operations.append(dict(op=re.search(r'\b(fsync|fdatasync)\(', line)[1], bytes=0))
            aio.require(operations, "no AIO image requests decoded for " + row["case"])
            row["aio_image_operations"] = operations
        evidence = dict(server_sha256=hashlib.sha256(args.server.read_bytes()).hexdigest(), backend="SPDK AIO",
                        batch_pages=64, physical_page=4096, user_payload_per_page=p, cluster_bytes=1 << 20,
                        journal_bytes_before_and_after=journal_size,
                        method="strace of image io_submit/fsync/fdatasync between single RPC send and ACK, sample_every=1, exact full-chunk readback per case", rows=rows)
        (args.output / "results.json").write_text(json.dumps(evidence, indent=2) + "\n")
    finally:
        if tracer is not None and tracer.poll() is None:
            tracer.send_signal(signal.SIGINT)
            tracer.wait(timeout=5)
        if node.process is not None:
            node.stop()
        if (args.output / "results.json").exists():
            shutil.rmtree(node.image_directory)


if __name__ == "__main__":
    main()
