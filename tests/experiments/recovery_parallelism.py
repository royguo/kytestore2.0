#!/usr/bin/env python3
"""Measure owner-side startup scan time on the same private SPDK AIO image at several IO depths."""
import argparse
import hashlib
import json
import mmap
from pathlib import Path
import re
import statistics
import struct
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
import aio


def measure(binary, workspace):
    chunks, pages, hint_pages = 32, 96, 8
    node = aio.AioServer(workspace / "node", binary, 1911, image_bytes=128 << 20)
    records = []
    data = {i: aio.pattern(1911, i, pages * aio.PAYLOAD + i) for i in range(1, chunks + 1)}
    try:
        node.start(extra=["--chunk-meta-checkpoint-interval-us=100000"])
        hint = hint_pages * aio.PAYLOAD
        for i, content in data.items():
            node.ok(1, i, 1 << 20, i % 2)
            node.ok(2, i, 0, hint, content[:hint])
        node.ok(1, chunks + 1, aio.PAYLOAD)
        deadline = time.monotonic() + 8
        while node.checkpoint_head()[0] != chunks + 1:
            aio.require(time.monotonic() < deadline, "no matching checkpoint")
            time.sleep(.02)
        with (node.meta / f"chunk_meta_checkpoint.{node.checkpoint_head()[1]}").open("rb") as f:
            with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as snapshot:
                for n in range(chunks):
                    _, length = struct.unpack_from("<QQ", snapshot, 64 + n * 64)
                    aio.require(length == hint, "wrong checkpoint EOF")
        for i, content in data.items():
            node.ok(2, i, hint, len(content)-hint, content[hint:])
        node.stop(crash=True)
        # Rotate the depths across rounds to spread out host and device warmup.
        for depths in ((1, 8, 32), (8, 32, 1), (32, 1, 8)):
            for depth in depths:
                node.start(extra=[f"--io-depth={depth}"])
                log = node.logs[-1].read_text()
                line = next(line for line in log.splitlines() if "recovery candidates=" in line)
                counters = {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", line)}
                aio.require(counters["peak_concurrency"] == depth and not counters["damaged"], line)
                records.append(dict(io_depth=depth, scan_us=counters["scan_us"], pages=counters["pages"],
                                    peak=counters["peak_concurrency"]))
                for i, content in data.items():
                    aio.require(node.info(i)[0] == len(content), "wrong recovered EOF")
                    aio.require(node.ok(3, i, hint-8, 32) == content[hint-8:hint+24], "wrong checkpoint boundary")
                    aio.require(node.ok(3, i, len(content)-64, 64) == content[-64:], "wrong tail")
                node.stop(crash=True)
    finally:
        if node.process is not None:
            node.stop(crash=True)
    return dict(backend="spdk-aio", direct_io=True, chunks=chunks, thick_chunks=chunks//2, thin_chunks=chunks//2,
                checkpoint_eof=hint, payload_pages_per_chunk=pages, batch_pages=64,
                binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(), samples=records,
                median_scan_us={str(d): statistics.median(r["scan_us"] for r in records if r["io_depth"] == d)
                                for d in (1, 8, 32)})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(dir=args.data_dir, prefix="recovery-parallel-") as scratch:
        root = Path(scratch)
        aio.IMAGE_ROOT = root
        print(json.dumps(measure(args.binary.resolve(strict=True), root), indent=2))
