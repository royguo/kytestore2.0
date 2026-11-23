#!/usr/bin/env python3
"""Exercise positional Blob writes on fresh AIO images, then reopen them through ChunkServer."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
from aio import AioServer, PAYLOAD, require
import aio


# Expected logical edits and physical IO counts, independent of the probe's page layout code.
# Each tuple is (offset, length, byte, pages written, old pages read, write batches).
RANGE_CASES = {
    "aligned": ((4096, 8192, b"X", 3, 3, 1), (8192, 13, b"Y", 1, 1, 1), (16384, 13, b"Z", 1, 1, 1)),
    "byte-offset": (
        (PAYLOAD-1, 2, b"y", 2, 2, 1), (23, 1, b"x", 1, 1, 1), (2*PAYLOAD, PAYLOAD, b"F", 1, 1, 1),
        (4*PAYLOAD+13, 5, b"t", 1, 1, 1), (4*PAYLOAD+75, 5, b"s", 1, 1, 1), (4*PAYLOAD+80, 2*PAYLOAD+9, b"a", 3, 1, 1),
        (600001, 1, b"g", 141, 1, 4), (900003, 0, b"", 0, 0, 0),
    ),
}


def check_bad_boundary(node, probe, disk_id, data):
    snapshots = []

    def corrupt(image):
        for start in (0, PAYLOAD):
            pos = node.locate(image, data[start:start + PAYLOAD])
            snapshots.append((pos, bytes(image[pos:pos + aio.PAGE])))
        image[snapshots[1][0]] ^= 1  # CRC of the second boundary page of the write crossing the first page boundary.

    def restore(image):
        image[snapshots[1][0]] ^= 1
        require(all(image[pos:pos + aio.PAGE] == original for pos, original in snapshots),
                "one of the boundary pages changed after the failed checksum")

    node.mutate(corrupt)
    try:
        rejected = subprocess.run([str(probe), str(node.image), disk_id, "byte-offset"],
                                  capture_output=True, text=True, timeout=10)
        require(rejected.returncode == 1 and "page CRC32C or logical address mismatch: page=1" in rejected.stderr,
                f"wrong damaged-boundary result: {rejected.returncode} {rejected.stderr[-1000:]}")
    finally:
        node.mutate(restore)


def run(probe, server, root, mode, seed):
    node = AioServer(root / f"{mode}-{seed}", server, seed)
    options = ["--spdk-chunk-mib=1"]
    data = b"".join(bytes([65 + i]) * PAYLOAD for i in range(4)) + b"E" * 77
    try:
        node.start(extra=options)
        node.put(73, data)
        before = node.info(73)
        disk_id = re.search(r"disk_id=(\S+) \(Append", node.logs[-1].read_text())[1]
        node.stop()
        journal = node.meta / "chunk_op_journal"
        journal_hash = hashlib.sha256(journal.read_bytes()).hexdigest()
        page_io = []

        def invoke(action):
            result = subprocess.run([str(probe), str(node.image), disk_id, action],
                                    capture_output=True, text=True, timeout=10)
            require(result.returncode == (-signal.SIGKILL if action == "interrupt" else 0),
                    f"{action} exit {result.returncode}: {result.stderr[-1000:]}")
            match = re.search(r"blob_id=(\d+) clusters=(\d+)", result.stdout)
            require(match is not None, f"missing Blob identity during {action}")
            if action in RANGE_CASES:
                pattern = r"range offset=(\d+) length=(\d+) pages=(\d+) old_pages_read=(\d+) write_batches=(\d+)"
                page_io.extend(tuple(map(int, row)) for row in re.findall(pattern, result.stdout))
            return tuple(map(int, match.groups()))

        identity = invoke("inspect")
        if mode == "byte-offset":
            check_bad_boundary(node, probe, disk_id, data)
        require(invoke(mode) == identity, "Blob changed before write")
        expected = bytearray(data)
        if mode == "overwrite":
            expected[PAYLOAD:2 * PAYLOAD] = b"X" * PAYLOAD
            expected[3 * PAYLOAD - 5:3 * PAYLOAD + 8] = b"Y" * 13
        elif mode in RANGE_CASES:
            cases = RANGE_CASES[mode]
            require(page_io == [(o, n, p, r, b) for o, n, _, p, r, b in cases], f"unexpected page IO: {page_io}")
            for offset, length, value, *_ in cases:
                if length:
                    if offset > len(expected):
                        expected.extend(bytes(offset - len(expected)))
                    expected[offset:offset + length] = value * length
        else:
            expected[PAYLOAD:2 * PAYLOAD] = b"Z" * PAYLOAD
        node.start(extra=options)
        after = node.info(73)
        actual = node.ok(3, 73, 0, len(expected))
        require(after[0] == len(expected) and before[1:5] == after[1:5] and actual == expected,
                "reopened metadata or payload differs")
        node.stop()
        require(invoke("inspect") == identity, "reopen changed the Blob ID or allocation")
        require(hashlib.sha256(journal.read_bytes()).hexdigest() == journal_hash, "lifecycle journal changed")
        result = dict(seed=seed, mode=mode, blob_id=identity[0], clusters=identity[1], length=after[0],
                      chunk_journal_sn=after[4], sha256=hashlib.sha256(actual).hexdigest(), journal_sha256=journal_hash)
        if page_io:
            result["writes"] = [dict(offset=o, length=n, physical_pages=p, old_pages_read=r, write_batches=b)
                               for o, n, p, r, b in page_io]
        if mode == "byte-offset":
            result["bad_second_boundary_rejected_before_write"] = True
        return result
    finally:
        if node.process and node.process.poll() is None:
            node.stop(crash=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--probe", required=True, type=Path)
    parser.add_argument("--chaos-server", required=True, type=Path)
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--mode", choices=("overwrite", "interrupt", *RANGE_CASES), help="run one fixture mode")
    args = parser.parse_args()
    modes = (args.mode,) if args.mode else ("overwrite", "interrupt")
    with tempfile.TemporaryDirectory(prefix="kyte-overwrite-", dir=args.data_dir) as directory:
        aio.IMAGE_ROOT = Path(directory)
        rows = [run(args.probe.resolve(), args.chaos_server.resolve(), aio.IMAGE_ROOT, mode, seed)
                for seed in (20261118, 20261119, 20261120) for mode in modes]
        print(json.dumps(rows, indent=2))
