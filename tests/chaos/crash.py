#!/usr/bin/env python3
"""Verify restart boundaries and intact data using a disposable SPDK AIO image."""
import argparse
import json
import mmap
import os
from pathlib import Path
import random
import re
import socket
import struct
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ut/integration"))
from aio_image import FRESH_DISK_START_SECONDS

MAGIC = 0x4B59544500000018
HEADER = struct.Struct("!10Q")
PAGE = 4096
DATA_HEADER = 14
PAYLOAD = PAGE - DATA_HEADER
LAYOUT_VERSION = 8
TABLE = []
for i in range(256):
    for _ in range(8):
        i = (i >> 1) ^ (0x82F63B78 if i & 1 else 0)
    TABLE.append(i)

def crc(data):
    value = 0xFFFFFFFF
    for byte in data:
        value = TABLE[(value ^ byte) & 255] ^ (value >> 8)
    return value ^ 0xFFFFFFFF


def data_page_offset(image, chunk, uid, index, original):
    start = index * PAYLOAD
    signature = original[start:start+64]
    if not signature:
        raise ValueError("fixture page is outside the original data")
    context = struct.pack("<4Q", LAYOUT_VERSION, chunk, uid, index)
    pos = image.find(signature)
    while pos >= 0:
        base = pos - DATA_HEADER
        if base >= 0 and base % PAGE == 0 and struct.unpack_from("<I", image, base)[0] == crc(context + image[base+4:base+PAGE]):
            return base
        pos = image.find(signature, pos + 1)
    raise AssertionError(f"missing fixture page {chunk}/{uid}/{index}")


def sealed_footer_offset(image, chunk):
    matches = [pos for pos in range(0, len(image), PAGE) if image[pos+8:pos+21] == b"KYTE-SEALED-1"
               and struct.unpack_from("<Q", image, pos+40)[0] == chunk]
    if len(matches) != 1:
        raise AssertionError("expected one sealed footer in fixture")
    return matches[0]

def frame(op, chunk, offset=0, length=0, body=b"", tag=1, *, unique_id=0, seal_mode=0, trace_id=0, max_timeout_ms=0, force_log=False):
    policy = min(max_timeout_ms, (1 << 63)-1) | (int(force_log) << 63)
    instance_or_mode = seal_mode if (op & 255) == 15 else unique_id
    head = HEADER.pack(MAGIC, op, chunk, offset, length, tag, 0, instance_or_mode, trace_id, policy)
    return head[:48] + struct.pack("!Q", ((crc(head) << 32) if op & 255 == 2 else 0) | crc(head + body)) + head[56:] + body

def exact(stream, size):
    data = bytearray()
    while len(data) < size:
        part = stream.recv(size - len(data))
        if not part:
            raise RuntimeError("unexpected EOF")
        data.extend(part)
    return bytes(data)

def response_with_offset(stream):
    head = exact(stream, HEADER.size)
    magic, code, prefix, offset, size, tag, checksum, _, _, _ = HEADER.unpack(head)
    if magic != MAGIC or size > 64 << 20 or tag != 1:
        raise RuntimeError("invalid RPC response")
    body = exact(stream, size)
    if checksum != crc(head[:48] + bytes(8) + head[56:] + body):
        raise RuntimeError("response CRC mismatch")
    if prefix:
        if not 32 <= prefix <= min(size, 32 + 255 + 32):
            raise RuntimeError("invalid append receipt length")
        body = body[prefix:]
    return code, offset, body

def connect_target(port, timeout, target=None):
    stream = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    try:
        if target is None:
            stream.sendall(frame(16, 0))
            code, names = response(stream)
            if code or len(names) < 4 or len(names) != 2 + names[0] + names[1]:
                raise RuntimeError("invalid target discovery reply")
        else:
            node, disk = (value.encode() for value in target)
            names = bytes((len(node), len(disk))) + node + disk
        stream.sendall(frame(16, 0, 0, len(names), names))
        code, actual = response(stream)
        if code or actual != names:
            raise RuntimeError(f"target bind failed: {code}, actual={actual!r}")
        return stream
    except BaseException:
        stream.close()
        raise


SEAL_FIELDS = struct.Struct("!5Q")


def seal_fields(revision, timestamp, uid, writer_epoch=0, freeze_operation_id=0):
    return SEAL_FIELDS.pack(revision, timestamp, uid, writer_epoch, freeze_operation_id)


def disposition_summary(axes):
    phase, health = axes & 3, axes >> 2
    if health > 2 or (phase == 2 and health):
        raise ValueError(f"invalid chunk disposition {axes}")
    return (0, 1, 3, 5)[phase] if not health else (2, 4)[health-1]


def decode_info(body):
    eof, capacity, axes, seal, sn, flags, prealloc, readable = struct.unpack_from("!8Q", body)
    return eof, capacity, disposition_summary(axes), seal, sn, flags, prealloc, axes, readable


def response(stream):
    code, _, body = response_with_offset(stream)
    return code, body

def call(stream, *args, **kwargs):
    stream.sendall(frame(*args, **kwargs))
    code, body = response(stream)
    if code:
        raise RuntimeError(f"RPC {code}: {body!r}")
    return body

class Server:
    def __init__(self, binary, disk, log, *, fresh=False, meta_dir=None, checkpoint_interval_us=10000, extra=()):
        self.log = log
        meta_dir = meta_dir if meta_dir is not None else disk.parent / "meta"
        command = [str(binary), "0", f"--disk-data-dir={disk.parent}", f"--disk-meta-dir={meta_dir}", f"--node-config-dir={disk.parent / 'node-config'}"]
        if fresh:
            command.append("--format-spdk")
        with log.open("w") as output:
            self.process = subprocess.Popen([*command, *extra],
                                            stdout=output, stderr=subprocess.STDOUT,
                                            env=dict(os.environ, KYTE_CHUNK_META_CHECKPOINT_INTERVAL_US=str(checkpoint_interval_us), KYTE_ADMIN_PORT="0"))
        try:
            budget = FRESH_DISK_START_SECONDS if fresh else 15
            until = time.monotonic() + budget
            while time.monotonic() < until:
                match = re.search(r"listening 127\.0\.0\.1:(\d+)", log.read_text())
                if match:
                    self.port = int(match.group(1)); return
                if self.process.poll() is not None:
                    raise RuntimeError(log.read_text())
                time.sleep(.01)
            # Test directories can disappear during cleanup. Include the last startup stage in the failure evidence.
            raise RuntimeError(f"ChunkServer startup timed out after {budget}s for {disk}: {log.read_text()[-4096:]}")
        except BaseException:
            self.stop(True); raise
    def connect(self):
        return connect_target(self.port, 10)
    def stop(self, crash=False):
        if self.process.poll() is None:
            self.process.kill() if crash else self.process.terminate()
            try:
                code = self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.process.kill(); self.process.wait(); raise
            if not crash and code:
                raise RuntimeError(f"shutdown exit {code}: {self.log}")

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--seed", type=int, default=17020)
    p.add_argument("--trials", type=int, default=20)
    a = p.parse_args()
    if a.trials < 1:
        p.error("positive trials required")
    a.output.mkdir(parents=True, exist_ok=False)
    rng = random.Random(a.seed)
    server = None
    results = []
    try:
        for trial in range(a.trials):
            root = a.output / str(trial); root.mkdir()
            disk = root / "device.img"
            with disk.open("xb") as image:
                image.truncate(64 << 20)
            base = bytes(rng.randrange(256) for _ in range(2 * PAYLOAD + 17))
            suffix = bytes(rng.randrange(256) for _ in range(65536))
            mode = rng.choice(("header", "partial_body", "after_send", "after_ack", "bad_footer", "bad_tail"))
            server = Server(a.server.resolve(), disk, root / "server-0.log", fresh=True)
            with server.connect() as stream:
                call(stream, 1, 1)
                uid = struct.unpack_from("!Q", call(stream, 7, 1), 104)[0]
                call(stream, 2, 1, 0, len(base), base, unique_id=uid)
                attempted = base
                acked = len(base)
                if mode == "bad_footer":
                    call(stream, 15, 1, len(base), SEAL_FIELDS.size, seal_fields(1, 100, uid))
                elif mode != "bad_tail":
                    request = frame(2, 1, len(base), len(suffix), suffix, unique_id=uid)
                    if mode == "header":
                        stream.sendall(request[:HEADER.size])
                    elif mode == "partial_body":
                        stream.sendall(request[:HEADER.size + rng.randrange(1, len(suffix))])
                    else:
                        attempted += suffix
                        stream.sendall(request)
                        if mode == "after_ack":
                            code, _ = response(stream)
                            if code: raise RuntimeError(f"append rejected: {code}")
                            acked = len(attempted)
                        else:
                            time.sleep(rng.random() * .004)
                server.stop(True); server = None
            if mode in ("bad_footer", "bad_tail"):
                with disk.open("r+b") as data, mmap.mmap(data.fileno(), 0) as image:
                    position = sealed_footer_offset(image, 1) if mode == "bad_footer" else data_page_offset(image, 1, uid, 2, base)
                    image[position] ^= 1
                    image.flush()
                    os.fsync(data.fileno())
            server = Server(a.server.resolve(), disk, root / "server-1.log")
            with server.connect() as stream:
                info = decode_info(call(stream, 7, 1))[:7]
                observed, _, state, _, _, flags, _ = info
                if mode == "bad_footer":
                    if state != 2: raise RuntimeError("damaged sealed footer did not mark Broken")
                    stream.sendall(frame(3, 1, 0, 1))
                    code, body = response(stream)
                    if code or body != base[:1]: raise RuntimeError("footer corruption hid intact payload")
                elif mode == "bad_tail":
                    if state != 2 or call(stream, 3, 1, 0, PAYLOAD) != base[:PAYLOAD]:
                        raise RuntimeError("CRC-damaged tail hid intact prefix")
                    stream.sendall(frame(3, 1, 2 * PAYLOAD, 1))
                    code, data = response(stream)
                    if code not in (17, 22):
                        raise RuntimeError(f"damaged tail must fail with ReadPastEnd or CrcFailed, got {code}")
                else:
                    if state != 0 or not acked <= observed <= len(attempted):
                        raise RuntimeError("process restart lost acknowledged data or exceeded the attempted boundary")
                    actual = call(stream, 3, 1, 0, observed)
                    if actual != attempted[:observed]: raise RuntimeError("recovered bytes differ from attempted prefix")
                    resumed = b"resume"
                    call(stream, 2, 1, observed, len(resumed), resumed, unique_id=uid)
                    if call(stream, 3, 1, observed, len(resumed)) != resumed: raise RuntimeError("resume failed")
                results.append(dict(trial=trial, mode=mode, acked=acked, attempted=len(attempted), observed=observed,
                                    recovered_state=state, flags=flags, acked_bytes_not_recovered=max(0, acked-observed)))
            server.stop(); server = None
            print(f"PASS trial={trial} mode={mode} observed={observed}", flush=True)
    finally:
        if server is not None: server.stop(True)
        (a.output / "results.json").write_text(json.dumps({"seed": a.seed, "trials": results}, indent=2) + "\n")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
