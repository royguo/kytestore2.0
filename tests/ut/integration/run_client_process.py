#!/usr/bin/env python3
"""Independent server, pure C and C++ SDK processes; no client-side Photon setup."""
import os
from pathlib import Path
import re
import shutil
from aio_image import FRESH_DISK_START_SECONDS, SDK_CONTRACT_RATES, SDK_LIFECYCLE_SECONDS, create_image, disk_args
import mmap
import struct
import subprocess
import sys
import tempfile
import time

server_binary, binary, test_root = sys.argv[1:]
directory = Path(tempfile.mkdtemp(prefix="client-process.", dir=test_root))
image = create_image(directory / "data")
server = None
log = None


def start(fresh=False):
    global server, log
    log = (directory / "server.log").open("w")
    env = dict(os.environ, KYTE_CHUNK_META_CHECKPOINT_INTERVAL_US="0", KYTE_ADMIN_PORT="0")
    server = subprocess.Popen([server_binary, *disk_args(image.parent), *SDK_CONTRACT_RATES, *(["--format-spdk"] if fresh else []), f"--node-config-dir={directory / 'node'}"],
                              stdout=log, stderr=subprocess.STDOUT, env=env)
    deadline = time.monotonic() + (FRESH_DISK_START_SECONDS if fresh else 10)
    while time.monotonic() < deadline:
        text = (directory / "server.log").read_text()
        match = re.search(r"listening 127\.0\.0\.1:(\d+)", text)
        if match:
            return match.group(1)
        if server.poll() is not None:
            raise RuntimeError("server exited during startup")
        time.sleep(0.02)
    raise RuntimeError("server startup timeout")


def stop():
    global server, log
    if server is not None:
        server.terminate()
        try:
            code = server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()
            raise RuntimeError("server shutdown timeout")
        finally:
            server = None
            log.close()
        if code:
            raise RuntimeError(f"server shutdown failed: {code}")


success = False
try:
    port = start(True)
    subprocess.run([binary, "--case", "client_c", port], check=True, timeout=20)
    subprocess.run([binary, "--case", "sdk", "exercise", port], check=True, timeout=SDK_LIFECYCLE_SECONDS)
    stop()
    # Verify the actual spdk blob header wherever the blobstore placed its extent.
    with image.open("rb") as storage, mmap.mmap(storage.fileno(),0,access=mmap.ACCESS_READ) as data:
        header = data.find(b"KYTECHNK")
        while header >= 0:
            fields = struct.unpack_from("<IIQQQQHH", data, header+8)
            if header % 4096 == 0 and fields[2] == 701:
                version, flags, _, uid, created, capacity, policy, shard = fields
                assert (version, flags, capacity, policy, shard) == (8, 0, 1 << 20, 3, 8)
                assert uid and created and data[header+52:header+4092] == bytes(4092-52)
                break
            header = data.find(b"KYTECHNK", header+1)
        assert header >= 0
    port = start()
    subprocess.run([binary, "--case", "sdk", "verify", port], check=True, timeout=20)
    stop()
    success = True
    print("PASS standalone ChunkServer -> spdk blob image; pure C and C++ SDK -> shared Client library; restart")
finally:
    try:
        stop()
    finally:
        if success:
            shutil.rmtree(directory)
        else:
            print(f"Failure artifacts: {directory}", file=sys.stderr)
            print((directory / "server.log").read_text(), file=sys.stderr)
