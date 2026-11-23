#!/usr/bin/env python3
"""Real SPDK AIO image, C/SDK processes, graceful and crash restart. No raw disks."""
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

server_binary, binary, test_root = sys.argv[1:]
directory = Path(tempfile.mkdtemp(prefix="spdk-process.", dir=test_root))
image = directory / "device.img"
with image.open("xb") as f:
    f.truncate(128 << 20)
server = None
logs = []

def start(format_device=False):
    global server
    path = directory / f"server-{len(logs)}.log"
    log = path.open("w")
    logs.append(path)
    args = [server_binary, str(image), "0"]
    if format_device:
        args.append("--format-spdk")
    server = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
    log.close()
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        match = re.search(r"listening 127\.0\.0\.1:(\d+)", path.read_text())
        if match:
            return match.group(1)
        if server.poll() is not None:
            raise RuntimeError(f"SPDK server exited during startup: {server.returncode}, {path}")
        time.sleep(0.02)
    raise RuntimeError("SPDK startup timeout")

def stop(crash=False):
    global server
    if server is None:
        return
    if crash:
        server.kill()
    else:
        server.terminate()
    code = server.wait(timeout=20)
    server = None
    if not crash and code != 0:
        raise RuntimeError(f"SPDK shutdown failed: {code}")

try:
    port = start(True)
    duplicate = subprocess.run([server_binary, str(image), "0",
                                "--meta-dir=" + str(directory / "active-other-meta"), "--format-spdk"],
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=20)
    assert duplicate.returncode != 0 and "image already owned" in duplicate.stdout, duplicate.stdout
    subprocess.run([binary, "--case", "client_c", port], check=True, timeout=30)
    subprocess.run([binary, "--case", "sdk", "exercise", port], check=True, timeout=40)
    stop(True) # Crash with written data and no graceful Blobstore unload.
    # Preflight refuses formatting an existing metadata directory before device open.
    result = subprocess.run([server_binary, str(image), "0", "--format-spdk"],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=20)
    assert result.returncode != 0 and "format-spdk requires a fresh metadata directory" in result.stdout, result.stdout
    mismatch = subprocess.run([server_binary, str(image), "0",
                               "--meta-dir=" + str(directory / "other-meta")],
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=20)
    assert mismatch.returncode != 0 and "requires matching disk.conf" in mismatch.stdout, mismatch.stdout
    assert not (directory / "other-meta").exists()
    # This directory contains a complete disk.conf and journal for another disk.
    mismatch = subprocess.run([server_binary, str(image), "0",
                               "--meta-dir=" + str(directory / "active-other-meta")],
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=20)
    assert mismatch.returncode != 0 and "expected disk_id=" in mismatch.stdout, mismatch.stdout
    port = start()
    stop()  # Exercise graceful unload after dirty Blobstore recovery.
    port = start()
    subprocess.run([binary, "--case", "sdk", "verify", port], check=True, timeout=30)
    stop()
    print(f"PASS SPDK persistent image, six operations, C/SDK, normal/SIGKILL recovery; evidence={directory}")
finally:
    if server is not None and server.poll() is None:
        server.kill()
        server.wait()
    for path in logs:
        if "listening " not in path.read_text():
            print(path.read_text(), file=sys.stderr)
