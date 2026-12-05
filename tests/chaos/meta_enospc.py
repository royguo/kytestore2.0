"""Invoked by run-meta-enospc.sh with a new, private 32 MiB loop filesystem."""
import errno
import http.client
import json
import os
from pathlib import Path
import re
import struct
import subprocess
import sys
import time

from crash import SEAL_FIELDS, seal_fields, Server, call, frame, response


def exercise(root, binaries):
    mount = root / "mount"
    fs = os.statvfs(mount)
    if (os.getuid() == 0 or not os.path.ismount(mount) or mount.stat().st_dev == root.stat().st_dev
            or fs.f_blocks * fs.f_frsize > 32 << 20 or (root / "meta.ext4").stat().st_size != 32 << 20):
        raise ValueError("requires the dedicated loop filesystem created by run-meta-enospc.sh")
    data = root / "data"
    data.mkdir()
    image = data / "device.img"
    with image.open("xb") as f:
        f.truncate(64 << 20)
    meta = mount / "cs"
    payload = bytes(range(251)) * 49
    cs = binaries / "kytestore_chunkserver"
    tools = binaries / "chunk_tools"
    if not tools.is_file():
        tools = binaries.parent / "tools/chunk_tools"
    # Keep an anchored checkpoint and exercise failure on a later journal record.
    server = Server(cs, image, root / "initial.log", meta_dir=meta, fresh=True)
    try:
        with server.connect() as c:
            call(c, 1, 1)
            uid = struct.unpack_from("!Q", call(c, 7, 1), 104)[0]
            call(c, 2, 1, 0, len(payload), payload, unique_id=uid)
            call(c, 15, 1, len(payload), SEAL_FIELDS.size, seal_fields(1, 100, uid))
        until = time.monotonic() + 5
        while not (meta / "chunk_meta_checkpoint.head").exists():
            if time.monotonic() >= until:
                raise AssertionError("initial checkpoint was not published")
            time.sleep(.02)
    finally:
        server.stop()
    server = Server(cs, image, root / "full.log", meta_dir=meta, checkpoint_interval_us=0)
    filler = mount / "filler"
    try:
        with server.connect() as c:
            call(c, 1, 4)
        head = meta / "chunk_meta_checkpoint.head"
        anchor = head.read_bytes()
        admin = re.search(r"admin (127\.0\.0\.1:\d+)", server.log.read_text())[1]
        with filler.open("xb") as fill:
            end = 0
            while True:
                stat = os.statvfs(mount)
                blocks = stat.f_bavail
                if not blocks:
                    break
                while blocks:
                    try:
                        size = blocks * stat.f_frsize
                        os.posix_fallocate(fill.fileno(), end, size)
                        end += size
                        break
                    except OSError as exc:
                        if exc.errno != errno.ENOSPC:
                            raise
                        blocks //= 2
                if not blocks:
                    break
            assert os.statvfs(mount).f_bavail == 0
            control = http.client.HTTPConnection(admin, timeout=5)
            control.request("PUT", "/config", "chunk_meta_checkpoint_interval_us=10000",
                            {"Content-Type": "application/x-www-form-urlencoded"})
            reply = control.getresponse()
            assert reply.status == 200, reply.read()
            control.close()
            until = time.monotonic() + 5
            while not re.search(r"maintenance_failed task=chunk_meta_checkpoint code=no_space", server.log.read_text()):
                if time.monotonic() >= until:
                    raise AssertionError(server.log.read_text()[-3000:])
                time.sleep(.02)
            assert head.read_bytes() == anchor
            with server.connect() as c:
                assert call(c, 3, 1, 0, len(payload)) == payload
                c.sendall(frame(1, 2))
                first, detail = response(c)
                assert first in (12, 25) and (first == 25 or b"no_space" in detail), (first, detail)
                c.sendall(frame(1, 3))
                second, message = response(c)
                assert second == 27, (second, message)
                c.sendall(frame(3, 1, 0, len(payload)))
                read, body = response(c)
                assert (read == 0 and body == payload) or read == 27, (read, body[:80])
            status = subprocess.check_output([tools, "status", "--admin", admin, "--json"], timeout=10)
            assert json.loads(status)["code"] == "ok"
            print(f"full filesystem: first={first} detail={detail!r} next={second} read={read}", flush=True)
        server.stop(crash=True)
        try:
            full = Server(cs, image, root / "restart-full.log", meta_dir=meta, checkpoint_interval_us=0)
        except RuntimeError:
            log = (root / "restart-full.log").read_text().lower()
            assert "no space left on device" in log or "no_space" in log, log
            print("restart with a full metadata filesystem refused service")
        else:
            try:
                with full.connect() as c:
                    c.sendall(frame(3, 1, 0, len(payload)))
                    code, body = response(c)
                    assert (code == 0 and body == payload) or code == 27
                print(f"restart with a full metadata filesystem: read={code}")
            finally:
                full.stop()
    finally:
        server.stop(crash=True)
        filler.unlink(missing_ok=True)
    server = Server(cs, image, root / "restarted.log", meta_dir=meta)
    try:
        with server.connect() as c:
            assert call(c, 3, 1, 0, len(payload)) == payload
            c.sendall(frame(7, 2))
            assert response(c)[0] == 2  # No journal block could be allocated for this create.
            call(c, 1, 3)
    finally:
        server.stop()
    report = subprocess.check_output([tools, "meta", "check", "--disk-meta-dir", meta,
                                      "--disk-data-dir", data, "--json"], timeout=10)
    assert json.loads(report)["code"] == "ok"
    print(f"PASS released space, restarted, verified {len(payload)} acknowledged bytes and accepted a new create")


if __name__ == "__main__":
    exercise(*(Path(arg) for arg in sys.argv[1:]))
