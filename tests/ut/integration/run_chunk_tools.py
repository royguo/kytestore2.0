#!/usr/bin/env python3
"""Check the operator CLI against two SPDK AIO disks and immutable damaged copies."""
import hashlib
import json
import mmap
from pathlib import Path
import re
import shutil
import struct
import subprocess
import sys
import tempfile
from unittest.mock import Mock, patch

from aio_image import create_image
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "chaos"))
from crash import SEAL_FIELDS, seal_fields, PAYLOAD, Server, call, data_page_offset

server_bin, _, build = sys.argv[1:]
tool = Path(build) / "chunk_tools"


def run(*args, exit_code=0):
    result = subprocess.run([tool, *map(str, args), "--json"], capture_output=True, text=True, timeout=30)
    assert result.returncode == exit_code, (args, result.returncode, result.stdout, result.stderr[-1500:])
    return json.loads(result.stdout)


def digest(path):
    with path.open("rb") as f:
        h = hashlib.sha256()
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
        return h.digest()


def check_startup_deadlines(root):
    # The first scheduler turn happens after 20 seconds. Fresh formatting can still succeed.
    # A slow reopen must keep its shorter deadline and report its last storage stage.
    process = Mock()
    process.poll.return_value = None

    def launch(args, *, stdout, **_):
        stdout.write("initializing SPDK AIO\n")
        if "--format-spdk" in args:
            stdout.write("listening 127.0.0.1:12345\n")
        return process

    with patch("crash.subprocess.Popen", side_effect=launch), patch("crash.time.monotonic", side_effect=(0, 20)):
        assert Server(server_bin, root / "image", root / "format.log", fresh=True).port == 12345
    with patch("crash.subprocess.Popen", side_effect=launch), patch("crash.time.monotonic", side_effect=(0, 20)):
        try:
            Server(server_bin, root / "image", root / "reopen.log")
        except RuntimeError as error:
            assert "initializing SPDK AIO" in str(error)
        else:
            raise AssertionError("reopen exceeded its deadline")


def run_case(root):
    data, other = root / "source", root / "target"
    image, other_image = create_image(data, 64), create_image(other, 64)
    offline = ("--disk-data-dir", data, "--disk-meta-dir", data / "meta")
    source = Server(server_bin, image, root / "source.log", fresh=True)
    payload = hashlib.shake_256(b"chunk_tools replica").digest(2 * 1024 * 1024 + 19)
    chunk, seal_time = 71, 1723000000
    try:
        rpc = ("--rpc", f"127.0.0.1:{source.port}", "--chunk", chunk)
        with source.connect() as stream:
            call(stream, 1, chunk, len(payload))
            uid = struct.unpack_from("!Q", call(stream, 7, chunk), 104)[0]
            call(stream, 2, chunk, 0, len(payload), payload, unique_id=uid)
            assert run("chunk", "verify", *rpc, "--offset", 13, "--length", 4096)["view"] == "point_in_time"
            call(stream, 15, chunk, len(payload), SEAL_FIELDS.size, seal_fields(1, seal_time, uid))
        info = run("chunk", "info", *rpc, "--trace-id", 77)
        assert (info["unique_id"], info["state"], info["phase"], info["health"], info["trace_id"],
                info["decided_seal_size"]) == (uid, "sealed", "sealed", "healthy", 77, len(payload))
        check = run("chunk", "verify", *rpc)
        assert (check["view"], check["verified_bytes"]) == ("pinned_sealed", len(payload))
        wrong = ("--node-id", info["node_id"], "--disk-id", "0" * 32)
        assert run("chunk", "info", *rpc, *wrong, exit_code=4)["code"] == "conflict"
        assert run("chunk", "repair", *rpc, "--kind", "pages", exit_code=2)["code"] == "invalid_argument"
        assert run("chunk", "info", "--rpc", "invalid:70000", "--chunk", chunk, exit_code=2)["code"] == "invalid_argument"
        assert run("meta", "check", *offline, exit_code=4)["code"] == "busy"
        admin = re.search(r"admin (127\.0\.0\.1:\d+)", source.log.read_text())[1]
        status = run("status", "--admin", admin)
        assert status["completed"] > 0 and any(r["name"].endswith("_queue_depth") for r in status["metrics"])
        topology = root / "topology"
        topology.write_text(f"{chunk} {len(payload)} {len(payload)} sealed {seal_time} replica - "
                            f"127.0.0.1 {source.port} {chunk} - 1 - {info['node_id']} {info['disk_id']}\n")
        target = Server(server_bin, other_image, root / "target.log", fresh=True, extra=[f"--mock-repair-topology={topology}"])
        try:
            target_rpc = ("--rpc", f"127.0.0.1:{target.port}")
            absent = run("chunk", "info", *target_rpc, "--chunk", chunk, exit_code=1)
            bind = ("--node-id", absent["node_id"], "--disk-id", absent["disk_id"])
            receipt = run("chunk", "repair", *target_rpc, "--chunk", chunk, *bind, "--kind", "install")
            assert receipt["published"] and receipt["verified_bytes"] == len(payload) and receipt["unique_id"] != uid
            with target.connect() as stream:
                assert call(stream, 3, chunk, 0, len(payload)) == payload
            no_entry = run("chunk", "repair", *target_rpc, "--chunk", chunk + 1, *bind, "--kind", "install", exit_code=1)
            assert no_entry["code"] == "not_found"
        finally:
            target.stop()
    finally:
        source.stop()

    def fingerprints():
        return {p.name: digest(p) for p in [image, *(data / "meta").iterdir()]}

    before = fingerprints()
    report = run("meta", "check", *offline)
    assert report["last_sn"] >= 3 and report["recovery_paths"][0]["records_after_replay"] == 1
    first = run("journal", "inspect", *offline, "--from-sn", 1, "--limit", 1)
    assert first["next_sn"] == 2 and first["records"][0]["unique_id"] == uid
    assert run("journal", "inspect", *offline, "--from-sn", 2)["records"][-1]["state"] == "sealed"
    assert before == fingerprints()
    assert run("meta", "check", "--disk-data-dir", other, "--disk-meta-dir", data / "meta", exit_code=4)["code"] == "conflict"
    damaged = root / "damaged-meta"
    shutil.copytree(data / "meta", damaged)
    pair = ("--disk-data-dir", data, "--disk-meta-dir", damaged)
    generation = report["checkpoint_generation"]
    assert generation
    checkpoint = damaged / f"chunk_meta_checkpoint.{generation}"
    original = checkpoint.read_bytes()
    checkpoint.write_bytes(original[:-1])
    fallback = run("meta", "check", *pair, exit_code=3)
    assert fallback["recovery_paths"][1]["code"] == "ok" and fallback["validated_generation"] != generation
    checkpoint.write_bytes(original)
    journal = damaged / "chunk_op_journal"
    original = journal.read_bytes()
    journal.write_bytes(original[:-1])
    assert run("meta", "check", *pair, exit_code=3)["code"] == "corruption"
    journal.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
    corrupt = run("meta", "check", *pair, exit_code=3)
    assert f"chunk_journal_sn={report['last_sn']}" in corrupt["message"]
    (damaged / ".kyte.lock").unlink()
    run("meta", "check", *pair, exit_code=1)
    assert not (damaged / ".kyte.lock").exists()

    copy = root / "damaged-data"
    shutil.copytree(data, copy)
    page = 410
    with (copy / "device.img").open("r+b") as file, mmap.mmap(file.fileno(), 0) as mapping:
        physical = data_page_offset(mapping, chunk, uid, page, payload)
        mapping[physical + 100] ^= 1
    broken = Server(server_bin, copy / "device.img", root / "bad-page.log")
    try:
        rpc = ("--rpc", f"127.0.0.1:{broken.port}", "--chunk", chunk)
        failed = run("chunk", "verify", *rpc, exit_code=3)
        assert failed["code"] == "crc_failed" and 0 < failed["verified_bytes"] <= page * PAYLOAD
        assert failed["failed_range_offset"] <= page * PAYLOAD < failed["failed_range_offset"] + failed["failed_range_bytes"]
        info = run("chunk", "info", *rpc)
        assert info["phase"] == "sealed" and info["health"] == "broken_readonly", info
        assert any(r["first_page"] <= page < r["first_page"] + r["page_count"] for r in info["damaged_pages"])
        assert run("chunk", "verify", *rpc, "--offset", 0, "--length", 100)["verified_bytes"] == 100
    finally:
        broken.stop()
    print("PASS live identity, sealed reads and CRC faults, repair install, pagination and immutable recovery")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="chunk-tools-", dir=build) as temporary:
        check_startup_deadlines(Path(temporary))
        run_case(Path(temporary))
