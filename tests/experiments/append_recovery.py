#!/usr/bin/env python3
"""Historical reverse/bounded/probe/prefix comparison for the pre-cutover source tree and wire codec."""
import argparse
import ctypes
import ctypes.util
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import struct
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
import aio
import crash

P = aio.PAYLOAD
CAP = 128 << 20
MIB = 1 << 20
MODES = ("reverse", "bounded", "probe", "prefix")
SENTINEL = 999
SERVER_OPTS = ["--request-timeout-us=10000000", "--metrics-interval-seconds=60"]
SEED = 20261119


def fast_wire_crc():
    """Optional independent native CRC for generating and checking large RPC bodies."""
    path = ctypes.util.find_library("ext2fs")
    if path:
        fn = ctypes.CDLL(path).ext2fs_crc32c_le
        fn.argtypes = [ctypes.c_uint32, ctypes.c_char_p, ctypes.c_size_t]
        fn.restype = ctypes.c_uint32

        def checksum(data):
            return fn(0xffffffff, data, len(data)) ^ 0xffffffff

        assert checksum(b"123456789") == crash.crc(b"123456789") == 0xe3069283
        crash.crc = checksum


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def persist_copy(source, dest):
    shutil.copyfile(source, dest)
    with dest.open("rb") as stream:
        os.fsync(stream.fileno())


def save_image(node):
    assert node.process is None
    persist_copy(node.image, node.image_directory / "crash.img")
    shutil.copytree(node.meta, node.image_directory / "crash.meta")


def restore(node):
    assert node.process is None
    persist_copy(node.image_directory / "crash.img", node.image)
    shutil.rmtree(node.meta)
    shutil.copytree(node.image_directory / "crash.meta", node.meta)


def append(node, chunk, data, start, end):
    for pos in range(start, end, 4 * MIB):
        block = data[pos:min(pos + 4 * MIB, end)]
        node.ok(2, chunk, pos, len(block), block)
    assert node.info(chunk)[0] == end


def verify(node, chunk, data, offset=0):
    for i in range(0, len(data), 4 * MIB):
        block = data[i:i + 4 * MIB]
        assert node.ok(3, chunk, offset + i, len(block)) == block, (chunk, offset + i)
    return len(data)


def checkpoint(node, hints):
    node.ok(1, SENTINEL, MIB, 0)
    target = node.info(SENTINEL)[4]
    until = time.monotonic() + 12
    while True:
        cut, generation = node.checkpoint_head()
        if cut == target:
            break
        if time.monotonic() > until:
            raise RuntimeError("checkpoint did not include the sentinel")
        time.sleep(.01)
    snapshot = (node.meta / f"chunk_meta_checkpoint.{generation}").read_bytes()
    values = dict(struct.unpack_from("<QQ", snapshot, p) for p in range(64, len(snapshot)-64, 64))
    assert all(values[i] == length for i, length in hints.items()), (values, hints)
    return cut, generation


def start(node, variant, mode):
    node.binary = variant
    os.environ["KYTE_EXPERIMENT_RECOVERY"] = mode
    before = time.monotonic_ns()
    node.start(extra=SERVER_OPTS)
    wall = round((time.monotonic_ns() - before) / 1e6, 2)
    log = node.logs[-1].read_text()
    stat = {}
    for pattern in (r"recovery candidates=[^\n]*", r"append_recovery_experiment [^\n]*"):
        match = re.search(pattern, log)
        if match:
            stat.update({k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", match[0])})
    assert "pages" in stat
    if mode in MODES:
        assert "elapsed_us" in stat
    return dict(ready_ms=wall, **stat)


def new_node(args, name, size_mib):
    return aio.AioServer(args.work / name, args.control, SEED, size_mib * MIB)


def prepare(node):
    os.environ["KYTE_EXPERIMENT_RECOVERY"] = "reverse"
    node.start(extra=[*SERVER_OPTS, "--chunk-meta-checkpoint-interval-us=100000"])


def finish(node):
    node.stop(crash=True)
    shutil.rmtree(node.image_directory)


def profile(args, name, thick, hint, eof, count):
    allocated_mib = 144 * count if thick else max(144, count * (1 + eof // MIB))
    node = new_node(args, name, allocated_mib + 32)
    prepare(node)
    values = {i: aio.pattern(SEED, i, eof) for i in range(1, count+1)}
    for i, data in values.items():
        node.ok(1, i, CAP, int(thick))
        append(node, i, data, 0, hint)
    head = checkpoint(node, dict.fromkeys(values, hint))
    for i, data in values.items():
        append(node, i, data, hint, eof)
    assert node.checkpoint_head() == head
    node.stop(crash=True)
    save_image(node)
    samples = {mode: [] for mode in ("control", *MODES)}
    # Compare the untouched production binary once. Rotate the order of the timed modes.
    orders = [("control",)] + [MODES[r % len(MODES):] + MODES[:r % len(MODES)] for r in range(args.rounds)]
    for order in orders:
        for mode in order:
            restore(node)
            stat = start(node, args.control if mode == "control" else args.variant, mode)
            for i, data in values.items():
                info = node.info(i)
                assert info[:3] == (eof, CAP, 0), (name, mode, info)
                verify(node, i, data)
            node.stop(crash=True)
            samples[mode].append(stat)
    assert all(s["pages"] == samples["control"][0]["pages"] for s in samples["reverse"])
    print(name, [(k, v[0]["pages"], v[0].get("zero_pages", 0)) for k, v in samples.items()], flush=True)
    finish(node)
    return dict(name=name, thick=thick, hint=hint, eof=eof, chunks=count, samples=samples)


PROFILES = [
    ("thick-empty", True, 0, 0, 2),
    ("thin-empty", False, 0, 0, 2),
    ("thick-no-hint-32k", True, 0, 32*1024, 2),
    ("thick-same-page", True, 32*1024, 33*1024, 2),
    ("thick-grow-8m", True, MIB, 9*MIB, 2),
    ("thick-near-full", True, 127*MIB, 127*MIB+1024, 1),
    ("thick-stale-127m", True, 0, 127*MIB, 1),
    ("thin-same-page", False, 32*1024, 33*1024, 2),
    ("thin-near-cluster-end", False, 250*P, 251*P, 2),
    ("thin-256-empty", False, 0, 0, 256),
]


def offline_page(node, key, old=None):
    captured = []
    def edit(image):
        pos = node.locate(image, key)
        captured.append(bytes(image[pos:pos+aio.PAGE]))
        if old is not None:
            image[pos:pos+aio.PAGE] = old
    node.mutate(edit)
    return captured[0]


def fault_matrix(args):
    node = new_node(args, "fault-matrix", 64)
    prepare(node)
    # Each tuple gives the length actually sampled in the checkpoint and the final length.
    shapes = {1: (P, 4*P), 2: (P, 4*P), 3: (P, 4*P), 4: (2*P, 2*P), 5: (P, 4*P),
              6: (128, 3*P+17), 7: (0, 0), 8: (P, P), 9: (128, P+91),
              10: (3*P, 4*P), 11: (P, 4*P)}
    data = {i: aio.pattern(SEED, i+100, end) for i, (_, end) in shapes.items()}
    for i, (hint, _) in shapes.items():
        node.ok(1, i, MIB, 1)
        append(node, i, data[i], 0, hint)
    head = checkpoint(node, {i: hint for i, (hint, _) in shapes.items()})
    append(node, 5, data[5], P, P+64)
    node.stop(crash=True)
    short_page = offline_page(node, data[5][P:P+64])
    node.start(extra=SERVER_OPTS)  # Disable the timer so the footer-only cut is deterministic.
    for i, (hint, end) in shapes.items():
        append(node, i, data[i], P+64 if i == 5 else hint, end)
    assert node.call(6, 1, P, P, unique_id=node.unique_id(1))[0] == 4
    journal = node.meta / "chunk_op_journal"
    before = journal.stat().st_size
    for i in (6, 7):
        node.seal_ok(i, 123400+i)
    node.stop(crash=True)
    assert node.checkpoint_head() == head
    with journal.open("r+b") as output:
        assert journal.stat().st_size == before + 4*aio.PAGE
        output.truncate(before)
        os.fsync(output.fileno())

    def damage(image):
        for i, index in ((1, 1), (2, 1), (3, 1), (4, 1), (5, 1), (8, 0), (10, 0), (11, 3)):
            pos = node.locate(image, data[i][index*P:index*P+96])
            if i == 5:
                image[pos:pos+aio.PAGE] = short_page
            elif i in (3, 11):
                image[pos+90] ^= 1
            else:
                image[pos:pos+aio.PAGE] = bytes(aio.PAGE)
    node.mutate(damage)
    save_image(node)
    rows = {}
    names = {1: "rejected_writable_trim_and_injected_zero", 2: "middle_zero", 3: "middle_crc", 4: "anchor_loss",
             5: "old_short_page", 6: "seal_without_journal", 7: "empty_seal_without_journal",
             8: "all_evidence_lost", 9: "healthy_partial_anchor", 10: "hole_before_hint",
             11: "last_page_crc"}
    for mode in ("control", *MODES):
        restore(node)
        binary = args.control if mode == "control" else args.variant
        counters = start(node, binary, mode)
        outcomes = {}
        for i in shapes:
            length, _, state, seal, _, flags = node.info(i)
            result = dict(hint=shapes[i][0], recovered_eof=length, state=state, flags=flags,
                          verified_user_bytes=0)
            if i in (1, 2, 3, 5):
                prefix = P+64 if i == 5 else P
                if mode in ("prefix", "probe"):
                    assert state == 0 and length == prefix
                    result["verified_user_bytes"] = verify(node, i, data[i][:prefix])
                    result["boundary_read_code"] = node.call(3, i, length, 1)[0]
                    assert result["boundary_read_code"] == 17
                else:
                    assert state == 0 and length == len(data[i])
                    result["verified_user_bytes"] = verify(node, i, data[i][:P]) + verify(node, i, data[i][2*P:], 2*P)
                    result["boundary_read_code"] = node.call(3, i, P, 1)[0]
                    assert result["boundary_read_code"] == (23 if i == 5 else 22)
                    code, payload = node.call(3, i, 2*P, P)
                    result["suffix_read_after_error_code"] = code
                    assert code == (20 if i in (3, 5) else 0)
                    if code == 0:
                        assert payload == data[i][2*P:3*P]
            elif i == 8:
                assert state == 2
                result["boundary_read_code"] = node.call(3, i, 0, 1)[0]
                assert result["boundary_read_code"] == 20
            elif i == 10:
                assert state == 0 and length == len(data[i])
                result["verified_user_bytes"] = verify(node, i, data[i][P:], P)
                result["boundary_read_code"] = node.call(3, i, 0, 1)[0]
                assert result["boundary_read_code"] == 22
            else:
                expected = {4: P, 11: 3*P}.get(i, len(data[i]))
                assert length == expected and state == int(i in (6, 7)), (mode, i, length, state, expected)
                result["verified_user_bytes"] = verify(node, i, data[i][:length])
                if i in (4, 11):
                    assert flags & 2
                if i in (6, 7):
                    assert seal == 123400+i
                    result["append_code"] = node.call(2, i, length, 1, b"x")[0]
                    assert result["append_code"] == 19
            outcomes[names[i]] = result
        if mode in ("prefix", "probe"):
            resumed = {i: aio.pattern(SEED, 200+i, P) for i in (1, 2)}
            for i, block in resumed.items():
                node.ok(2, i, P, P, block)
            node.stop(crash=True)
            start(node, binary, mode)
            for i, block in resumed.items():
                length = node.info(i)[0]
                code, suffix = node.call(3, i, 2*P, 2*P)
                if mode == "prefix":
                    assert length == 2*P and code == 17
                else:
                    assert length == 4*P and code == 0 and suffix == data[i][2*P:]
                outcomes[names[i]+"_reappend_second_crash"] = dict(recovered_eof=length,
                    verified_user_bytes=verify(node, i, data[i][:P]+block), boundary_read_code=code,
                    resurrected_bytes=len(suffix) if code == 0 else 0)
        rows[mode] = dict(startup=counters, outcomes=outcomes)
        node.stop(crash=True)
    finish(node)
    return rows


def stale_version(args):
    # Ordinary Appends only. Both possible versions have a valid CRC at the same logical address.
    node = new_node(args, "same-address-replay", 32)
    prepare(node)
    old = aio.pattern(SEED, 301, 2*P)
    new = old[:P] + aio.pattern(SEED, 302, P)
    node.ok(1, 1, MIB, 1)
    append(node, 1, old, 0, len(old))
    checkpoint(node, {1: len(old)})
    node.stop(crash=True)
    old_slot = offline_page(node, old[P:P+96], bytes(aio.PAGE))
    node.start(extra=SERVER_OPTS)
    info = node.info(1)
    assert info[0] == P and info[5] & 2
    append(node, 1, new, P, 2*P)
    verify(node, 1, new)
    node.stop(crash=True)
    save_image(node)
    outcomes = {}
    for mode in ("control", *MODES):
        binary = args.control if mode == "control" else args.variant
        restore(node)
        start(node, binary, mode)
        verify(node, 1, new)
        node.stop(crash=True)
        restore(node)
        offline_page(node, new[P:P+96], old_slot)
        start(node, binary, mode)
        assert node.info(1)[0] == 2*P
        code, returned = node.call(3, 1, P, P)
        assert code == 0 and returned == old[P:] and returned != new[P:]
        outcomes[mode] = dict(clean_control_verified_bytes=len(new), replay_read_code=code,
                              stale_user_bytes=len(returned), recovered_eof=2*P)
        node.stop(crash=True)
    finish(node)
    return dict(rewritten_sha256=hashlib.sha256(new[P:]).hexdigest(),
                older_sha256=hashlib.sha256(old[P:]).hexdigest(), observations=outcomes)


def hole_in_bounded_window(args):
    node = new_node(args, "thin-bounded-hole", 32)
    prepare(node)
    hint, end = 250*P, 254*P
    data = aio.pattern(SEED, 401, end)
    node.ok(1, 1, MIB, 0)
    append(node, 1, data, 0, hint)
    checkpoint(node, {1: hint})
    append(node, 1, data, hint, end)
    node.stop(crash=True)
    offline_page(node, data[hint:hint+96], bytes(aio.PAGE))
    save_image(node)
    outcomes = {}
    for mode in ("control", *MODES):
        restore(node)
        counters = start(node, args.control if mode == "control" else args.variant, mode)
        length = node.info(1)[0]
        if mode in ("probe", "prefix"):
            assert length == hint
            checked = verify(node, 1, data[:hint])
            assert node.call(3, 1, hint, 1)[0] == 17
        else:
            assert length == end and node.call(3, 1, hint, 1)[0] == 22
            checked = verify(node, 1, data[:hint]) + verify(node, 1, data[hint+P:], hint+P)
        if mode == "bounded":
            assert counters["reverse_fallbacks"] == 1
        outcomes[mode] = dict(recovered_eof=length, verified_user_bytes=checked, startup=counters)
        node.stop(crash=True)
    finish(node)
    return outcomes


def in_flight_append(args):
    node = new_node(args, "in-flight-first-append", 32)
    node.binary = args.chaos
    node.start(rules=[("aio.flush_delay", 1000000, 0, 1, 7, 900000)], extra=SERVER_OPTS)
    data = aio.pattern(SEED, 402, 3*P)
    node.ok(1, 1, MIB, 1)
    with node.connect() as stream:
        node.arm()
        stream.sendall(node.append_frame(1, 0, len(data), data))
        node.wait_hit("aio.flush_delay")
        assert node.info(1)[0] == 0
        node.stop(crash=True)
    save_image(node)
    observations = {}
    for mode in ("control", *MODES):
        restore(node)
        binary = args.control if mode == "control" else args.variant
        start(node, binary, mode)
        assert node.info(1)[:3] == (P, MIB, 0)
        verify(node, 1, data[:P])
        append(node, 1, data, P, len(data))
        node.stop(crash=True)
        start(node, binary, mode)
        assert node.info(1)[0] == len(data)
        observations[mode] = dict(recovered_eof=P, resumed_verified_bytes=verify(node, 1, data))
        node.stop(crash=True)
    finish(node)
    return observations


def fault_trials(args):
    observations = dict(matrix=fault_matrix(args), same_address_replay=stale_version(args),
                        thin_bounded_hole=hole_in_bounded_window(args))
    if args.chaos:
        observations["in_flight_first_append"] = in_flight_append(args)
    return observations


def report(run):
    """Store deterministic counters once and keep every independent timer sample."""
    result = {**run, "profiles": []}
    for profile_run in run["profiles"]:
        row = {k: v for k, v in profile_run.items() if k != "samples"}
        row["modes"] = {}
        for mode, measurements in profile_run["samples"].items():
            timers = ("ready_ms", "elapsed_us", "zero_us")
            counts = {k: v for k, v in measurements[0].items() if k not in timers}
            assert all(all(m[k] == v for k, v in counts.items()) for m in measurements)
            row["modes"][mode] = {**counts, **{k: [m[k] for m in measurements]
                                               for k in timers if k in measurements[0]}}
        result["profiles"].append(row)
    reservation = 129 * MIB
    n = 8_000_000_000_000 // reservation
    estimates = {}
    for row in result["profiles"]:
        if row["name"] in ("thick-empty", "thick-same-page"):
            estimates[row["name"]] = {mode: dict(
                read_bytes=sample["pages"] * aio.PAGE * n // row["chunks"],
                logical_zero_bytes=sample.get("zero_pages", 0) * aio.PAGE * n // row["chunks"])
                for mode, sample in row["modes"].items() if mode != "control"}
    result["scale_model"] = dict(ssd_bytes=8_000_000_000_000, logical_capacity=CAP,
                                 cluster_bytes=MIB, reserved_per_thick_blob=reservation,
                                 chunks_before_store_overhead=n, projected_data_io=estimates)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("control", "variant", "data-dir", "output"):
        parser.add_argument("--"+flag, type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--chaos", type=Path, help="compatible chunkserver_chaos used to kill an in-flight Append")
    parser.add_argument("--part", choices=("cost", "faults", "all"), default="all")
    args = parser.parse_args()
    assert args.rounds > 0
    args.control, args.variant = args.control.resolve(strict=True), args.variant.resolve(strict=True)
    if args.chaos:
        args.chaos = args.chaos.resolve(strict=True)
    args.work = Path(tempfile.mkdtemp(dir=args.data_dir, prefix="append-scan-"))
    aio.IMAGE_ROOT = args.work
    fast_wire_crc()
    result = dict(seed=SEED, fixture="SIGKILL on /data00 SPDK AIO, 4096-byte direct IO", rounds=args.rounds,
                  control_sha256=digest(args.control), variant_sha256=digest(args.variant),
                  patch_sha256=digest(Path(__file__).with_name("append_recovery.patch")),
                  server_cpu=min(os.sched_getaffinity(0)), profiles=[])
    if args.chaos:
        result["chaos_sha256"] = digest(args.chaos)
    def publish():
        args.output.write_text(json.dumps(report(result), indent=2)+"\n")
    print(args.work, flush=True)
    try:
        if args.part in ("cost", "all"):
            for config in PROFILES:
                result["profiles"].append(profile(args, *config))
                publish()
        if args.part in ("faults", "all"):
            result["faults"] = fault_trials(args)
            publish()
    finally:
        for node in aio.NODES:
            node.stop(crash=True)


if __name__ == "__main__":
    main()
