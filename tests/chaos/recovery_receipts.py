"""Per-Chunk recovery deadlines and mutation receipts on private SPDK AIO images."""
import ctypes as c
import mmap
import struct
import time

from aio import PAGE, PAYLOAD, pattern, require
from crash import frame, response_with_offset, seal_fields
from append_decision import INTERNAL, info
from replica_repair import client

UNKNOWN_EOF = (1 << 64) - 1


class SealReceipt(c.Structure):
    _fields_ = [(k, c.c_uint64) for k in ("size", "revision", "time", "eof", "uid")] + [
        ("replied", c.c_uint32)]


class ClientError(c.Structure):
    _fields_ = [("message", c.c_char * 252), ("cause", c.c_uint32)]


def bind_seal(lib):
    function = lib.kytestore_chunk_seal
    function.argtypes = [c.c_void_p]+[c.c_uint64]*5+[c.POINTER(SealReceipt), c.POINTER(ClientError)]
    return function


def startup(suite):
    data = pattern(suite.seed, 401, 11 * PAYLOAD + 13)
    witness = b"independent foreground bytes"
    for stage, site, depth in (("open", "spdk.handle_open_delay", 4),
                               ("header", "aio.target_read_delay", 4),
                               ("writable_data", "aio.target_read_error", 4),
                               ("writable_data", "aio.hang", 4),
                               ("writable_data", "aio.hang", 1)):
        node = suite.node(f"recovery-{stage}-{site}-{depth}")
        node.start()
        node.ok(1, 1, 1 << 20)
        node.ok(2, 1, 0, len(data), data)
        if stage != "open":
            node.put(2, witness)
        node.stop(crash=True)
        with node.image.open("rb") as disk, mmap.mmap(disk.fileno(), 0, access=mmap.ACCESS_READ) as image:
            first = node.locate(image, data[:64])
            if stage in ("open", "header"):
                physical = first - PAGE
                require(image[physical:physical+8] == b"KYTECHNK" and
                        struct.unpack_from("<QQ", image, physical+16) == (1, node.uids[1]), "header identity")
            else:
                physical = node.locate(image, data[2*PAYLOAD:2*PAYLOAD+64])
        finite = site == "aio.target_read_error"
        hits = 3 if finite else 1
        try:
            node.start([(site, 1000000, 0, hits, 7, 850000 if site.endswith("delay") else 0)],
                       [f"--io-depth={depth}", f"--max-open-handles={depth}", "--recovery-io-timeout-us=150000"],
                       arm_on_start=True, fault_read_offset=physical)
            node.wait_hit(site, hits)
            state = info(node, 1)
            prefix = 2*PAYLOAD if stage == "writable_data" else 0
            require(state["axes"] == 4 and state["flags"] & 8 and state["reasons"] & 16 and
                    state["readable"] == prefix, f"wrong isolated range {state}")
            require(node.call(2, 1, state["eof"], 1, b"x")[0] == 20 and
                    node.call(3, 1, prefix, 1)[0] == 17, "published unverified suffix or reopened writer")
            if depth > 1:
                if stage == "open":
                    node.put(2, witness)
                if prefix:
                    require(node.ok(3, 1, 0, prefix) == data[:prefix], "verified prefix unavailable")
                node.ok(2, 2, len(witness), 1, b"!")
                require(node.ok(3, 2, 0, len(witness)+1) == witness+b"!", "healthy peer IO blocked")
            if site.endswith("delay"):
                require("recovery_io_late_completion" not in node.logs[-1].read_text(),
                        "RPC service waited for the delayed completion")
                until = time.monotonic() + 9
                while info(node, 1)["axes"] != 0:
                    require(time.monotonic() < until, "valid target did not reopen after recheck")
                    time.sleep(.03)
                require("recovery_io_late_completion" in node.logs[-1].read_text(), "detached IO not released")
            node.stop(crash=site == "aio.hang")
            node.start()
            until = time.monotonic() + 9
            while info(node, 1)["axes"] != 0:
                require(time.monotonic() < until, "pending target did not recover after restart")
                time.sleep(.03)
            require(node.ok(3, 1, 0, len(data)) == data, "recheck changed target bytes")
            expected = witness + (b"!" if depth > 1 else b"")
            require(node.ok(3, 2, 0, len(expected)) == expected, "witness changed across restart")
            suite.record("startup_io_isolation", stage=stage, site=site, depth=depth, verified_end=prefix,
                         attempts=hits, witness_io=depth>1, restart_verified=True)
        finally:
            node.stop(crash=site == "aio.hang" and node.process is not None)


def damaged_prefix(suite):
    node = suite.node("recovery-crc-and-timeout")
    data = pattern(suite.seed, 405, 4*PAYLOAD)
    node.start()
    try:
        node.ok(1, 1, 1 << 20)
        node.ok(2, 1, 0, len(data), data)
        node.stop(crash=True)
        with node.image.open("r+b") as disk, mmap.mmap(disk.fileno(), 0) as image:
            bad = node.locate(image, data[:64])
            blocked = node.locate(image, data[2*PAYLOAD:2*PAYLOAD+64])
            image[bad] ^= 1
            image.flush()
        for restart in range(2):
            if restart:
                node.start()
            else:
                node.start([("aio.hang", 1000000, 0, 1, 7, 0)], ["--recovery-io-timeout-us=150000"],
                           arm_on_start=True, fault_read_offset=blocked)
            state = info(node, 1)
            require(state["axes"] == 4 and state["pages"] == [(0, 1)] and state["reasons"] & 16 and
                    state["readable"] == 2*PAYLOAD and not (state["flags"] & 8), f"lost permanent CRC evidence {state}")
            require(node.call(3, 1, 0, 1)[0] == 22 and node.ok(3, 1, PAYLOAD, PAYLOAD) == data[PAYLOAD:2*PAYLOAD],
                    "isolated prefix returned incorrect bytes")
            node.stop(crash=not restart)
        suite.record("startup_crc_and_timeout", unsealed=True, damaged_page=0, verified_page=1,
                     retained_after_restart=True)
    finally:
        node.stop(crash=node.process is not None)


def stale_seal(suite):
    node = suite.node("seal-stale-instance")
    data = b"same length on both instances"
    node.start()
    try:
        node.put(1, data)
        old = node.uids[1]
        decision = seal_fields(23, 723, old)
        node.ok(INTERNAL | 15, 1, len(data), len(decision), decision)
        before = info(node, 1)
        node.ok(INTERNAL | 15, 1, len(data), len(decision), decision)
        require(info(node, 1) == before, "idempotent Seal changed SN or disposition")
        node.ok(5, 1, unique_id=old)
        node.wait_reclaimed(1)
        node.put(1, data)
        new = node.uids[1]
        require(new != old, "recreation reused local UID")
        for attempt in range(2):
            if attempt:
                node.stop(crash=True)
                node.start()
            before = info(node, 1)
            require(before["axes"] == 0 and before["uid"] == new and before["eof"] == len(data), "wrong replacement")
            for source in (0, INTERNAL):
                require(node.call(source | 15, 1, len(data), len(decision), decision)[0] == 4,
                        "retired seal decision mutated the new instance")
                require(node.call(source | 15, 1, len(data))[0] == 1, "Seal accepted a missing decision")
                require(node.call(source | 4, 1, len(data), unique_id=old)[0] == 4,
                        "Sync accepted the previous incarnation at the same EOF")
                node.ok(source | 4, 1, len(data), unique_id=new)
            require(info(node, 1) == before, "delayed seals modified the replacement")
        node.ok(2, 1, len(data), 1, b"!")
        require(node.ok(3, 1, 0, len(data)+1) == data+b"!", "replacement lost writability")
        suite.record("stale_seal_instance", same_eof=True, stale_code=4, missing_decision_code=1,
                     original_replay_idempotent=True, restart_verified=True)
    finally:
        node.stop()


def lost_freeze_reply(suite):
    node = suite.node("lost-freeze-reply")
    data = pattern(suite.seed, 424, 3*PAYLOAD+31)
    epoch, recovery = 7, 101
    node.start([("rpc.send_error", 1000000, 0, 1, 7, 0)])
    try:
        node.put(1, data)
        uid = node.uids[1]
        fields = seal_fields(0, 0, uid, epoch, recovery)
        request = frame(INTERNAL | 15, 1, 0, len(fields), fields, seal_mode=1)
        with node.connect() as stream:
            node.arm()
            stream.sendall(request)
            node.wait_hit("rpc.send_error")
            try:
                require(stream.recv(1) == b"", "lost freeze reply leaked a success receipt")
            except ConnectionResetError:
                pass
        node.disarm()
        before = info(node, 1)
        require(before["axes"] == 3 and before["eof"] == len(data), "freeze missing after lost reply")
        node.stop(crash=True)
        node.start()
        with node.connect() as stream:
            stream.sendall(request)
            code, observed, reply = response_with_offset(stream)
        require((code, observed) == (0, len(data)) and struct.unpack_from("!2Q", reply, len(reply)-16) == (epoch, recovery),
                "replayed freeze returned different identity or EOF")
        require(info(node, 1)["sn"] == before["sn"], "idempotent replay appended another lifecycle record")
        require(node.call(2, 1, len(data), 1, b"!")[0] == 34 and node.ok(3, 1, 0, len(data)) == data,
                "late Append or wrong bytes after replay")
        cut = PAYLOAD+9
        final = seal_fields(8, 825, uid, epoch, recovery)
        node.ok(INTERNAL | 15, 1, cut, len(final), final)
        node.stop(crash=True)
        node.start()
        node.ok(INTERNAL | 15, 1, cut, len(final), final)
        require(node.ok(3, 1, 0, cut) == data[:cut] and node.call(3, 1, cut, 1)[0] == 17,
                "authoritative prefix changed after second crash")
        suite.record("lost_freeze_reply", frozen_eof=len(data), sealed_eof=cut, restarts=2)
    finally:
        node.stop()


def receipts(suite):
    damaged_prefix(suite)
    stale_seal(suite)
    lost_freeze_reply(suite)
    library = suite.binary.parent / "libkytestore_client.so"
    data = pattern(suite.seed, 423, 3*PAYLOAD)
    for site in ("spdk.trim", "spdk.flush", "rpc.send_error"):
        node = suite.node("receipt-"+site)
        node.start([(site, 1000000, 0, 1, 7, 0)])
        try:
            node.put(1, data)
            uid = node.uids[1]
            if site != "rpc.send_error":
                with node.image.open("rb") as disk, mmap.mmap(disk.fileno(), 0, access=mmap.ACCESS_READ) as image:
                    pos = node.locate(image, data[PAYLOAD:PAYLOAD+64])
                    original = image[pos:pos+PAGE]
            with client(library, node.port) as (lib, handle):
                seal_rpc = bind_seal(lib)
                lib.kytestore_chunk_trim.argtypes = [c.c_void_p]+[c.c_uint64]*4+[c.POINTER(ClientError)]
                receipt, error = SealReceipt(), ClientError()
                def seal(instance):
                    return seal_rpc(handle,1,len(data),3,723,instance,c.byref(receipt),c.byref(error))
                require(seal(uid ^ 1) == 4 and receipt.replied == 1 and receipt.eof == UNKNOWN_EOF,
                        "verified stale-instance rejection lost its receipt")
                if site == "rpc.send_error":
                    node.arm()
                    code = seal(uid)
                    node.wait_hit(site)
                    node.disarm()
                    require(code == 12 and not receipt.replied and receipt.eof == UNKNOWN_EOF,
                            "lost response yielded a verified Seal receipt")
                    require(seal(uid) == 0 and receipt.replied and receipt.eof == len(data), "seal replay failed")
                    suite.record("seal_receipts", stale_replied=True, lost_code=code, replay_eof=receipt.eof)
                    continue
                require(seal(uid) == 0, "seal preparation failed")
                node.arm()
                code = lib.kytestore_chunk_trim(handle,1,uid,PAYLOAD,PAYLOAD,c.byref(error))
                node.wait_hit(site)
                node.disarm()
                uncertain = site == "spdk.flush"
                require((code, error.cause) == ((12, 7) if uncertain else (7, 0)),
                        f"wrong Trim receipt {code}/{error.cause}: {error.message!r}")
                require(info(node, 1)["axes"] == 9, "SPDK device failure did not isolate replica")
                node.stop()
                with node.image.open("rb") as disk:
                    disk.seek(pos)
                    require(disk.read(PAGE) == (bytes(PAGE) if uncertain else original), "unexpected physical Trim outcome")
                suite.record("trim_receipts", site=site, code=code, cause=error.cause, physical_zero=uncertain)
        finally:
            node.stop()
