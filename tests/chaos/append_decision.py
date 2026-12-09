"""Three independent CS processes. The test owns the durable seal decisions and byte oracle."""
import struct
import time

from aio import PAYLOAD, PAGE, pattern, require
from crash import LAYOUT_VERSION, seal_fields, HEADER, crc, exact, frame, response_with_offset

INTERNAL = 1 << 56


def info(node, chunk):
    fields = struct.unpack("!32Q", node.ok(7, chunk))
    return dict(eof=fields[0], axes=fields[2], sn=fields[4], flags=fields[5],
                readable=fields[7], revision=fields[8], size=fields[9], reasons=fields[11],
                uid=fields[13], pages=[(fields[i], fields[i+1]) for i in range(14, 14+2*fields[12], 2)])


def seal(node, chunk, size, revision, uid, timestamp=53):
    body = seal_fields(revision, timestamp, uid)
    with node.connect() as stream:
        stream.sendall(frame(15, chunk, size, len(body), body))
        return response_with_offset(stream)[:2]


def append_receipt(stream):
    header = exact(stream, HEADER.size)
    magic, code, prefix, assigned, length, tag, checksum, cause, _, _ = HEADER.unpack(header)
    body = exact(stream, length)
    require(tag == 1 and magic == int.from_bytes(frame(7, 1)[:8], "big") and
            checksum == crc(header[:48]+bytes(8)+header[56:]+body), "invalid append reply")
    chunk, eof, uid, names = struct.unpack_from("!4Q", body)
    n = names & 0xffffffff
    require(prefix > 32+n and n and uid, "missing physical receipt identity")
    return code, cause, chunk, eof, assigned


def run(suite):
    a, b, c = [suite.node("decision-"+i) for i in "abc"]
    topology = suite.root / "decision-topology"
    rev, capacity = 11, 1 << 20
    common = ["--request-timeout-us=3000000", "--tail-cache-mib=0"]
    target_opts = common + [f"--mock-repair-topology={topology}"]
    prefix = pattern(suite.seed, 401, PAYLOAD+101)
    data = prefix + pattern(suite.seed, 402, 2*PAYLOAD+29)
    cut, end = len(prefix), len(data)
    sizes = {91: cut, 92: end, 93: end, 94: 0, 95: cut, 96: end}
    try:
        a.start(extra=common)
        b.start(extra=common)
        def publish_topology():
            topology.write_text("".join(
                f"{chunk} {size} {capacity} sealed 53 replica - 127.0.0.1 {a.port} {chunk} - {rev} - {a.node_id} {a.disk_id}\n"
                for chunk, size in sizes.items()))
        publish_topology()
        c.start([("spdk.write_complete", 1000000, 0, 1, 7, 0)], target_opts)
        uids = {}
        for node in (a, b, c):
            for chunk in sizes:
                node.ok(1, chunk, capacity)
                # First append has already been acknowledged by the application on every replica.
                if chunk != 94:
                    node.ok(2, chunk, 0, cut, prefix)
                uids[node, chunk] = info(node, chunk)["uid"]
                if node != c or chunk in (95, 96):
                    start = 0 if chunk == 94 else cut
                    node.ok(2, chunk, start, end-start, data[start:])
        # A rejected header must produce a receipt before a single body byte is sent.
        before = info(c, 91)
        with c.connect() as stream:
            request = c.append_frame(91, cut+1, PAGE, b"x"*PAGE)
            stream.sendall(request[:HEADER.size])
            require(append_receipt(stream)[:4] == (16, 0, 91, cut), "late or incorrect mismatch")
            stream.sendall(request[HEADER.size:])
            c.ok(7, 91, stream=stream)
        require(c.call(2|(1<<9),91)[0] == 26, "obsolete automatic offset mode accepted")
        require(c.call(15, 91, cut)[0] == 1, "Seal accepted a missing decision and UID")
        stale_uid = 1 if uids[c, 91] != 1 else 2
        require(c.call(4, 91, cut, unique_id=stale_uid)[0] == 4, "Sync accepted a stale UID")
        require(before == info(c, 91), "rejected requests changed durable evidence")
        c.ok(4, 91, cut, unique_id=uids[c, 91])
        # All physical pages persisted, then the device reported an ambiguous completion.
        c.arm()
        with c.connect() as stream:
            stream.sendall(c.append_frame(93, cut, end-cut, data[cut:]))
            require(append_receipt(stream)[:4] == (12, 7, 93, cut), "lost ambiguous device cause")
        c.disarm()
        c.configure(chunk_meta_checkpoint_interval_us=50000)
        uncertain_sn=info(c,93)["sn"]
        until=time.monotonic()+5
        while c.checkpoint_head()[0] < uncertain_sn:
            require(time.monotonic()<until, "pending write never reached checkpoint")
            time.sleep(.02)
        c.stop(crash=True)
        c.start(extra=target_opts)
        require(info(c, 93)["flags"] & 4 and c.ok(3, 93, 0, cut) == prefix and
                c.call(3, 93, cut, 1)[0] == 17, "uncertain tail exposed after crash")

        for chunk, size in sizes.items():
            for node in (a, b, c):
                uid = uids[node, chunk]
                status = seal(node, chunk, size, rev, uid)
                if node == c and chunk == 92:
                    require(status == (32, cut), f"missing suffix receipt {status}")
                    observed = info(c, chunk)
                    require((observed["reasons"], observed["size"], observed["readable"]) == (8, end, cut),
                            f"missing persisted repair range {observed}")
                else:
                    require(status == (0, size), f"seal {chunk}/{size}: {status}")
        c.stop(crash=True)
        c.start(extra=target_opts)
        require(seal(c, 92, end, rev, uids[c, 92]) == (32, cut), "lost pending repair")
        # Verify the immutable prefix of a shared data page, then fetch only the affected window.
        repair = struct.pack("!4Q", 3, 0, 0, 3000000)
        receipt = c.ok(INTERNAL|11, 92, 0, len(repair), repair)
        uid, verified, published = struct.unpack("!3Q", receipt)
        require((uid, verified, published) == (uids[c, 92], end-PAYLOAD, 1), "suffix repair did not verify in place")
        require(seal(c, 92, cut, rev+1, uid)[0] == 4, "accepted conflicting authority")
        for node in (a, b, c):
            node.stop(crash=True)
            node.start(extra=target_opts if node == c else common)
            if node == a:
                publish_topology()
            for chunk, size in sizes.items():
                current = info(node, chunk)
                require((current["eof"], current["readable"], current["revision"], current["axes"], current["reasons"])
                        == (size, size, rev, 1, 0), f"unrecovered seal: {current}")
                require(node.ok(3, chunk, 0, size) == data[:size] and node.call(3, chunk, size, 1)[0] == 17,
                        "seal exposed incorrect bytes")
                require(seal(node, chunk, size, rev, uids[node, chunk]) == (0, size), "non-idempotent seal")
                with node.connect() as stream:
                    descriptor = struct.unpack("!8Q", node.ok(INTERNAL|10, chunk, stream=stream))
                    require(descriptor[1] == size and descriptor[-1] == rev, "repair source exposes wrong version or EOF")
                    if size:
                        require(node.ok(INTERNAL|3, chunk, 0, size,stream=stream) == data[:size], "source prefix mismatch")
        # A confirmed read CRC records its exact page. Maintainer repairs the same physical instance.
        c.stop()
        # Each chunk uses different local page context but shares the test payload;
        # select the physical page by its UID-bound CRC.
        def corrupt_selected(image):
            start = 0
            fragment = data[PAYLOAD:2*PAYLOAD]
            while True:
                pos = image.find(fragment, start)
                require(pos >= 14, "could not locate replica page")
                page = bytes(image[pos-14:pos-14+PAGE])
                if crc(struct.pack("<4Q", LAYOUT_VERSION, 96, uids[c, 96], 1)+page[4:]) == struct.unpack_from("<I", page)[0]:
                    image[pos+19] ^= 1
                    return
                start = pos+len(fragment)
        c.mutate(corrupt_selected)
        c.start(extra=target_opts)
        require(c.call(3, 96, PAYLOAD, 1)[0] == 22, "bad page returned bytes")
        damaged = info(c, 96)
        require(damaged["pages"] == [(1, 1)] and damaged["reasons"] == 1 and
                c.ok(3, 96, 0, 20) == data[:20], f"incorrect damage range {damaged}")
        c.configure(scrub_interval_us=2000, repair_retry_interval_us=1000000)
        until = time.monotonic()+8
        while info(c, 96)["reasons"]:
            require(time.monotonic() < until, "page repair failed to converge")
            time.sleep(.02)
        final = info(c, 96)
        require(final["uid"] == uids[c, 96] and final["axes"] == 1 and c.ok(3, 96, 0, end) == data,
                "page repair published incorrect instance or bytes")
        c.ok(5, 95, unique_id=c.unique_id(95))
        c.wait_reclaimed(95)
        c.ok(1, 95, capacity)
        require(seal(c, 95, cut, rev, uids[c, 95])[0] == 4 and info(c, 95)["axes"] == 0,
                "delayed seal modified a new local instance")
        # Crash between the durable decision and footer. After restart the old physical suffix
        # is inaccessible even before the maintainer completes the interrupted publication.
        c.stop()
        c.start([("seal.after_decision",1000000,0,1,7,0)],target_opts)
        c.put(97,data)
        instance=info(c,97)["uid"]
        c.arm()
        require(seal(c,97,cut,rev,instance)[0] == 12, "interrupted seal reported success")
        c.disarm()
        c.stop(crash=True)
        c.start(extra=target_opts)
        require(info(c,97)["eof"] == cut and c.ok(3,97,0,cut) == prefix and c.call(3,97,cut,1)[0] == 17,
                "pre-footer restart exposed tentative bytes")
        until=time.monotonic()+12
        while info(c,97)["axes"] != 1:
            require(time.monotonic()<until, "maintainer did not resume durable seal intent")
            time.sleep(.1)
        suite.record("authoritative_append_and_seal", interrupted_seal_completed=True, replicas=3, decisions=len(sizes), confirmed_prefix=cut,
                     final_size=end, verified_suffix_bytes=verified, repaired_pages=damaged["pages"],
                     early_mismatch=True, completed_before_device_error=True, restart_verified=True)
    finally:
        for node in (a, b, c):
            if node.process and node.process.poll() is None:
                node.stop(crash=True)
