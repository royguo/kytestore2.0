"""Check slow RPC reports, transport correlation and fiber isolation on SPDK AIO."""
import ctypes as c
import re
import socket
import struct
import sys
import time
from pathlib import Path

from aio import require
from crash import HEADER, frame, response


class TraceOptions(c.Structure):
    _fields_ = [(key,c.c_uint64) for key in ("trace_id","max_timeout_ms","force_log")]


def reports(node, event="rpc_slow"):
    return [dict(re.findall(r"(\w+)=([^\s]+)", line))
            for line in node.logs[-1].read_text().splitlines() if f" {event} " in line]


def check_backend_timing(row, owner):
    start = int(row["start_mono_us"])
    submit = int(row["backend_first_submit_mono_ns"]) // 1000
    callback = int(row["backend_last_callback_mono_ns"]) // 1000
    submissions = int(row["backend_submissions"])
    require(submissions > 0 and start <= submit <= callback <= start + int(row["total_us"]) and
            int(row["backend_callback_tid"]) == owner, "invalid SPDK owner or trace boundaries")
    if submissions == 1:
        require(callback - submit == int(row["backend_io_us"]), "single IO trace duration mismatch")


def run(suite):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools/bench_tool"))
    from replica_repair import client, verify

    node = suite.node("slow-trace")
    library = suite.binary.parent / "libkytestore_client.so"
    options = ["--metrics-sample-every=0", "--request-timeout-us=3000000"]
    node.start([("spdk.resume", 1000000, 0, 1, 7, 35000)], extra=options)
    prefix=b"abc"*4096
    for chunk in (84, 85):
        node.put(chunk, prefix)
    # Interleave two bodies on the same Photon owner, then finish in reverse order.
    with node.connect() as a, node.connect() as b:
        for channel, chunk in ((a, 84), (b, 85)):
            channel.sendall(frame(2, chunk, len(prefix), 1, b"d", unique_id=node.unique_id(chunk),
                                  trace_id=chunk, max_timeout_ms=5)[:HEADER.size])
        time.sleep(.055)
        for channel in (b, a):
            channel.sendall(b"d")
            require(response(channel)[0] == 0, "interleaved traced append")
        for trace_id, threshold in ((86, 60000), (87, 0), (0, 1), (88, 2**64-1)):
            a.sendall(frame(7, 84, trace_id=trace_id, max_timeout_ms=threshold))
            require(response(a)[0] == 0, "quiet request failed")
        # Include partial-header delay, exclude the idle time between requests.
        create = frame(1, 86, trace_id=91, max_timeout_ms=5)
        a.sendall(create[:1])
        time.sleep(.035)
        a.sendall(create[1:])
        require(response(a)[0] == 0, "fragmented create failed")
        bad = frame(7, 85, length=1, trace_id=92, max_timeout_ms=5)
        a.sendall(bad[:1])
        time.sleep(.035)
        a.sendall(bad[1:])
        require(response(a)[0] == 1, "invalid Info did not return its original error")

    with client(library, node.port) as (lib, handle):
        exchange = lib.kytestore_client_exchange_trace
        exchange.argtypes, exchange.restype = [TraceOptions], TraceOptions
        prev = exchange(TraceOptions(90, 5))
        try:
            node.arm()
            verify((lib, handle), 84, prefix+b"d")
            node.wait_hit("spdk.resume")
            node.disarm()
        finally:
            require(exchange(prev).trace_id == 90, "caller trace scope was lost")
        verify((lib, handle), 85, prefix+b"d")
        previous = exchange(TraceOptions(101, 60000, 1))
        try:
            verify((lib, handle), 85, prefix+b"d")
        finally:
            exchange(previous)
        verify((lib, handle), 85, prefix+b"d")
        forced = reports(node, "rpc_trace")
        require(len(forced)==1 and forced[0]["trace_id"]=="101" and forced[0]["operation"]=="read" and
                "backend_io_us" in forced[0] and "send_us" in forced[0], f"forced SDK trace: {forced}")

    rows = reports(node)
    by_id = {int(row["trace_id"]): row for row in rows}
    require(len(rows) == len(by_id) and set(by_id) == {84, 85, 90, 91, 92}, f"slow reports {rows}")
    for trace_id, chunk in ((84, 84), (85, 85), (90, 84), (91, 86), (92, 85)):
        row = by_id[trace_id]
        require((row["node_id"], row["disk_id"], int(row["chunk"])) == (node.node_id, node.disk_id, chunk),
                f"wrong coroutine identity {row}")
        require(row["phase"] == "before_send" and int(row["total_us"]) > int(row["max_timeout_ms"])*1000,
                f"threshold or send boundary {row}")
        if trace_id != 92:
            require(int(row["unique_id"]) == node.unique_id(chunk), f"wrong physical instance {row}")
    require(all(int(by_id[i]["receive_us"]) >= 25000 and "backend_io_us" in by_id[i] for i in (84, 85)),
            "body and device time missing")
    for row in (by_id[84], by_id[85], by_id[90], forced[0]):
        check_backend_timing(row, node.process.pid)
    require(int(by_id[90]["io_resume_us"]) >= 25000 and "response_crc_us" in by_id[90], "SDK read timing")
    require(int(by_id[91]["header_us"]) >= 20000 and "journal_io_us" in by_id[91], "Create header and journal timing")
    require(by_id[92]["code"] == "invalid_argument", "traced failure status")
    require(all("disk_id=" in line and "unique_id=" in line for line in node.logs[-1].read_text().splitlines()
                if re.search(r"\[(INFO|ERROR|WARNING) \d+ ms ", line)), "missing structured identity")
    for slot in (8,9):
        packet=bytearray(frame(2,84,len(prefix)+1,1,b"x",unique_id=node.unique_id(84),
                               trace_id=98,max_timeout_ms=60000))
        packet[(slot+1)*8-1]^=1
        with node.connect() as stream:
            stream.sendall(packet[:HEADER.size])
            require(response(stream)[0]==22,"trace metadata escaped the Append header CRC")
    require(node.info(84)[0]==len(prefix)+1,"bad trace header modified the Chunk")
    # Constrain the TCP receive window before SYN. The final frame cannot fit
    # in the kernel send buffer until the client resumes reading.
    large=b"payload!"*(1<<20)
    node.put(93,large)
    with socket.socket() as blocked:
        blocked.settimeout(5)
        blocked.setsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF,65536)
        blocked.connect(("127.0.0.1",node.port))
        target_name=node.node_id.encode()+node.disk_id.encode()
        binding=bytes((len(node.node_id),len(node.disk_id)))+target_name
        blocked.sendall(frame(16,0,0,len(binding),binding))
        require(response(blocked)[0]==0,"bind slow reader")
        blocked.sendall(frame(3,93,0,len(large),trace_id=93,max_timeout_ms=50))
        time.sleep(.2)
        code,received=response(blocked)
        require(code==0 and received==large,"slow reader lost verified bytes")
    sent=[r for r in reports(node) if r["trace_id"]=="93"]
    require(len(sent)==1 and sent[0]["phase"]=="before_send" and int(sent[0]["total_us"])>50000,
            f"no pre-response report for a backpressured socket: {sent}")
    check_backend_timing(sent[0], node.process.pid)
    wire = [r for r in reports(node, "rpc_wire") if r["wire_id"] == "93"]
    require(len(wire) == 1 and wire[0]["frame_complete"] == "1" and wire[0]["transport"] == "TCP" and
            wire[0]["tag"] == sent[0]["tag"] and int(wire[0]["tx_bytes"]) == len(large) + HEADER.size and
            int(wire[0]["elapsed_us"]) >= int(sent[0]["total_us"]), "missing full delayed reply wire trace")
    require(int(sent[0]["backend_submissions"]) > 1, "missing submissions on a multi-block read")
    node.stop()
    # Forward the same trace from an install RPC to the donor view and its reads.
    node.start([("spdk.resume", 1000000, 0, 1, 7, 35000)], extra=options)
    replica=95
    node.ok(1, replica, len(prefix))
    node.ok(2, replica, 0, len(prefix), prefix)
    node.finalize(replica, len(prefix), 1, 0)
    target=suite.node("slow-trace-install")
    plan=target.root/"topology"
    plan.write_text(f"{replica} {len(prefix)} {len(prefix)} sealed 0 replica - "
                    f"127.0.0.1 {node.port} {replica} - 1 - {node.node_id} {node.disk_id}\n")
    target.start([("journal.sync", 1000000, 0, 1, 7, 0)], extra=[*options,f"--mock-repair-topology={plan}"])
    node.arm()
    with target.connect() as stream:
        repair=struct.pack("!4Q", 2, 0, 0, 3000000)
        stream.sendall(frame(1 << 56 | 11, replica, 0, len(repair), repair, trace_id=95, max_timeout_ms=5))
        code, receipt=response(stream)
        require(code==0 and struct.unpack("!3Q",receipt)[2]==1, f"failed trace install {code} {receipt!r}")
    node.disarm()
    require(target.ok(3,replica,0,len(prefix))==prefix,"traced repair changed donor bytes")
    for cs, op in ((node,"read"),(target,"repair")):
        expected=cs.unique_id(replica)
        timed=[r for r in reports(cs) if r["operation"]==op and r["trace_id"]=="95"]
        require(timed and all(r["disk_id"]==cs.disk_id and int(r["unique_id"])==expected for r in timed),
                f"repair trace lost at {op}: {timed}")
    # The native journal helper must carry the originating request identity even on failure.
    target.arm()
    with target.connect() as stream:
        stream.sendall(frame(1, 96, trace_id=96, max_timeout_ms=60000))
        require(response(stream)[0]==12,"failed sync must preserve OutcomeUnknown")
    target.disarm()
    journal=[line for line in target.logs[-1].read_text().splitlines() if "fault_hit site=journal.sync" in line]
    require(len(journal)==1 and "trace_id=96 " in journal[0] and f"disk_id={target.disk_id} " in journal[0]
            and re.search(r"unique_id=[1-9]\d* ",journal[0]),f"lost helper identity: {journal}")
    target.stop()
    node.stop()
    suite.record("rpc_slow_tracing", slow_calls=len(rows), quiet_calls=4, client_trace=90, interleaved=[84, 85], backpressure_trace=93, repair_trace=95, journal_trace=96)
