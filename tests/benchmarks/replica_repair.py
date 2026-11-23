#!/usr/bin/env python3
"""Two SPDK AIO processes, a mock topology client, and the real internal repair RPC."""
import argparse
import concurrent.futures
import contextlib
import ctypes as c
import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import statistics
import struct
import subprocess
import sys
import tempfile
import threading
import time

TESTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TESTS / "experiments"))
from maintenance_scheduler import aio, open_client

MIB = 1 << 20
PAGE = aio.PAYLOAD
INTERNAL = 1 << 56


@contextlib.contextmanager
def client(library, port):
    lib, handle = open_client(library, port)
    lib.kytestore_chunk_append.argtypes = [c.c_void_p, c.c_uint64, c.c_uint64, c.c_uint64, c.c_void_p, c.c_uint64, c.c_void_p]
    try:
        yield lib, handle
    finally:
        lib.kytestore_client_close(handle)


def append(connection, chunk, uid, data):
    lib, handle = connection
    error = c.create_string_buffer(256)
    for offset in range(0, len(data), 4*MIB):
        part = data[offset:offset+4*MIB]
        if lib.kytestore_chunk_append(handle, chunk, uid, offset, part, len(part), error):
            raise RuntimeError(f"Append {offset}: {error.value!r}")


def verify(connection, chunk, data, start=0):
    lib, handle = connection
    dst = c.create_string_buffer(min(4*MIB, len(data)))
    count, error = c.c_uint64(), c.create_string_buffer(256)
    for pos in range(0, len(data), len(dst)):
        part = data[pos:pos+len(dst)]
        result = lib.kytestore_chunk_read_into(handle, chunk, start+pos, dst, len(part), c.byref(count), error)
        aio.require(result == 0 and count.value == len(part) and dst.raw[:len(part)] == part,
                    f"read oracle mismatch at {start+pos}: {result} {error.value!r}")


def info(node, chunk):
    uid, eof, seal, axes, capacity, flags, _ = struct.unpack_from("!7Q", node.ok(INTERNAL | 12, chunk))
    return uid, eof, seal, aio.disposition_summary(axes), capacity, flags


def foreground(library, node, stop, ready, kind, chunk):
    samples = []
    with client(library, node.port) as connection:
        lib, handle = connection
        error = c.create_string_buffer(256)
        uid = node.unique_id(chunk)
        ready.set()
        while not stop.is_set():
            sequence = len(samples)
            block = struct.pack("<Q", sequence) * 512 if kind == "append" else b"F" * 4096
            before = time.monotonic_ns()
            if kind == "append":
                code = lib.kytestore_chunk_append(handle, chunk, uid, sequence * 4096, block, 4096, error)
                aio.require(code == 0, f"foreground append {sequence}: {code} {error.value!r}")
            else:
                verify(connection, chunk, block)
            samples.append((time.monotonic_ns() - before) / 1000)
        if kind == "append":
            for first in range(0, len(samples), 256):
                blocks = b"".join(struct.pack("<Q", seq) * 512
                                  for seq in range(first, min(first + 256, len(samples))))
                verify(connection, chunk, blocks, first * 4096)
    samples.sort()
    aio.require(samples, f"foreground {kind} did not run")
    return {"count": len(samples), "p50_us": statistics.median(samples),
            "p99_us": samples[math.ceil(len(samples)*.99)-1], "max_us": samples[-1]}


def control(ut, target, chunk, kind, first=0, count=0):
    args = [ut, "--case", "replica_control", target.port, chunk, kind, first, count]
    p = subprocess.run(list(map(str,args)), capture_output=True, text=True, timeout=55, check=True)
    match = re.search(r"REPAIR (\d+) (\d+) (\d+) (\d+) (\d+) (.*)", p.stdout)
    aio.require(match, f"missing repair receipt: {p.stdout} {p.stderr}")
    code, verified, new_uid, published, us = map(int, match.groups()[:5])
    return dict(code=code, verified=verified, uid=new_uid, published=published, us=us, detail=match[6])


def ec_shards(length):
    # Independent polynomial oracle. bytes.translate performs the per-byte multiply in C.
    def mul(a,b):
        r=0
        for i in range(8):
            if (b>>i)&1:
                r ^= a<<i
        for i in range(14,7,-1):
            if (r>>i)&1:
                r ^= 0x11d<<(i-8)
        return r
    data=[hashlib.shake_256(bytes([i,61])).digest(length) for i in range(6)]
    for row in range(6,9):
        parity=0
        for column in range(6):
            factor=next(x for x in range(1,256) if mul(row^column,x)==1)
            table=bytes(mul(factor,x) for x in range(256))
            parity ^= int.from_bytes(data[column].translate(table),"little")
        data.append(parity.to_bytes(length,"little"))
    return data


def whole_with_foreground(ut, target, library, chunk, kind):
    witnesses = (33, 33)
    if kind == "append":
        witnesses = (1000000 + 2*chunk, 1000001 + 2*chunk)
        for witness in witnesses:
            target.ok(1, witness, 128*MIB)
    samples = []
    receipt = None
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        for measuring_repair, witness in enumerate(witnesses):
            stop, ready = threading.Event(), threading.Event()
            worker = pool.submit(foreground, library, target, stop, ready, kind, witness)
            try:
                aio.require(ready.wait(5), "foreground failed to start")
                if measuring_repair:
                    receipt = control(ut, target, chunk, 1)
                else:
                    time.sleep(.35)
            finally:
                stop.set()
            samples.append(worker.result())
    if kind == "append":
        for witness in witnesses:
            target.ok(5, witness, unique_id=target.unique_id(witness))
    return receipt, samples[0], samples[1]


def ec_trial(source,target,library,ut,topology,start_target,mib,rounds,foreground_io):
    length=mib*MIB+19
    shards=ec_shards(length)
    target_shard,sealed_at=2,1700000001
    def flags(index):
        return (2<<8) | ((index+1)<<16)
    peers=[]
    for index in (0,1,3,5,7,8):
        chunk=500+index
        source.ok(1,chunk,length,flags(index))
        with client(library,source.port) as session:
            append(session,chunk,source.unique_id(chunk),shards[index])
        source.finalize(chunk,length,1,sealed_at)
        peers.append((chunk,index))
    results=[]
    for trial in range(rounds):
        target_id=701+trial
        target.ok(1,target_id,length,flags(target_shard))
        with client(library,target.port) as session:
            append(session,target_id,target.unique_id(target_id),shards[target_shard])
        uid=info(target,target_id)[0]
        target.finalize(target_id,length,1,sealed_at)
        topology.write_text("".join(
            f"{target_id} {length} {length} sealed {sealed_at} ec_6_3 {target_shard} 127.0.0.1 {source.port} {chunk} {index} 1 - {source.node_id} {source.disk_id}\n"
            for chunk,index in peers))
        target.stop()
        target.corrupt_pages(target_id,uid,shards[target_shard],(1,3))
        start_target()
        target.observe_corrupt_pages(target_id,(1,3))
        page=control(ut,target,target_id,0,1,1)
        aio.require(page["code"]==0 and page["verified"]==PAGE, str(page))
        with client(library,target.port) as session:
            verify(session,target_id,shards[target_shard][PAGE:2*PAGE],PAGE)
        full,alone,concurrent_io=whole_with_foreground(ut,target,library,target_id,foreground_io)
        aio.require(full["code"]==0 and full["published"] and full["verified"]==length, str(full))
        with client(library,target.port) as session:
            verify(session,target_id,shards[target_shard])
        state=info(target,target_id)
        aio.require(state[3]==1 and state[2]==sealed_at, "sealed replacement footer/state mismatch")
        if trial+1==rounds:
            target.stop(crash=True)
            start_target()
            aio.require(info(target,target_id)==state, "sealed replacement changed after restart")
            with client(library,target.port) as session:
                verify(session,target_id,shards[target_shard])
        results.append({"ec_round":trial+1,"state":"sealed","shard_bytes":length,"source_shards":6,"page_us":page["us"],
                        "whole_us":full["us"],"mib_s":length/MIB/(full["us"]/1e6),
                        "foreground_alone":alone,"foreground_with_repair":concurrent_io})
    return results


def trimmed_source_trial(source, target, library, ut, topology, start_target):
    chunk, length, sealed_at = 810, 3 * PAGE + 19, 1700000000
    old = hashlib.shake_256(b"destination before failed repair").digest(length)
    for node, data in ((source, bytes(length)), (target, old)):
        node.ok(1, chunk, length)
        with client(library, node.port) as session:
            append(session, chunk, node.unique_id(chunk), data)
    source.finalize(chunk,length,1,sealed_at)
    source.ok(6, chunk, PAGE, PAGE, unique_id=source.unique_id(chunk))
    uid = info(target, chunk)[0]
    target.ok(INTERNAL|9, chunk, length, uid)
    from append_decision import seal
    aio.require(seal(target, chunk, length, 1, uid, sealed_at) == (32, length), "target did not retain seal decision")
    topology.write_text(f"{chunk} {length} {length} sealed {sealed_at} replica_1 - "
                        f"127.0.0.1 {source.port} {chunk} - 1 - {source.node_id} {source.disk_id}\n")
    target.stop()
    start_target()
    failed = control(ut, target, chunk, 1)
    aio.require(failed["code"] == 22 and not failed["published"], str(failed))
    state = info(target, chunk)
    aio.require(state[0] == uid and state[3] == 2, str(state))
    with client(library, target.port) as session:
        verify(session, chunk, old)
    return {"trimmed_source": True, "code": failed["code"], "old_verified_bytes": length}


def run(build, root, mib, rounds, crash_points, window, rate, ec_mib, foreground_io):
    ut = build/"kytestore_ut"
    server, library = build/"kytestore_chunkserver", build/"libkytestore_client.so"
    topology = root/"topology"
    topology.touch()
    image_bytes = (max(3*mib,6*ec_mib)+80)*MIB
    cpu = sorted(os.sched_getaffinity(0))
    source = aio.AioServer(root/"source", server, 17, image_bytes)
    target = aio.AioServer(root/"target", server, 19, image_bytes)
    target.cpu = cpu[min(1,len(cpu)-1)]
    def prefix(site="-"):
        target.command_prefix = [] if site=="-" else [str(ut), "--case", "replica_target", site]
    prefix()
    opts = ["--scrub-interval-us=0", "--request-timeout-us=5000000", "--metrics-interval-seconds=30", f"--repair-window-pages={window}"]
    def start_target():
        target.start(extra=[*opts,f"--mock-repair-topology={topology}",f"--repair-io-mib-per-second={rate}"])
    results = []
    try:
        source.start(extra=opts)
        start_target()
        if foreground_io == "read":
            target.ok(1,33,8192)
            target.ok(2,33,0,4096,b'F'*4096)
        length=mib*MIB+19
        original=hashlib.shake_256(b"old chunk").digest(length)
        correct=hashlib.shake_256(b"authoritative source").digest(length)
        for trial,site in enumerate(["-"]*rounds + (["repair.before_replace_pause","repair.after_replace_pause"] if crash_points else [])):
            chunk=900+trial
            for node,data in [(source,correct),(target,original)]:
                node.ok(1,chunk,length)
                with client(library,node.port) as connection:
                    append(connection,chunk,node.unique_id(chunk),data)
            old_uid=info(target,chunk)[0]
            target.finalize(chunk,length,1,0)
            source.finalize(chunk,length,1,0)
            topology.write_text(f"{chunk} {length} {length} sealed 0 replica_1 - 127.0.0.1 {source.port} {chunk} - 1 - {source.node_id} {source.disk_id}\n")
            target.stop()
            last_page=(length-1)//PAGE
            target.corrupt_pages(chunk,old_uid,original,(1,last_page))
            start_target()
            target.observe_corrupt_pages(chunk,(1,last_page))
            if trial==0:
                fields=struct.pack("!4Q",1,0,0,30000000)
                aio.require(target.call(INTERNAL|11,chunk,old_uid,len(fields),fields)[0]==1,
                            "Repair accepted a nonzero reserved header offset")
                aio.require(source.call(INTERNAL|10,chunk,old_uid)[0]==1,
                            "OpenReplica accepted a nonzero reserved header offset")
            with source.connect() as view:
                source.ok(INTERNAL|10,chunk,stream=view)
                aio.require(source.call(2,chunk,length,1,b'z')[0]==8, "view did not freeze source writes")
            page=control(ut,target,chunk,0,1,1)
            aio.require(page["code"]==0 and page["verified"]==PAGE and page["uid"]==old_uid and not page["published"], str(page))
            with client(library,target.port) as connection:
                verify(connection,chunk,original[:PAGE])
                verify(connection,chunk,correct[PAGE:2*PAGE],PAGE)
                verify(connection,chunk,original[2*PAGE:3*PAGE],2*PAGE)
            aio.require(info(target,chunk)[3]==2, "partial repair reopened writes")
            if site!="-":
                target.stop()
                prefix(site)
                start_target()
                with concurrent.futures.ThreadPoolExecutor(1) as pool:
                    operation=pool.submit(control,ut,target,chunk,1)
                    target.wait_hit(site,timeout=30)
                    target.stop(crash=True)
                    interrupted=operation.result()
                    aio.require(interrupted["code"]!=0, "lost response acknowledged")
                prefix()
                start_target()
                selected=info(target,chunk)
                committed=site=="repair.after_replace_pause"
                aio.require((selected[0]!=old_uid)==committed and selected[3]==(1 if committed else 2), str(selected))
                expected=correct if committed else original[:PAGE]+correct[PAGE:2*PAGE]+original[2*PAGE:last_page*PAGE]
                with client(library,target.port) as connection:
                    verify(connection,chunk,expected)
                if not committed:
                    target.observe_corrupt_pages(chunk,(last_page,))
                results.append({"crash":site,"selected_new":committed,"verified":len(expected),"receipt":interrupted})
            else:
                receipt,baseline,concurrent_io=whole_with_foreground(ut,target,library,chunk,foreground_io)
                aio.require(receipt["code"]==0 and receipt["verified"]==length and receipt["uid"]!=old_uid
                            and receipt["published"]==1, str(receipt))
                duplicate=control(ut,target,chunk,1)
                aio.require(duplicate["code"]==4, f"duplicate repair on a healthy replacement: {duplicate}")
                with client(library,target.port) as connection:
                    verify(connection,chunk,correct)
                target.stop(crash=True)
                start_target()
                aio.require(info(target,chunk)[0]==receipt["uid"], "restart selected the old blob")
                with client(library,target.port) as connection:
                    verify(connection,chunk,correct)
                results.append({"round":trial+1,"page_us":page["us"],"whole_us":receipt["us"],
                                "mib_s":length/MIB/(receipt["us"]/1e6),"foreground_alone":baseline,
                                "foreground_with_repair":concurrent_io})
            for node in (source,target):
                node.ok(5,chunk, unique_id=node.unique_id(chunk))
        results.append(trimmed_source_trial(source, target, library, ut, topology, start_target))
        if ec_mib:
            results.extend(ec_trial(source,target,library,ut,topology,start_target,ec_mib,rounds,foreground_io))
        aio.require(sum("round" in row for row in results)==rounds and
                    sum("ec_round" in row for row in results)==(rounds if ec_mib else 0) and
                    sum("crash" in row for row in results)==(2 if crash_points else 0),
                    "repair benchmark did not complete every configured scenario")
        return {"target_io_limit_mib_s":rate,"bytes_per_chunk":length,"window_pages":window,"source_cpu":source.cpu,"target_cpu":target.cpu,
                "foreground_io":foreground_io,
                "mode":"SPDK AIO O_DIRECT two processes; TCP loopback; target foreground 4 KiB QD1",
                "results":results}
    finally:
        for node in (target,source):
            try:
                node.stop()
            finally:
                if node.process is None:
                    shutil.rmtree(node.image_directory)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--build-dir",type=Path,required=True)
    parser.add_argument("--data-dir",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--mib",type=int,default=128)
    parser.add_argument("--rounds",type=int,default=3)
    parser.add_argument("--window-pages",type=int,default=1024)
    parser.add_argument("--crash-points",action="store_true")
    parser.add_argument("--io-mib-per-second",type=int,default=128)
    parser.add_argument("--foreground",choices=("read","append"),default="read")
    parser.add_argument("--ec-mib",type=int,default=8)
    args=parser.parse_args()
    if min(args.mib,args.rounds,args.window_pages)<=0 or args.window_pages>4096 or args.ec_mib<0 or args.io_mib_per_second<=0:
        parser.error("invalid chunk size, round count, repair window or rate")
    started = datetime.datetime.now().astimezone()
    repo = TESTS.parent
    revision = subprocess.check_output(["git","-C",str(repo),"rev-parse","HEAD"],text=True).strip()
    changes = subprocess.check_output(["git","-C",str(repo),"status","--porcelain"],text=True)
    aio.IMAGE_ROOT=str(args.data_dir.resolve())
    root=Path(tempfile.mkdtemp(prefix="replica-repair.",dir=aio.IMAGE_ROOT))
    print(f"repair artifacts {root}",flush=True)
    result=run(args.build_dir.resolve(),root,args.mib,args.rounds,args.crash_points,args.window_pages,args.io_mib_per_second,args.ec_mib,args.foreground)
    result["artifacts"]=str(root)
    result.update(start=started.isoformat(), finish=datetime.datetime.now().astimezone().isoformat(),
                  revision=revision, git_status=changes, kernel=platform.platform(), command=sys.argv,
                  sha256={name:hashlib.sha256((args.build_dir/name).read_bytes()).hexdigest()
                          for name in ("kytestore_chunkserver","kytestore_ut","libkytestore_client.so")})
    args.output.write_text(json.dumps(result,indent=2)+"\n")
    print(json.dumps(result,indent=2))

if __name__=="__main__":
    main()
