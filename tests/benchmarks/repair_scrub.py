"""Paired 4 KiB SDK Read/Append runs against a live scrub on the same SPDK AIO process."""
import concurrent.futures
import datetime
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import threading
import time
from pathlib import Path
from replica_repair import aio, append, client, foreground, MIB


def run(build, data_dir, output, trials, warmup, scrub_pages=None, aio_interrupts=False):
    aio.IMAGE_ROOT = data_dir
    source = Path(__file__).resolve().parents[2]
    binary, library = build/"kytestore_chunkserver", build/"libkytestore_client.so"
    node = aio.AioServer(output/"server", binary, 4119, 256*MIB)
    rows = []
    passed = False
    cpus = sorted(os.sched_getaffinity(0))
    started = datetime.datetime.now().astimezone().isoformat()
    seconds = 4
    def counters():
        text = node.metrics(after=time.time())
        return tuple(int(re.search(rf'^kytestore_chunkserver_scrub_{name}_total\{{[^\n]*\}} (\d+)$', text, re.M)[1])
                     for name in ("pages","deferred"))
    try:
        options=["--scrub-interval-us=0", "--request-timeout-us=5000000"]
        if aio_interrupts:
            options.append("--spdk-aio-interrupts")
        node.start(extra=options)
        if scrub_pages is not None:
            node.configure(scrub_pages=scrub_pages)
        os.sched_setaffinity(0, cpus[2:] or cpus)
        node.ok(1, 1, 32*MIB)
        with client(library,node.port) as session:
            append(session,1,node.unique_id(1),hashlib.shake_256(b"cold sealed payload").digest(32*MIB))
        node.seal_ok(1,10)
        node.put(2,b"F"*4096)
        for trial in range(-warmup,trials):
            for enabled in ((False,True) if trial%2==0 else (True,False)):
                writer=11+2*(trial+warmup)+int(enabled)
                node.ok(1,writer,128*MIB)
                before_pages,before_deferred=counters()
                stop=threading.Event()
                ready=[threading.Event(),threading.Event()]
                with concurrent.futures.ThreadPoolExecutor(2) as pool:
                    jobs=[pool.submit(foreground,library,node,stop,event,kind,id_)
                          for event,kind,id_ in zip(ready,("read","append"),(2,writer))]
                    try:
                        aio.require(all(event.wait(3) for event in ready),"foreground startup failed")
                        if enabled:
                            node.configure(scrub_interval_us=10000)
                        start=time.monotonic()
                        time.sleep(seconds)
                    finally:
                        end=time.monotonic()
                        try:
                            if enabled:
                                node.configure(scrub_interval_us=0)
                        finally:
                            stop.set()
                    elapsed=end-start
                    read,write=(job.result() for job in jobs)
                current_pages,current_deferred=counters()
                pages=current_pages-before_pages
                deferred=current_deferred-before_deferred
                aio.require(pages>0 if enabled else pages==deferred==0,"unexpected scrub progress during foreground IO")
                # The append worker has read back every acknowledged byte.
                node.ok(5,writer, unique_id=node.unique_id(writer))
                row=dict(trial=trial+1,scrub=enabled,scrub_pages=pages,scrub_deferred=deferred,seconds=elapsed,
                         read=read,append=write,iops=(read["count"]+write["count"])/elapsed)
                print(json.dumps(row),flush=True)
                if trial>=0:
                    rows.append(row)
        before_pages,_=counters()
        node.configure(scrub_interval_us=10000)
        idle_start=time.monotonic()
        time.sleep(2)
        node.configure(scrub_interval_us=0)
        idle_seconds=time.monotonic()-idle_start
        idle_pages=counters()[0]-before_pages
        aio.require(idle_pages>0,"idle scrub did not resume")
        report=dict(started=started,finished=datetime.datetime.now().astimezone().isoformat(),kernel=platform.platform(),
                    idle_pages=idle_pages,idle_seconds=idle_seconds,scrub_pages_per_tick=scrub_pages,spdk_aio_interrupts=aio_interrupts,
                    revision=subprocess.check_output(["git","-C",str(source),"rev-parse","HEAD"],text=True).strip(),
                    git_status=subprocess.check_output(["git","-C",str(source),"status","--porcelain"],text=True),
                    server_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                    client_sha256=hashlib.sha256(library.read_bytes()).hexdigest(),owner_cpu=node.cpu,
                    client_cpus=sorted(os.sched_getaffinity(0)),data_dir=str(data_dir),rows=rows)
        (output/"scrub.json").write_text(json.dumps(report,indent=2)+"\n")
        passed=True
    finally:
        os.sched_setaffinity(0,cpus)
        node.stop()
        if passed:
            shutil.rmtree(node.image_directory)
