"""Compare opt-in storage engines through the same standalone ChunkServer and public SDK."""
import argparse
from collections import defaultdict
from contextlib import contextmanager
import csv
from datetime import datetime
import hashlib
import itertools
import json
import os
from pathlib import Path
import platform
import random
import re
from statistics import median
import subprocess
import tempfile
import time
from urllib.request import urlopen

ENGINES = ("spdk-aio", "spdk-uring", "photon-uring")
CASES = ((4096, 1, 2048), (4096, 16, 512), (65536, 1, 512),
         (65536, 4, 2048), (65536, 16, 512), (1 << 20, 4, 64))


def now():
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


@contextmanager
def service(binary, engine, target, fresh, log_path, abrupt=False, owner=8, helpers=(16, 17), extra_args=()):
    args = [str(binary), "0", f"--disk-data-dir={target}", f"--disk-meta-dir={target.parent / 'meta'}", "--io-engine="+engine, f"--cpu={owner}",
            "--admin-port=0", "--node-config-dir="+str(target.parent/"node"), *extra_args]
    if helpers:
        args.append("--helper-cpus="+",".join(map(str, helpers)))
    if fresh:
        args.append("--format-spdk")
    log_path.with_suffix(".json").write_text(json.dumps(args)+"\n")
    with log_path.open("x") as log:
        proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
    try:
        deadline = time.monotonic()+180
        while time.monotonic() < deadline:
            output = log_path.read_text(errors="replace")
            rpc = re.search(r"listening 127\.0\.0\.1:(\d+) backend=([\w-]+)", output)
            if rpc:
                if rpc[2] != engine:
                    raise RuntimeError(f"expected {engine}, got {rpc[2]}")
                admin = re.search(r"admin 127\.0\.0\.1:(\d+)", output)[1]
                yield proc.pid, rpc[1], admin
                break
            if proc.poll() is not None:
                raise RuntimeError(f"startup exited {proc.returncode}: {log_path}")
            time.sleep(.04)
        else:
            raise RuntimeError(f"startup timed out: {log_path}")
    finally:
        if proc.poll() is None:
            proc.kill() if abrupt else proc.terminate()
        try:
            code = proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise
        if code != (-9 if abrupt else 0):
            raise RuntimeError(f"server exited {code}: {log_path}")


def direct(pid, target, engine):
    regular = []
    rings = 0
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        try:
            path = os.readlink(fd)
            if "io_uring" in path:
                rings += 1
            if not (path == str(target / "device.img") if engine!="photon-uring" else
                    path.startswith(str(target/"chunks")+"/") and path.endswith(".chunk")):
                continue
            info = Path(f"/proc/{pid}/fdinfo/{fd.name}").read_text()
            flags = int(re.search(r"^flags:\s*(\d+)",info,re.M)[1],8)
            if flags & os.O_ACCMODE == os.O_RDWR and "FLOCK" not in info:
                regular.append(bool(flags & os.O_DIRECT))
        except FileNotFoundError:
            pass
    if not regular or not all(regular) or (engine!="spdk-aio" and not rings):
        raise RuntimeError(f"unexpected data descriptors: {regular}, rings={rings}")
    return dict(direct_writers=len(regular), ring_fds=rings)


def stats(port):
    with urlopen(f"http://127.0.0.1:{port}/stats",timeout=4) as response:
        return dict((k,int(v)) for k,v in re.findall(r"([a-z][a-z_0-9]*)=(\d+)\b",response.read().decode()))


def clock_ticks(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")",1)[1].split()
    return int(fields[11])+int(fields[12])


def drive(client, port, case, first, operation, path, sdk_cpus):
    size, callers, each = case
    args = ["taskset","-c",sdk_cpus,str(client),port,str(callers),str(each),str(size),str(first),operation]
    with path.open("x") as log:
        proc = subprocess.run(args, stdout=log, stderr=subprocess.STDOUT, timeout=120)
    if proc.returncode:
        raise RuntimeError(f"SDK failed ({proc.returncode}): {path}")
    with path.open() as log:
        rows = list(csv.DictReader(line for line in log if line.startswith(("op,","append,","read,"))))
    expected = ["append","read"] if operation=="run" else ["read"]
    if [r["op"] for r in rows]!=expected or any(int(r["operations"])!=callers*each for r in rows):
        raise RuntimeError(f"incomplete SDK workload: {path}")
    return args, rows


def make_target(root, engine, mib):
    directory = root/engine
    directory.mkdir()
    target = directory/"data"
    target.mkdir()
    if engine!="photon-uring":
        with (target / "device.img").open("xb") as image:
            os.posix_fallocate(image.fileno(),0,mib<<20)
    return target


def summarize(output):
    groups = defaultdict(list)
    with (output / "trials.csv").open() as file:
        for row in csv.DictReader(file):
            if int(row["block"]):
                groups[int(row["bytes"]), int(row["callers"]), row["engine"], row["op"]].append(row)
    with (output / "summary.csv").open("w", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(("bytes", "callers", "engine", "op", "rounds", "total_operations",
                         "median_mib_s", "min_mib_s", "max_mib_s", "median_p50_us", "median_p99_us"))
        for case, rows in sorted(groups.items()):
            speeds = [float(row["mib_s"]) for row in rows]
            writer.writerow((*case, len(rows), sum(int(row["operations"]) for row in rows),
                             f"{median(speeds):.4f}", min(speeds), max(speeds),
                             *(f"{median(float(row[key]) for row in rows):.3f}" for key in ("p50_us", "p99_us"))))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build",required=True,type=Path)
    parser.add_argument("--output",required=True,type=Path)
    parser.add_argument("--scratch",required=True,type=Path)
    parser.add_argument("--rounds",type=int,default=6)
    parser.add_argument("--smoke",action="store_true")
    parser.add_argument("--workload",choices=("matrix","sustained-4k"),default="matrix")
    parser.add_argument("--owner-cpu", type=int, default=8)
    parser.add_argument("--sdk-cpus", default="9-15", help="Linux taskset CPU list for SDK workers")
    parser.add_argument("--helper-cpus", default="16,17", help="Comma-separated CPU numbers for CS helpers")
    a = parser.parse_args()
    a.scratch = a.scratch.resolve()
    try:
        helpers = tuple(int(i) for i in a.helper_cpus.split(",")) if a.helper_cpus else ()
    except ValueError:
        parser.error("helper CPUs must be comma-separated integers")
    if not {a.owner_cpu, *helpers} <= os.sched_getaffinity(0):
        parser.error("choose owner and helper CPUs within the process affinity")
    if not 1<=a.rounds<=12:
        parser.error("rounds must be in 1..12")
    a.output.mkdir(parents=True)
    server = (a.build/"kytestore_chunkserver").resolve()
    client = (a.build/"chunk_io_engine_client").resolve()
    cases = ((4096,16,8192),) if a.workload == "sustained-4k" else CASES
    if a.smoke:
        cases = ((4096,1,8),(65536,4,8))
    formal = 1 if a.smoke else a.rounds
    revision = subprocess.run(["git", "-C", str(Path(__file__).resolve().parent), "rev-parse", "HEAD"],
                              capture_output=True, text=True)
    cache = (a.build / "CMakeCache.txt").read_text()
    build_keys = ("CMAKE_BUILD_TYPE", "KYTE_ENABLE_COVERAGE", "KYTE_ENABLE_FAULT_INJECTION",
                  "KYTE_ENABLE_IO_ENGINE_EXPERIMENTS", "PHOTON_ROOT", "SPDK_ROOT")
    binaries = (server, client, a.build / "libkytestore_client.so")
    manifest = dict(status="incomplete", start=now(), kernel=platform.release(),
                    driver_git_head=revision.stdout.strip(), cases=cases, formal_rounds=formal, smoke=a.smoke,
                    owner_cpu=a.owner_cpu, helper_cpus=helpers, sdk_cpus=a.sdk_cpus,
                    cmake={k: v for k, v in re.findall(r"^(\w+):[^=\n]+=(.*)$", cache, re.M) if k in build_keys},
                    sha256={b.name: hashlib.sha256(b.read_bytes()).hexdigest() for b in binaries})
    manifest_file = a.output / "run.json"
    manifest_file.write_text(json.dumps(manifest, indent=2) + "\n")
    total = sum(size*n*each for size,n,each in cases)
    mib = 128 if a.smoke else (total>>20)*formal+512
    orders = list(itertools.permutations(ENGINES))
    if formal == 3:
        orders = [ENGINES[i:] + ENGINES[:i] for i in range(3)]
    with tempfile.TemporaryDirectory(dir=a.scratch,prefix="chunk-engines-") as disks:
        root = Path(disks)
        targets = {e:make_target(root,e,mib) for e in ENGINES}
        with (a.output/"trials.csv").open("x",newline="",buffering=1) as out:
            writer=None
            for block in range(formal+1):
                case_order=list(enumerate(cases))
                random.Random(22410+block).shuffle(case_order)
                for position,engine in enumerate(orders[(block-1)%len(orders)]):
                    tag=f"{block}-{engine}"
                    with service(server,engine,targets[engine],not block,a.output/(tag+".log"),
                                 abrupt=bool(block and a.smoke), owner=a.owner_cpu, helpers=helpers) as (pid,port,admin):
                        for index,(size,callers,each) in case_order:
                            if not block: each=min(16,each)
                            first=1000+block*1000+index*32
                            run=a.output/f"{tag}-{index}"
                            before=stats(admin)
                            ticks=clock_ticks(pid)
                            start=now()
                            command,rows=drive(client,port,(size,callers,each),first,"run",run.with_suffix(".sdk"),a.sdk_cpus)
                            end=now()
                            cpu=(clock_ticks(pid)-ticks)/os.sysconf("SC_CLK_TCK")
                            descriptors=direct(pid,targets[engine],engine)
                            after=stats(admin)
                            errors=["business_errors","service_errors","transport_errors","rpc_crc_failures","connection_rejections"]
                            if any(after[k]!=before[k] for k in errors):
                                raise RuntimeError(f"server errors in {run}")
                            run.with_suffix(".json").write_text(json.dumps(dict(command=command,start=start,
                                end=end,stats_before=before,stats_after=after,**descriptors),indent=2)+"\n")
                            for row in rows:
                                record=dict(block=block,position=position,engine=engine,bytes=size,
                                    callers=callers,start=start,end=end,case_server_cpu_s=cpu,**row)
                                if writer is None:
                                    writer=csv.DictWriter(out,fieldnames=list(record),lineterminator="\n")
                                    writer.writeheader()
                                writer.writerow(record)
                    print(tag,now(),flush=True)
            for engine in ENGINES:
                with service(server,engine,targets[engine],False,a.output/(engine+"-reopen.log"),
                             owner=a.owner_cpu, helpers=helpers) as (_,port,_):
                    for index,case in enumerate(cases):
                        drive(client,port,case,1000+formal*1000+index*32,"verify",
                              a.output/f"{engine}-verify-{index}.sdk",a.sdk_cpus)
    summarize(a.output)
    manifest.update(status="passed", end=now())
    manifest_file.write_text(json.dumps(manifest, indent=2) + "\n")


if __name__=="__main__":
    main()
