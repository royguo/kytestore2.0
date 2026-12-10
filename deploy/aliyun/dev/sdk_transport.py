#!/usr/bin/env python3
"""Measure matched public Blob SDK operations on two private hosts, verifying the selected transport."""
import json
import os
from pathlib import Path
import re
import shutil
import http.client
import subprocess
import time

import rdma_link as hw


def run(*args, env=None, timeout=45):
    proc = subprocess.run(args, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout, text=True)
    if proc.returncode:
        raise RuntimeError(f"{Path(args[0]).name} exited {proc.returncode}: {proc.stdout[-1800:]}")
    return proc.stdout.strip()


def wait_ready(check, seconds=35):
    end = time.monotonic() + seconds
    while True:
        try:
            return check()
        except (RuntimeError, OSError, ValueError) as error:
            if time.monotonic() >= end:
                raise RuntimeError(f"service readiness: {error}") from error
            time.sleep(.4)


def prepare(env, role, me, peer):
    hw.unpack(env)
    if not shutil.which("ip") or not shutil.which("rdma"):
        hw.install_packages("iproute2", "rdma-core")
    if not Path("/sys/class/infiniband").is_dir() or not list(Path("/sys/class/infiniband").glob("erdma*")):
        if subprocess.run(["modprobe", "erdma"]).returncode:
            hw.install_packages("linux-modules-extra-" + os.uname().release)
            run("modprobe", "erdma")
    if role == "server" and not shutil.which("pg_lsclusters"):
        hw.install_packages("postgresql", "libpq5", "libcurl4t64", "libyaml-0-2", "libnuma1")
    # Use the guest's OpenSSL, libc and kernel. The archive contains the matching verbs provider and runtime.
    for binary in ("kytestore_chunkserver", "kytestore_rootserver", "kytestore_metaserver") if role == "server" else ("blob_tool", "kytestore-fio"):
        deps = run("ldd", hw.TOOLS / "bin" / binary)
        if "not found" in deps:
            hw.install_packages("libcurl4t64", "libyaml-0-2", "libpq5", "libnuma1")
            if "not found" in run("ldd", hw.TOOLS / "bin" / binary):
                raise RuntimeError(f"missing dependency for {binary}: {deps}")
        run(binary, "--help" if binary == "blob_tool" else "--version")
    route, = json.loads(run("ip", "-j", "-4", "route", "get", peer))
    if route.get("prefsrc", route.get("src")) != me:
        raise RuntimeError("peer route does not use the private ERI address")
    device = wait_ready(lambda: hw.probe(route["dev"]), 10)
    return {"ip": me, "device": device, "interface": route["dev"], "tools_sha256": env["KYTE_LAB_BUNDLE_SHA256"]}


def start_unit(name, *argv):
    work = Path.cwd()
    exports = ["PATH", "LD_LIBRARY_PATH", "RDMAV_DRIVERS", "KYTE_METASTORE_BACKEND", "KYTE_PG_HOST",
               "KYTE_PG_USER", "KYTE_PG_DATABASE", "KYTE_PG_PORT"]
    run("systemd-run", "--quiet", "--collect", "--unit=kyte-dev-" + name, "-p", "LimitMEMLOCK=infinity",
        "-p", "LimitNOFILE=262144", "-p", "WorkingDirectory=" + str(work),
        "-p", "StandardOutput=append:" + str(work / (name + ".log")),
        "-p", "StandardError=append:" + str(work / (name + ".log")),
        *["--setenv=" + k + "=" + os.environ[k] for k in exports], *argv)


def stats():
    conn = http.client.HTTPConnection("127.0.0.1", 19002, timeout=3)
    try:
        conn.request("GET", "/stats")
        resp = conn.getresponse()
        body = resp.read().decode()
        if resp.status != 200:
            raise RuntimeError(f"CS stats HTTP {resp.status}: {body[:120]}")
        values = dict(re.findall(r"(tcp_accepted|rdma_accepted)=(\d+)", body))
    finally:
        conn.close()
    if len(values) != 2:
        raise RuntimeError("CS transport counters unavailable")
    return {k: int(v) for k, v in values.items()}


def services(host, variant="candidate"):
    before_file = Path("before-" + variant + ".json")
    if before_file.exists():
        stats()
        return {"already_ready": True}
    # The private benchmark machines are disposable. Services survive individual Cloud Assistant invocations.
    version = run("pg_lsclusters", "--no-header").split()[0]
    if subprocess.run(["pg_isready", "-q"]).returncode:
        run("pg_ctlcluster", version, "main", "start")
    # Services run as root in this isolated pair and connect to PostgreSQL through local peer authentication.
    if run("runuser", "-u", "postgres", "--", "psql", "-Atqc", "SELECT count(*) FROM pg_roles WHERE rolname='root'") == "0":
        run("runuser", "-u", "postgres", "--", "createuser", "--superuser", "root")
    os.environ.update(KYTE_METASTORE_BACKEND="postgres", KYTE_PG_HOST="/var/run/postgresql",
                      KYTE_PG_PORT="5432", KYTE_PG_USER="root", KYTE_PG_DATABASE="postgres")
    roots = f"--rootserver-endpoints={host}:9700"
    binary = hw.TOOLS / "bin"
    subprocess.run(["systemctl", "stop", "kyte-dev-cs"], capture_output=True)
    cs_log = Path("cs.log")
    if cs_log.exists():
        cs_log.rename("cs-previous.log")
    if not Path("control.ready").exists():
        run("kytestore_rootserver", "schema", "apply", "--cluster-id=17")
        start_unit("rs", binary / "kytestore_rootserver", "serve", "--listen=" + host, "--port=9700", "--cluster-id=17")
        wait_ready(lambda: run("kytestore_metaserver", "schema", "apply", roots, timeout=8))
        start_unit("ms", binary / "kytestore_metaserver", "serve", "--listen=" + host, "--port=9800", roots,
                   "--unit-capacity-bytes=67108864")
        Path("control.ready").touch()
    data = Path("disk/data").resolve()
    data.mkdir(parents=True, exist_ok=True)
    image = data / "device.img"
    fresh = not image.exists()
    if fresh:
        run("fallocate", "-l", "4G", image)
    cs = (hw.TOOLS / "baseline/bin" if variant == "baseline" else binary) / "kytestore_chunkserver"
    start_unit("cs", cs, "19000", "--listen-address=" + host, "--advertise-address=" + host,
               "--listen-transports=tcp,rdma", "--rdma-port=19001", "--admin-port=19002", roots,
               "--disk-data-dir=" + str(data), "--disk-meta-dir=" + str(data.parent / "meta"),
               "--node-config-dir=" + str(data.parent / "node"), "--spdk-memory-mib=128", "--heartbeat-interval-seconds=1",
               "--read-mib-per-second=0", "--write-mib-per-second=0", *(["--format-spdk"] if fresh else []))
    def registered():
        text = Path("cs.log").read_text(errors="replace")
        if "registered node=" not in text:
            raise RuntimeError(text[-600:])
        return stats()
    before = wait_ready(registered, 45)
    before_file.write_text(json.dumps(before))
    return {"listeners": {"tcp": 19000, "rdma": 19001}, "before": before}


def fio_sample(name, block, size, op, pref, env):
    dest = Path(f"{name}-{op}.json")
    flags = ["--verify=crc32c", "--verify_state_save=0", "--verify_state_load=0"]
    if op == "write":
        flags.append("--do_verify=0")
    args = ["blob_fio", "--thread=1", "--name=" + name, "--filename=" + name, "--rw=" + op,
            "--bs=" + str(block), "--size=" + str(size), "--iodepth=1", "--numjobs=1",
            "--output-format=json", "--output=" + str(dest), *flags]
    log = run(*args, env=dict(env, KYTE_TRANSPORT_PREFERENCE="PREFER_" + pref), timeout=90)
    actual = set(re.findall(r"chunk_transport_connected transport=(TCP|RDMA)", log))
    if actual != {pref} or "chunk_transport_fallback" in log:
        raise RuntimeError(f"requested {pref}, observed {actual}: {log[-1100:]}")
    job, = json.loads(dest.read_text())["jobs"]
    sample = job[op]
    if job["error"] or sample["io_bytes"] != size or sample["total_ios"] != size // block:
        raise RuntimeError(f"incomplete {name} {op}: {job['error']}, {sample['io_bytes']} bytes")
    pct = sample["clat_ns"]["percentile"]
    return dict(transport=pref, rw=op, bytes=size, bs=block, ios=sample["total_ios"], iops=sample["iops"],
                mib_s=sample["bw_bytes"] / (1 << 20), p50_us=pct["50.000000"] / 1000,
                p99_us=pct["99.000000"] / 1000)


def measure(host, params):
    env = dict(os.environ, KYTE_ROOTSERVER_ENDPOINTS=f"{host}:9700")
    results = []
    # Unique names allow a failed job to be repeated on the same disk without replaying a write.
    attempt = str(time.time_ns())
    for n in range(1, params["rounds"] + 1):
        order = ("TCP", "RDMA") if n % 2 else ("RDMA", "TCP")
        for block, size in ((4096, params["small_mib"] << 20), (1 << 20, params["large_mib"] << 20)):
            for pref in order:
                name = f"bench-{attempt}-{n}-{block}-{pref}"
                run("blob_tool", "create", "--name", name, "--capacity", str(size), "--copies", "1", env=env)
                for op in ("write", "read"):
                    sample = fio_sample(name, block, size, op, pref, env)
                    results.append(dict(sample, round=n))
                    Path("samples.json").write_text(json.dumps(results))
    fields = ("round", "transport", "rw", "bs", "bytes", "ios", "iops", "mib_s", "p50_us", "p99_us")
    return {"fields": fields, "samples": [[round(row[k], 3) if isinstance(row[k], float) else row[k] for k in fields]
                                         for row in results]}


def main():
    env = os.environ
    service, _, variant = env["KYTE_LAB_STEP"].partition("-")
    variant = variant or "candidate"
    roles = json.loads(env["KYTE_LAB_HOSTS"])
    role = env["KYTE_LAB_ROLE"]
    me, peer = roles[role][0], roles["server" if role == "client" else "client"][0]
    hw.configure_tools()
    if variant == "baseline":
        libs = hw.TOOLS / "baseline/lib"
        if not libs.is_dir():
            raise RuntimeError("compare_baseline requires a baseline SDK archive in the bundle")
        env["LD_LIBRARY_PATH"] = str(libs) + ":" + env["LD_LIBRARY_PATH"]
    if service == "prepare":
        data = prepare(env, role, me, peer)
    elif service == "services":
        data = services(me, variant)
    elif service == "measure":
        data = measure(peer, json.loads(env["KYTE_LAB_PARAMS"]))
    elif service == "verify":
        current = stats()
        before = json.loads(Path("before-" + variant + ".json").read_text())
        data = {k: v - before[k] for k, v in current.items()}
        if min(data.values()) <= 0:
            raise RuntimeError(f"both listeners must accept connections: {data}")
    else:
        raise ValueError("unknown SDK transport step")
    print(json.dumps(data))


if __name__ == "__main__":
    main()
