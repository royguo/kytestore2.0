#!/usr/bin/env python3
"""Run a paired verbs and fio experiment on two private ECS nodes."""
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import tarfile
import time

import fio_network as fio

TOOLS = Path("tools").resolve()
BLOCK = 65536


def run(*args, timeout=15):
    proc = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=timeout)
    if proc.returncode:
        raise RuntimeError(f"{Path(args[0]).name} exited {proc.returncode}: {proc.stdout[-450:]}")
    return proc.stdout.strip()


def configure_tools():
    os.environ["PATH"] = str(TOOLS / "bin") + ":" + os.environ["PATH"]
    os.environ["LD_LIBRARY_PATH"] = str(TOOLS / "lib")
    os.environ["RDMAV_DRIVERS"] = str(TOOLS / "lib/liberdma")
    os.environ["KYTE_LAB_FIO"] = str(TOOLS / "bin/fio")


def unpack(env):
    end = time.monotonic() + 100
    size = int(env["KYTE_LAB_BUNDLE_BYTES"])
    while time.monotonic() < end:
        parts = sorted(Path("parts").glob("part-*"))
        if sum(p.stat().st_size for p in parts) == size:
            archive = Path("received.tar.gz")
            digest = hashlib.sha256()
            with archive.open("wb") as out:
                for part in parts:
                    data = part.read_bytes()
                    digest.update(data)
                    out.write(data)
            if digest.hexdigest() != env["KYTE_LAB_BUNDLE_SHA256"]:
                raise ValueError("uploaded tool bundle failed SHA-256 verification")
            TOOLS.mkdir(exist_ok=True)
            with tarfile.open(archive, "r:gz") as tar:
                tar.extractall(TOOLS, filter="data")
            subprocess.run(["sha256sum", "--quiet", "-c", "SHA256SUMS"], cwd=TOOLS, check=True)
            return
        time.sleep(1)
    raise RuntimeError(f"bundle delivery incomplete: {len(parts)} parts received, expected {size} bytes")


def install_packages(*packages):
    # The regional mirror is reachable in a private VPC. APT verifies the Ubuntu archive signatures.
    release = Path("/etc/os-release").read_text()
    codename = re.search(r'^VERSION_CODENAME=([a-z]+)$', release, re.M)
    if not codename or 'ID=ubuntu' not in release:
        raise RuntimeError("this kernel recovery requires an Ubuntu image")
    source = Path("lab.list").resolve()
    source.write_text("".join(f"deb http://mirrors.cloud.aliyuncs.com/ubuntu {codename[1]}{suffix} main universe\n"
                              for suffix in ("", "-updates", "-security")))
    opts = ["apt-get", "-q", "-o", "Dir::Etc::sourcelist=" + str(source), "-o", "Dir::Etc::sourceparts=-",
            "-o", "Acquire::Retries=1", "-o", "Acquire::http::Timeout=8", "-o", "DPkg::Lock::Timeout=30"]
    os.environ["DEBIAN_FRONTEND"] = "noninteractive"
    run(*opts, "update", timeout=100)
    run(*opts, "install", "-y", "--no-install-recommends", *packages, timeout=130)


def probe(interface):
    links = run("rdma", "link", "show")
    devices = run("ibv_devinfo", "-l")
    try:
        return fio.active_eri(links, devices, interface)
    except RuntimeError as err:
        # Some iproute2 versions omit netdev on iWARP devices. Require the same mapping in sysfs.
        for dev in Path("/sys/class/infiniband").glob("erdma*"):
            port = dev / "ports/1"
            names = [p.read_text().strip() for p in (port / "gid_attrs/ndevs").glob("*")]
            if interface in names and "ACTIVE" in (port / "state").read_text() and dev.name in devices.split():
                return dev.name
        raise RuntimeError(f"{err}; links={links[:400]} devices={devices[:200]}") from err


def prepare(env, ip, peer):
    unpack(env)
    configure_tools()
    if not all(shutil.which(t) for t in ("rdma", "ip", "ss", "modprobe")):
        install_packages("iproute2", "kmod")
    route, = json.loads(run("ip", "-j", "-4", "route", "get", peer))
    interface = route["dev"]
    if route.get("prefsrc", route.get("src")) != ip:
        raise RuntimeError("peer route does not originate at the expected private IP")
    module = subprocess.run(["modprobe", "erdma"], capture_output=True, text=True)
    if module.returncode and not list(Path("/sys/class/infiniband").glob("erdma*")):
        install_packages("linux-modules-extra-" + os.uname().release)
        run("modprobe", "erdma")
    last = None
    for _ in range(10):
        try:
            device = probe(interface)
            break
        except RuntimeError as e:
            last = e
            time.sleep(1)
    else:
        raise last
    detail = run("ibv_devinfo", "-d", device)
    peers = {"interface": interface, "device": device, "ip": ip, "peer": peer, "kernel": os.uname().release}
    Path("peer.json").write_text(json.dumps(peers))
    engines = {e: field in run(fio.fio(), "--enghelp=" + e) for e, field in
               (("net", "protocol"), ("netsplice", "protocol"), ("rdma", "verb"))}
    if not all(engines.values()):
        raise RuntimeError("missing locally built fio engine: " + str(engines))
    return dict(peers, tool_sha256=env["KYTE_LAB_BUNDLE_SHA256"], fio=run(fio.fio(), "--version"),
                engines=engines, verbs=detail[:1300], rdma_links=run("rdma", "link", "show"),
                smc_kernel_available=subprocess.run(["modprobe", "-n", "smc"], capture_output=True).returncode == 0)


def counters(device):
    result = {}
    port = Path("/sys/class/infiniband") / device / "ports/1"
    for p in [*port.glob("counters/*"), *port.glob("hw_counters/*")]:
        if not re.search(r"(_data|bytes|packets|retrans|discards|errors|cnp)", p.name):
            continue
        try:
            result[p.name] = int(p.read_text())
        except (OSError, ValueError):
            continue
    return result


def cases(round_, suite="full"):
    sweep = ["fio-rdma-1", "fio-rdma-4", "fio-rdma-16", "fio-tcp"]
    # Rotate to keep a given queue depth from always following the same warm-up or burst window.
    index = round_ - 1
    sweep = sweep[index:] + sweep[:index]
    if suite == "send-depth":
        return sweep
    bandwidth = ["write-qd1", "write-qd16"]
    if round_ == 2:
        bandwidth.reverse()
    return ["send-lat", *bandwidth, *sweep] + (["write-steady"] if round_ == 3 else [])


def command(case, server, address, port, cfg, output, device):
    if case.startswith("fio-"):
        tokens = case.split("-")
        depth = int(tokens[2]) if len(tokens) == 3 else 1
        return fio.job(tokens[1], server, address, port, dict(cfg, depth=depth), output)
    common = ["-R", "-d", device, "-F", "-p", str(port)]
    if case == "send-lat":
        args = ["ib_send_lat", *common, "-s", "64", "-n", "3000"]
    else:
        args = ["ib_write_bw", *common, "-s", str(BLOCK), "-t", "1" if case == "write-qd1" else "16",
                "-D", "30" if case == "write-steady" else "6", "-f", "1", "--report_gbits"]
    return args if server else [*args, address]


def native_result(case, text):
    size = 64 if case == "send-lat" else BLOCK
    rows = [l.split() for l in text.splitlines() if l.split() and l.split()[0] == str(size)]
    if not rows:
        raise ValueError("perftest did not report the requested message size")
    values = list(map(float, rows[-1]))
    if len(values) < 5 or not all(map(math.isfinite, values)) or int(values[1]) <= 0:
        raise ValueError("invalid perftest iteration count or table")
    if case == "send-lat":
        if len(values) < 9 or values[4] <= 0 or values[7] < values[4]:
            raise ValueError("invalid half-RTT latency distribution")
        return {"iterations": int(values[1]), "p50_us": values[4], "p99_us": values[7]}
    if values[3] <= 0:
        raise ValueError("perftest reported zero bandwidth")
    return {"iterations": int(values[1]), "gbps": values[3]}


def send(stream, record):
    stream.write(json.dumps(record, separators=(",", ":")).encode() + b"\n")
    stream.flush()


def receive(stream, label):
    line = stream.readline(8192)
    if not line or len(line) >= 8192:
        raise RuntimeError("peer control connection ended or sent an oversized result")
    record = json.loads(line)
    if record["label"] != label:
        raise RuntimeError("peer case sequence differs")
    return record


def output_for(case, server, cfg, path, logfile):
    if case.startswith("fio-"):
        return fio.measurement(path, "read" if server else "write", cfg)
    if not server:
        return native_result(case, logfile.read_text())


def stop(proc):
    if proc is not None and proc.poll() is None:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait()


def run_case(case, server, peer, port, cfg, device, stream, limit):
    path = Path(f"{case}-{port}.json")
    logfile = path.with_suffix(".log")
    before = counters(device)
    proc = None
    result = {}
    ready = False
    try:
        with logfile.open("w") as out:
            args = command(case, server, peer, port, cfg, path, device)
            if server:
                proc = subprocess.Popen(args, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
                until = time.monotonic() + 4
                while proc.poll() is None and time.monotonic() < until:
                    if case == "fio-tcp" and fio.listening("tcp", port):
                        break
                    if case != "fio-tcp" and fio.listening("rdma", port):
                        break
                    time.sleep(0.1)
                if proc.poll() is not None:
                    raise RuntimeError("listener exited")
                send(stream, {"label": case, "ready": True})
                ready = True
                client = receive(stream, case)
                if not client["ok"]:
                    raise RuntimeError("sender failed")
            else:
                reply = receive(stream, case)
                if not reply["ready"]:
                    raise RuntimeError("listener failed to start")
                proc = subprocess.Popen(args, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
            rc = proc.wait(timeout=limit)
            if rc:
                raise RuntimeError(f"benchmark exit {rc}")
        result["metrics"] = output_for(case, server, cfg, path, logfile)
        result["ok"] = True
    except (subprocess.SubprocessError, OSError, RuntimeError, ValueError, KeyError, IndexError) as err:
        log = logfile.read_text(errors="replace") if logfile.exists() else ""
        info = path.read_text(errors="replace")[:240] if path.is_file() else ""
        result.update(ok=False, error=str(err)[:180], detail=(log + " " + info)[-450:])
    finally:
        stop(proc)
    if server and not ready:
        send(stream, {"label": case, "ready": False})
        receive(stream, case)
    send(stream, {"label": case, "ok": result["ok"]})
    if not server:
        result["peer_ok"] = receive(stream, case)["ok"]
    after = counters(device)
    result["counters"] = {k: v-before[k] for k,v in after.items() if k in before and v != before[k]}
    return result


def connect(server, ip, peer, port):
    if server:
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind((ip, port))
            listener.listen()
            listener.settimeout(75)
            conn, address = listener.accept()
            if address[0] != peer:
                conn.close()
                raise RuntimeError("unexpected control peer")
            return conn
    until = time.monotonic() + 70
    while time.monotonic() < until:
        try:
            return socket.create_connection((peer, port), timeout=2, source_address=(ip, 0))
        except OSError:
            time.sleep(.4)
    raise RuntimeError("control peer did not become ready")


def round_port(pass_number, round_number):
    # Each round uses one control listener and at most eight data ports. Keep successive passes
    # away from sockets still in TIME_WAIT and below the default Linux ephemeral port range.
    return 20000 + ((pass_number - 1) % 256) * 32 + (round_number - 1) * 10


def main(env):
    hosts = json.loads(env["KYTE_LAB_HOSTS"])
    server = env["KYTE_LAB_ROLE"] == "server"
    ip, = hosts[env["KYTE_LAB_ROLE"]]
    peer, = hosts["client" if server else "server"]
    step = env["KYTE_LAB_STEP"]
    if step == "prepare":
        return prepare(env, ip, peer)
    pass_number = int(env.get("KYTE_LAB_PASS", "1"))
    receipt_prefix = f"pass-{pass_number}-" if "KYTE_LAB_PASS" in env else ""
    if step == "verify":
        suite = json.loads(env["KYTE_LAB_PARAMS"])["suite"]
        verified = 0
        for number in (1, 2, 3):
            receipt = json.loads(Path(f"{receipt_prefix}round-{number}.receipt").read_text())
            for case in cases(number, suite):
                record = receipt["cases"][case]
                if not record["ok"] or not record.get("peer_ok", True):
                    raise RuntimeError(f"round {number} {case} failed; inspect its saved client and server receipts")
                verified += 1
        return {"completed_cases": verified}
    configure_tools()
    round_ = int(step.split("-")[-1])
    device = json.loads(Path("peer.json").read_text())["device"]
    params = json.loads(env["KYTE_LAB_PARAMS"])
    cfg = dict(block_bytes=BLOCK, size_mib=params["size_mib"])
    records = {}
    port = round_port(pass_number, round_)
    with connect(server, ip, peer, port) as conn:
        conn.settimeout(90)
        with conn.makefile("rwb") as stream:
            hello = {"label": env["KYTE_LAB_RUN"], "pass": pass_number, "round": round_}
            send(stream, hello)
            if receive(stream, env["KYTE_LAB_RUN"]) != hello:
                raise RuntimeError("peer pass or round differs")
            for i, case in enumerate(cases(round_, params["suite"])):
                limit = min(55, int(env["KYTE_LAB_EXPIRY"]) - int(time.time()) - 90)
                if limit < 40:
                    raise RuntimeError("reserved teardown time reached")
                records[case] = run_case(case, server, peer, port + i + 1, cfg, device, stream, limit)
    receipt = {"role": env["KYTE_LAB_ROLE"], "device": device, "round": round_, "cases": records}
    Path(f"{receipt_prefix}round-{round_}.receipt").write_text(json.dumps(receipt))
    return receipt


if __name__ == "__main__":
    print(json.dumps(main(os.environ)))
