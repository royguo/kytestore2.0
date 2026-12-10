#!/usr/bin/env python3
"""Run matched client-side fio SEND/RECV and TCP stream measurements on each assigned pair."""

import json
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import sys
import time


def command(*args, timeout=90):
    return subprocess.check_output(args, text=True, stderr=subprocess.STDOUT, timeout=timeout).strip()


def fio():
    return os.environ.get("KYTE_LAB_FIO") or shutil.which("fio", path="/usr/bin:/usr/local/bin") or "fio"


def active_eri(links, devices, interface):
    for line in links.splitlines():
        fields = line.split()
        if len(fields) < 2 or fields[0] != "link" or "netdev" not in fields:
            continue
        device = fields[1].partition("/")[0]
        if (fields[fields.index("netdev") + 1] == interface and "state ACTIVE" in line
                and device in devices.split()
                and (device.startswith("erdma") or
                     (Path("/sys/class/infiniband") / device / "device/driver").resolve().name == "erdma")):
            return device
    raise RuntimeError(f"no active eRDMA verbs device on {interface}; check the image driver and primary ERI")


def preflight(address):
    packages = ("fio", "rdma", "ibv_devinfo", "ss")
    if not all(shutil.which(binary) for binary in packages):
        if not shutil.which("apt-get"):
            raise RuntimeError("prepare the image with fio, both network engines, rdma-core and iproute2")
        command("apt-get", "-q", "update", timeout=150)
        command("apt-get", "-qy", "install", "--no-install-recommends", "fio", "rdma-core", "ibverbs-providers",
                "ibverbs-utils", "iproute2", timeout=180)
    for engine, option in (("rdma", "verb"), ("net", "protocol"), ("netsplice", "protocol")):
        if option not in command(fio(), "--enghelp=" + engine):
            raise RuntimeError("fio lacks the required engine " + engine)
    if shutil.which("modprobe"):
        subprocess.run(["modprobe", "erdma"], capture_output=True)
    links = command("rdma", "link", "show")
    devices = command("ibv_devinfo", "-l")
    interfaces = json.loads(command("ip", "-j", "-4", "addr", "show"))
    interface = next((row["ifname"] for row in interfaces if any(a.get("local") == address for a in row["addr_info"])), None)
    device = active_eri(links, devices, interface)
    return {"fio": command(fio(), "--version"), "interface": interface, "address": address, "erdma_device": device}


def job(engine, server, address, port, cfg, output):
    # netsplice drains a whole receive block across short TCP reads. The measured TCP sender uses the net engine.
    ioengine = ("netsplice" if server else "net") if engine == "tcp" else "rdma"
    args = [fio(), "--name=" + ("receive" if server else "send"), "--ioengine=" + ioengine,
            "--rw=" + ("read" if server else "write"), f"--port={port}", f"--bs={cfg['block_bytes']}",
            f"--size={cfg['size_mib'] * (1 << 20)}", f"--iodepth={cfg.get('depth', 1)}", "--thread=1", "--lat_percentiles=1",
            "--output-format=json", "--eta=never", "--output=" + str(output)]
    if engine == "tcp":
        args.append("--protocol=tcp")
        if server:
            args.append("--listen=1")
    else:
        args.append("--verb=" + ("recv" if server else "send"))
    if not server:
        args.append("--hostname=" + address)
    return args


def measurement(file, direction, cfg):
    # Network receivers in fio 3.x print a listener notice to the output file before the JSON report.
    lines = iter(file.read_text().splitlines(keepends=True))
    header = next((line for line in lines if line.lstrip().startswith("{")), None)
    if header is None:
        raise ValueError(f"missing fio JSON report in {file.name}")
    data = json.loads(header + "".join(lines))
    job_result, = data["jobs"]
    stats = job_result[direction]
    if job_result["error"] or stats["io_bytes"] != cfg["size_mib"] * (1 << 20) or stats["iops"] <= 0:
        raise RuntimeError(f"incomplete fio {direction} measurement in {file.name}")
    result = dict(bytes=stats["io_bytes"], iops=stats["iops"], bandwidth_Bps=stats["bw_bytes"],
                  p99_us=stats["lat_ns"]["percentile"]["99.000000"] / 1000, fio_version=data["fio version"])
    if "50.000000" in stats["lat_ns"]["percentile"]:
        result["p50_us"] = stats["lat_ns"]["percentile"]["50.000000"] / 1000
    if "iodepth_level" in job_result:
        result["iodepth_percent"] = {k: v for k, v in job_result["iodepth_level"].items() if v > 0}
    if "usr_cpu" in job_result and "sys_cpu" in job_result:
        result["cpu_percent"] = job_result["usr_cpu"] + job_result["sys_cpu"]
    return result


def listening(engine, port):
    if engine == "tcp":
        return bool(command("ss", "-H", "-ltn", "sport", "=", ":" + str(port)))
    return any("LISTEN" in line.upper() and any(word.endswith(":" + str(port)) for word in line.split())
               for line in command("rdma", "resource", "show", "cm_id").splitlines())


def receiver(engine, port, prefix, cfg, limit):
    # Own the foreground fio process in a transient systemd unit independent of the Cloud Assistant invocation.
    code = subprocess.run(job(engine, True, "", port, cfg, Path(prefix + ".json")), timeout=limit).returncode
    temporary = Path(prefix + ".status.tmp")
    temporary.write_text(str(code))
    temporary.replace(prefix + ".status")
    return code


def server(engine, port, prefix, cfg, start, run, limit):
    done = Path(prefix + ".status")
    if start:
        unit = "kyte-fio-" + run + "-" + prefix
        command("systemd-run", "--quiet", "--collect", "--service-type=exec", "--unit=" + unit,
                "--property=WorkingDirectory=" + str(Path.cwd()), "--property=LimitMEMLOCK=infinity",
                f"--property=RuntimeMaxSec={limit}",
                sys.executable, str(Path(__file__).resolve()), "receive", engine, str(port), prefix,
                json.dumps(cfg), str(limit))
    deadline = time.monotonic() + min(limit, 45)
    while time.monotonic() < deadline:
        if done.exists():
            if int(done.read_text()) != 0 or start:
                raise RuntimeError("fio receiver failed before the paired measurement finished: " + prefix)
            return measurement(Path(prefix + ".json"), "read", cfg)
        if start and listening(engine, port):
            return {"listening": port}
        time.sleep(0.2)
    raise RuntimeError("timed out waiting for fio receiver: " + prefix)


def main(env):
    cfg = json.loads(env["KYTE_LAB_PARAMS"])
    hosts = json.loads(env["KYTE_LAB_HOSTS"])
    step = env["KYTE_LAB_STEP"]
    index = int(env["KYTE_LAB_INDEX"])
    limit = int(env["KYTE_LAB_EXPIRY"]) - int(time.time()) - 10
    if limit <= 0:
        raise RuntimeError("lab expiry reached")
    if step == "preflight":
        return preflight(hosts[env["KYTE_LAB_ROLE"]][index])
    if step == "compare":
        samples = {engine: [measurement(Path(f"client-{engine}-{n}.json"), "write", cfg)
                            for n in range(1, cfg["rounds"] + 1)] for engine in ("rdma", "tcp")}
        return {"client": index, "server_ip": hosts["server"][index % len(hosts["server"])],
                "block_bytes": cfg["block_bytes"], "size_mib": cfg["size_mib"], "iodepth": 1,
                "samples": samples, "median": {e: {metric: statistics.median(s[metric] for s in rows)
                              for metric in ("iops", "bandwidth_Bps", "p99_us")} for e, rows in samples.items()}}
    action, engine, repeat = step.split("-")
    if action == "run":
        address = hosts["server"][index % len(hosts["server"])]
        port = cfg["port"] + index // len(hosts["server"])
        output = Path(f"client-{engine}-{repeat}.json")
        subprocess.run(job(engine, False, address, port, cfg, output), check=True, timeout=limit)
        return measurement(output, "write", cfg)
    result = {}
    for client in range(index, len(hosts["client"]), len(hosts["server"])):
        port = cfg["port"] + client // len(hosts["server"])
        result[str(client)] = server(engine, port, f"server-{engine}-{repeat}-{client}", cfg, action == "listen",
                                     env["KYTE_LAB_RUN"], limit)
    return result


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "receive":
        _, _, engine, port, prefix, cfg, limit = sys.argv
        sys.exit(receiver(engine, int(port), prefix, json.loads(cfg), int(limit)))
    print(json.dumps(main(os.environ)))
