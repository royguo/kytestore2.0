"""Shared eRDMA guest provisioning and provider checks for the network and SDK experiments."""
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tarfile
import time

import fio_network as fio

TOOLS = Path("tools").resolve()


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
