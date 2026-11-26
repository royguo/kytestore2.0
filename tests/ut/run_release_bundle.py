#!/usr/bin/env python3
"""Run a moved release on Linux with only its bundled DSOs and the host glibc visible."""
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time

from aio_image import SDK_CONTRACT_RATES, create_image


def exercise(bundle, work):
    moved = work / "moved package"
    shutil.copytree(bundle, moved, symlinks=True)
    subprocess.run(["sha256sum", "--quiet", "-c", "SHA256SUMS"], cwd=moved, check=True)
    lib = moved / "lib"
    prefix = ["bwrap", "--die-with-parent", "--proc", "/proc", "--dev", "/dev", "--ro-bind", "/sys", "/sys",
              "--tmpfs", "/tmp", "--dir", "/run", "--symlink", "/run", "/var/run",
              "--ro-bind", moved, "/release bundle", "--bind", work / "disk", "/disk",
              "--clearenv", "--setenv", "HOME", "/disk",
              "--setenv", "OPENSSL_CONF", "/release bundle/share/kytestore/openssl.cnf", "--chdir", "/disk"]
    # Obtain the platform loader and the glibc libraries actually required by this bundle.
    listing = subprocess.check_output(["ldd", moved / "bin/kytestore_chunkserver"], text=True,
                                      env={k: v for k, v in os.environ.items() if not k.startswith("LD_")})
    for path in re.findall(r"(?:=> |^\s*)(/[^\n]+?) \(0x", listing, re.M):
        if Path(path).resolve().parent != lib:
            name = Path(path).name
            assert re.fullmatch(r"(ld-linux[^/]*|lib(c|m|pthread|resolv|dl|rt|util|anl|mvec)\.so\.\d+)", name), path
            prefix += ["--ro-bind", path, path]
    for config in ("nsswitch.conf", "hosts", "passwd", "group", "localtime"):
        path = Path("/etc") / config
        if path.exists():
            prefix += ["--ro-bind", path, path]

    def command(exe, *args):
        return [*prefix, "--", "/release bundle/bin/" + exe, *map(str, args)]

    image = create_image(work / "disk/data", 128)
    subprocess.run(command("chunk_tools", "--version"), check=True)
    # Even if the host has this SONAME, the isolated loader must report it missing.
    moved_so = lib / "libkytestore_client.so.7"
    main = "int kytestore_test_client_c(int,char**); int main(int n,char**v){return kytestore_test_client_c(n,v);}"
    subprocess.run([os.environ.get("CC", "cc"), "-I", moved / "include", "-I", lib / "kytestore/internal/include", "-x", "c", "-",
                    Path(__file__).with_name("client_c_test.c"), "-L", lib, "-lkytestore_client",
                    f"-Wl,-rpath-link,{lib}", "-Wl,-rpath,$ORIGIN/../lib", "-o", moved / "bin/check_client"],
                   input=main, text=True, check=True)
    moved_so.rename(lib / ".hidden")
    try:
        missing = subprocess.run(command("check_client"), capture_output=True, timeout=5)
        assert missing.returncode and b"libkytestore_client.so.7" in missing.stderr
    finally:
        (lib / ".hidden").rename(moved_so)

    for fresh in (True, False):
        log = work / f"cs-{fresh}.log"
        identity = work / f"pid-{fresh}.json"
        with log.open("w") as output, identity.open("w") as child_info:
            options = ["--format-spdk"] if fresh else []
            args = command("kytestore_chunkserver", 0, *SDK_CONTRACT_RATES, "--disk-data-dir=/disk/data",
                           "--disk-meta-dir=/disk/meta", "--node-config-dir=/disk/node", "--admin-port=0", *options)
            split = args.index("--")
            args[split:split] = ["--info-fd", str(child_info.fileno())]
            proc = subprocess.Popen(args, stdout=output, stderr=subprocess.STDOUT, pass_fds=(child_info.fileno(),))
        address = None
        try:
            until = time.monotonic() + 20
            while True:
                address = re.search(r"listening 127\.0\.0\.1:(\d+)", log.read_text())
                if address:
                    break
                if proc.poll() is not None or time.monotonic() > until:
                    raise RuntimeError(log.read_text()[-3000:])
                time.sleep(.02)
            port = address[1]
            with (work / "rpc.log").open("a") as out:
                if fresh:
                    subprocess.run(command("check_client", port), check=True, stdout=out, stderr=out, timeout=40)
                subprocess.run(command("kyte_chunk_demo", "smoke" if fresh else "verify", port), check=True,
                               stdout=out, stderr=out, timeout=30)
        finally:
            if proc.poll() is None:
                if address:
                    os.kill(json.loads(identity.read_text())["child-pid"], signal.SIGTERM)
                else:
                    proc.terminate()
            try:
                code = proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            if address:
                assert code == 0, (code, log.read_text()[-1000:])
    result = subprocess.check_output(command("chunk_tools", "meta", "check", "--disk-data-dir", "/disk/data",
                                             "--disk-meta-dir", "/disk/meta", "--json"), timeout=10)
    assert json.loads(result)["image_bytes"] == image.stat().st_size
    print("PASS relocated bundle, isolated ELF loader, missing SONAME, public C Client, SPDK AIO restart and offline check")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("usage: run_release_bundle.py UNPACKED_RELEASE SCRATCH_DIR")
    with tempfile.TemporaryDirectory(dir=sys.argv[2], prefix="release-smoke-") as tmp:
        exercise(Path(sys.argv[1]).resolve(), Path(tmp).resolve())
