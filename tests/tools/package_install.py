"""Exercise the customer installer with only the tools available on a base Linux host."""
import os
from pathlib import Path
import platform
import shutil
import subprocess


def check_installer(pack, root, scratch):
    commands = scratch / "system tools"
    commands.mkdir()
    for name in ("cat", "chmod", "cmp", "cp", "cut", "dirname", "getconf", "ls", "mkdir", "mktemp", "mv",
                 "readlink", "realpath", "rm", "sha256sum", "sort", "uname", "xargs"):
        (commands / name).symlink_to(shutil.which(name))
    env = dict(os.environ, PATH=str(commands), HOME=str(scratch / "user home"))

    def sums(directory):
        files = (p for p in sorted(directory.rglob("*")) if p.is_file() and not p.is_symlink() and
                 p.name not in ("SHA256SUMS", "extra.tar.gz"))
        (directory / "SHA256SUMS").write_text("".join(f"{pack['digest'](p)}  {p.relative_to(directory)}\n" for p in files))

    def fixture(role, stdlib, minimum="2.17"):
        directory = scratch / f"{role} {stdlib} {minimum}"
        directory.mkdir()
        libs = directory / "libs"
        libs.mkdir()
        shutil.copy2("/bin/true", libs / "libkytestore_sdk.so.1")
        (libs / "libkytestore_sdk.so").symlink_to("libkytestore_sdk.so.1")
        if role == "server":
            (directory / "bin").mkdir()
            for program in pack["SERVERS"]:
                shutil.copy2("/bin/true", directory / "bin" / program)
        manifest = dict(package=role, cxx_runtime=stdlib, architecture=platform.machine(), profile="release",
                        version="2.0.1", required_glibc=minimum, symlinks={"libs/libkytestore_sdk.so": "libkytestore_sdk.so.1"},
                        elf_interpreter=pack["output"]("patchelf", "--print-interpreter", "/bin/true"))
        pack["write_installer"](root / "cmake/release/install.sh.in", directory, manifest)
        sums(directory)
        (directory / "extra.tar.gz").write_text("transport artifact")
        return directory

    def run(directory, *args, error=None):
        p = subprocess.run([directory / "install.sh", *args], env=env, capture_output=True, text=True)
        if error is None:
            assert p.returncode == 0, (args, p.stderr)
        else:
            assert p.returncode and error in p.stderr, (args, p.returncode, p.stderr)
        return p.stdout

    sdk, gnu, server = fixture("sdk", "libcxx"), fixture("sdk", "libstdcxx"), fixture("server", "libcxx")
    run(sdk, "--check")
    run(sdk)
    installed, = (Path(env["HOME"]) / ".local/kytestore").iterdir()
    run(installed, "--check")
    assert "Already installed" in run(sdk)
    assert not (installed / "extra.tar.gz").exists()
    assert (installed / "libs/libkytestore_sdk.so").is_symlink()
    assert "libc++-16-dev" in run(sdk, "--print-deps").split()
    assert "build-essential" in run(gnu, "--print-deps", "development").split()
    assert "python3" in run(server, "--print-deps", "tools").split()
    assert "python3-psycopg2" in run(server, "--print-deps", "benchmarks").split()
    run(sdk, "--print-deps", "postgres", error="unknown dependency set")

    destination = scratch / "dedicated prefix"
    destination.mkdir()
    (destination / "existing-file").write_text("keep")
    run(server, "--prefix", destination, error="empty or new")
    assert (destination / "existing-file").read_text() == "keep"
    (destination / "existing-file").unlink()
    run(server, "--prefix", destination)
    run(destination, "--check")
    run(fixture("sdk", "libcxx", "999.0"), "--check", error="requires glibc 999.0")

    link = sdk / "libs/libkytestore_sdk.so"
    link.unlink()
    link.symlink_to("../extra.tar.gz")
    missing = scratch / "must remain absent"
    run(sdk, "--prefix", missing, error="incorrect link")
    assert not missing.exists()
    elf = gnu / "libs/libkytestore_sdk.so.1"
    elf.write_text("incomplete download")
    run(gnu, "--prefix", missing, error="file verification failed")
    assert not missing.exists()
    sums(gnu)
    run(gnu, "--check", error="cannot load")

    # Exercise the privileged path against a recording APT executable, without modifying the test host.
    apt_log = scratch / "apt.log"
    env["APT_LOG"] = str(apt_log)
    run(server, "--install-deps", "postgres", error="needs APT")
    (commands / "apt-get").write_text('#!/bin/sh\nprintf "%s\\n" "$*" >> "$APT_LOG"\n')
    (commands / "apt-get").chmod(0o755)
    (commands / "id").write_text("#!/bin/sh\necho 1001\n")
    (commands / "id").chmod(0o755)
    run(server, "--install-deps", "postgres", error="as root")
    assert not apt_log.exists()
    (commands / "id").write_text("#!/bin/sh\necho 0\n")
    run(server, "--install-deps", "postgres")
    assert apt_log.read_text().splitlines() == [
        "update", "install -y --no-remove --no-install-recommends postgresql postgresql-client"]
