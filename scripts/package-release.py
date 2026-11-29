#!/usr/bin/env python3
"""Stage the CMake installation and verify its ELF runtime closure before publishing."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile


HOST_LIBS = {"libc.so.6", "libm.so.6", "libdl.so.2", "libpthread.so.0", "librt.so.1",
             "libresolv.so.2", "libutil.so.1", "libanl.so.1", "libmvec.so.1"}
CLEAN_ENV = {k: v for k, v in os.environ.items() if k not in ("LD_LIBRARY_PATH", "LD_PRELOAD", "LD_AUDIT")}
CLEAN_ENV["LC_ALL"] = "C"


def output(*args, **kwargs):
    return subprocess.check_output(args, text=True, **kwargs).strip()


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def archive_member(info):
    # A portable installation does not depend on the build account's identity.
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    return info


def cache_values(build):
    pairs = re.findall(r"^(\w+):\w+=(.*)$", (build / "CMakeCache.txt").read_text(), re.M)
    return dict(pairs)


def elf_files(subdir):
    for path in sorted(subdir.iterdir()):
        if path.is_file() and not path.is_symlink():
            with path.open("rb") as stream:
                if stream.read(4) == b"\x7fELF":
                    yield path


def dependencies(binary, env):
    data = output("ldd", binary, env=env)
    for line in data.splitlines():
        if "not found" in line:
            raise RuntimeError(f"{binary.name}: unresolved dependency: {line.strip()}")
        match = re.fullmatch(r"\s*(\S+) => (.+) \(0x[0-9a-f]+\)\s*", line)
        if match:
            name, library = match.groups()
            if name not in HOST_LIBS:
                yield name, Path(library).resolve()
        elif "=>" in line:
            raise RuntimeError(f"Unrecognized loader output: {line}")


def bundle_libraries(build, stage):
    lib = stage / "lib"
    roots = list(elf_files(stage / "bin")) + list(elf_files(lib))
    own = {p.resolve() for p in lib.iterdir() if p.is_file()}
    copied = {}
    for root in roots:
        subprocess.run(["objcopy", "--strip-debug", root], check=True)
        # The build tree still has the search paths for private dependency prefixes.
        for name, source in dependencies(build / root.name, dict(os.environ, LC_ALL="C")):
            target = lib / name
            if target.resolve() in own:
                continue
            if name in copied and copied[name] != source:
                raise RuntimeError(f"Two different libraries provide {name}")
            if name not in copied:
                real = lib / source.name
                if real.exists() and digest(real) != digest(source):
                    raise RuntimeError(f"Conflicting library file {source.name}")
                shutil.copy2(source, real)
                if target != real:
                    target.symlink_to(real.name)
                copied[name] = source
    for binary in list(elf_files(lib)) + list(elf_files(stage / "bin")):
        relative = "$ORIGIN" if binary.parent == lib else "$ORIGIN/../lib"
        if output("patchelf", "--print-rpath", binary) != relative:
            subprocess.run(["patchelf", "--set-rpath", relative, binary], check=True)
    return copied


def verify(stage):
    lib = (stage / "lib").resolve()
    versions = set()
    for binary in list(elf_files(lib)) + list(elf_files(stage / "bin")):
        for name, path in dependencies(binary, CLEAN_ENV):
            if path.parent != lib:
                raise RuntimeError(f"{binary.name} resolves {name} outside the bundle: {path}")
        versions.update(tuple(map(int, s.split("."))) for s in
                        re.findall(r"\bGLIBC_(\d+(?:\.\d+)+)\b", output("readelf", "-V", binary)))
    subprocess.run([stage / "bin/chunk_tools", "--version"], env=CLEAN_ENV, check=True)
    for tool in ("blob_tool", "admin_tool"):
        subprocess.run([stage / "bin" / tool, "--help"], env=CLEAN_ENV, check=True)
    if (stage / "bin/fio_tool").is_file():
        subprocess.run([stage / "bin/fio_tool", "--parse-only", "--name=engine-load", "--filename=check",
                        "--size=4k", "--rw=read"], env=CLEAN_ENV, check=True)
    if (stage / "bin/kytestore_rootserver").is_file():
        subprocess.run([stage / "bin/kytestore_rootserver", "--help"], env=CLEAN_ENV, check=True)
    return ".".join(map(str, max(versions)))


def sdk_isal_archive(cache):
    library = cache.get("KYTE_ISAL_LIBRARY", "")
    headers = cache.get("KYTE_ISAL_INCLUDE_DIR", "")
    if (cache.get("KYTE_ENABLE_ISAL", "").upper() in ("ON", "TRUE", "1", "YES", "Y") and
            headers and not headers.endswith("-NOTFOUND") and library.endswith(".a")):
        return Path(library)
    return None


def notices(stage, cache, libs):
    dest = stage / "share/licenses"
    provided = Path(os.environ["KYTE_LICENSE_DIR"]) if os.environ.get("KYTE_LICENSE_DIR") else None
    if provided:
        shutil.copytree(provided, dest, dirs_exist_ok=True)

    def notice(name, *candidates):
        folder = dest / name
        if folder.is_dir() and any(p.is_file() for p in folder.rglob("*")):
            return
        for p in candidates:
            if p.is_file():
                folder.mkdir(exist_ok=True)
                shutil.copy2(p, folder / p.name)
                return
        raise RuntimeError(f"Supply upstream notices in KYTE_LICENSE_DIR/{name}/")

    spdk = Path(cache["SPDK_ROOT"])
    photon = Path(cache["PHOTON_ROOT"])
    photon_src = Path(cache_values(photon)["CMAKE_HOME_DIRECTORY"]) if (photon / "CMakeCache.txt").exists() else photon
    notice("PhotonLibOS", photon_src / "LICENSE", photon / "LICENSE")
    notice("SPDK", spdk / "LICENSE")
    shutil.copytree(spdk / "dpdk/license", dest / "DPDK", dirs_exist_ok=True)
    for name in ("isa-l", "isa-l-crypto"):
        if (spdk / name / "LICENSE").exists():
            notice(name, spdk / name / "LICENSE")
    doc = Path("/usr/share/doc")
    archive = sdk_isal_archive(cache)
    if archive and archive.resolve() != (spdk / "isa-l/.libs/libisal.a").resolve():
        notice("SDK-ISA-L", archive.parent.parent / "LICENSE", doc / "libisal-dev/copyright")
    notice("protobuf", Path(cache["Protobuf_INCLUDE_DIR"]).parent / "LICENSE", doc / "libprotobuf32/copyright")
    notice("snappy", Path(cache["SNAPPY_INCLUDE_DIR"]).parent / "share/doc/snappy/COPYING",
           doc / "libsnappy1v5/copyright")
    if cache["LIBAIO_LIBRARY"].endswith(".a"):
        notice("libaio", Path(cache["LIBAIO_LIBRARY"]).parent.parent / "share/doc/libaio/COPYING",
               doc / "libaio1/copyright")
    packages = {}
    for soname, source in libs.items():
        if provided and (provided / soname).is_dir():
            notice(soname)
            packages[soname] = soname
            continue
        llvm = re.search(r"(.*/usr)/lib/llvm-(\d+)/", str(source))
        if llvm and soname in ("libc++.so.1", "libc++abi.so.1", "libunwind.so.1"):
            prefix = {"libc++.so.1": "libc++1", "libc++abi.so.1": "libc++abi1", "libunwind.so.1": "libunwind"}[soname]
            package = f"{prefix}-{llvm[2]}"
            notice(package, Path(llvm[1]) / "share/doc" / package / "copyright")
        else:
            package = ""
            if shutil.which("dpkg-query"):
                for path in (str(source), str(source).removeprefix("/usr"), "*/" + source.name):
                    query = subprocess.run(["dpkg-query", "-S", path], capture_output=True, text=True)
                    if query.returncode == 0:
                        package = query.stdout.splitlines()[0].split(":")[0]
                        break
            if not package:
                raise RuntimeError(f"Supply upstream notices in KYTE_LICENSE_DIR/{soname}/")
            notice(package, doc / package / "copyright")
        packages[soname] = package
    if Path("/usr/share/common-licenses").is_dir():
        shutil.copytree("/usr/share/common-licenses", dest / "common-licenses", dirs_exist_ok=True)
    return packages


def revision(root, build, out):
    def git(*args):
        return subprocess.check_output(["git", "-C", root, *args])
    commit = git("rev-parse", "HEAD").decode().strip()
    changes = git("diff", "--binary", "HEAD")
    extra = git("ls-files", "--others", "--exclude-standard", "-z").split(b"\0")
    h = hashlib.sha256(changes)
    dirty = bool(changes)
    for name in filter(None, extra):
        path = root / os.fsdecode(name)
        if any(p != root and path.is_relative_to(p) for p in (build, out)):
            continue
        kind = path.lstat().st_mode
        if stat.S_ISLNK(kind):
            value = os.fsencode(os.readlink(path))
        elif stat.S_ISREG(kind):
            value = digest(path).encode()
        else:
            continue
        h.update(name + b"\0" + value)
        dirty = True
    return commit, h.hexdigest() if dirty else None


def static_inputs(cache):
    spdk = Path(cache["SPDK_ROOT"])
    files = {"SPDK": spdk / "build/lib/libspdk_blob.a",
             "PhotonLibOS": Path(cache["PHOTON_ROOT"]) / "output/libphoton.a"}
    flags = (spdk / "build/include/spdk/config.h").read_text()
    for option, name, archive in (("ISAL", "isa-l", "libisal.a"), ("ISAL_CRYPTO", "isa-l-crypto", "libisal_crypto.a")):
        if re.search(rf"^#define SPDK_CONFIG_{option} 1$", flags, re.M):
            path = spdk / name / ".libs" / archive
            if path.is_file():
                files[name] = path
    sdk_archive = sdk_isal_archive(cache)
    if sdk_archive and ("isa-l" not in files or sdk_archive.resolve() != files["isa-l"].resolve()):
        files["SDK-ISA-L"] = sdk_archive
    for key, name in (("Protobuf_LIBRARY", "protobuf"), ("SNAPPY_LIBRARY", "snappy"), ("LIBAIO_LIBRARY", "libaio")):
        if cache.get(key, "").endswith(".a"):
            files[name] = Path(cache[key])
    result = {name: {"archive": path.name, "sha256": digest(path)} for name, path in files.items()}
    result["DPDK"] = {"version": (spdk / "dpdk/VERSION").read_text().strip()}
    for name, path in (("SPDK", spdk), ("DPDK", spdk / "dpdk")):
        if (path / ".git").exists():
            result[name]["git_commit"] = output("git", "-C", path, "rev-parse", "HEAD")
    return result


def package(root, build, out):
    cache = cache_values(build)
    commit, changes = revision(root, build, out)
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".stage-", dir=out) as tmp:
        stage = Path(tmp) / "install"
        subprocess.run(["cmake", "--install", build, "--prefix", stage], check=True)
        libs = bundle_libraries(build, stage)
        minimum = verify(stage)
        origins = notices(stage, cache, libs)
        manifest = {
            "git_commit": commit, "working_tree_changes_sha256": changes,
            "version": cache["CMAKE_PROJECT_VERSION"], "platform": platform.system(),
            "architecture": platform.machine(), "required_glibc": minimum,
            "compiler": output(cache.get("CMAKE_CXX_COMPILER") or cache["KYTE_CLANGXX"], "--version").splitlines()[0],
            "backend": "spdk-aio", "tools": ["chunk_tools", "stop-chunkserver.py"],
            "servers": [name for name in ("kytestore_chunkserver", "kytestore_metaserver", "kytestore_rootserver")
                        if (stage / "bin" / name).is_file()],
            "demos": ["kyte_chunk_demo", "kyte_spdk_demo"],
            "static_components": static_inputs(cache),
            "runtime_data": {"openssl_config_for_minimal_hosts": "share/kytestore/openssl.cnf",
                             "https_trust_store": "deployment"},
            "runtime_libraries": origins,
            "symlinks": {str(p.relative_to(stage)): os.readlink(p) for p in sorted(stage.rglob("*")) if p.is_symlink()},
        }
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
        listing = stage / "SHA256SUMS"
        listing.write_text("".join(f"{digest(p)}  {p.relative_to(stage)}\n" for p in sorted(stage.rglob("*"))
                                   if p.is_file() and not p.is_symlink()))
        name = f"kytestore-{commit[:12]}{'-dirty' if changes else ''}-linux-{platform.machine()}-{digest(listing)[:12]}"
        archive = Path(tmp) / "release.tar.gz"
        with tarfile.open(archive, "w:gz", compresslevel=5) as tar:
            tar.add(stage, arcname=name, filter=archive_member)
        with (out / ".package.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            target = out / name
            if target.exists():
                if not (target / "SHA256SUMS").is_file() or (target / "SHA256SUMS").read_bytes() != listing.read_bytes():
                    raise RuntimeError(f"Existing output differs: {target}")
                subprocess.run(["sha256sum", "--quiet", "-c", "SHA256SUMS"], cwd=target, check=True)
                if {str(p.relative_to(target)): os.readlink(p) for p in target.rglob("*")
                    if p.is_symlink()} != manifest["symlinks"]:
                    raise RuntimeError(f"Existing output has different library links: {target}")
                verify(target)
            else:
                stage.rename(target)
            archive.replace(out / (name + ".tar.gz"))
        print(f"Bundle: {target}\nArchive: {out / (name + '.tar.gz')}")


if __name__ == "__main__":
    try:
        package(*(Path(arg).resolve() for arg in sys.argv[1:]))
    except (OSError, KeyError, RuntimeError, subprocess.CalledProcessError) as error:
        sys.exit(f"Packaging failed: {error}")
