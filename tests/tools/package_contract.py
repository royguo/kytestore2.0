"""Check the shared product version, public CMake package and binary runtime labels."""
from pathlib import Path
import json
import os
import re
import runpy
import shutil
import subprocess
import sys
import tarfile
import tempfile

from package_install import check_installer


def check_plugin_launcher(root, scratch):
    checkout = scratch / "plugin checkout"
    plugin = checkout / "plugin/rocksdb"
    plugin.mkdir(parents=True)
    launcher = shutil.copy2(root / "build_plugins.sh", checkout)
    driver = plugin / "build.sh"
    driver.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
    driver.chmod(0o755)
    # Invoke from a different directory. The root SDK and output must stay anchored to the checkout.
    for profile in ("debug", "release"):
        sdk = checkout / "output" / profile / "sdk"
        sdk.mkdir(parents=True)
        (sdk / "manifest.json").write_text("{}\n")
        args = ["--build-dir", "build with spaces"]
        actual = subprocess.check_output([launcher, "--plugin", "rocksdb", *args], cwd=scratch, text=True)
        assert actual.splitlines() == ["--sdk", str(sdk), "--output", str(checkout / "output/rocksdb"), *args]
    for args in ([], ["--plugin"], ["--plugin", ""], ["--plugin", "object"], ["--plugin", "../rocksdb"]):
        result = subprocess.run([launcher, *args], cwd=scratch, capture_output=True)
        assert result.returncode == 2, (args, result)


def check(build, scratch):
    root = Path(__file__).resolve().parents[2]
    check_plugin_launcher(root, scratch)
    cases = [("unknownsdk", "Unknown SDK binding"), ("java,,python", "Invalid bindings list"),
             ("", "comma-separated list")]
    if not (root / "bindings/python/CMakeLists.txt").exists():
        cases.extend((s, "not implemented") for s in ("python", "java,python", "python,java"))
    for selection, reason in cases:
        unused = scratch / "invalid-build"
        result = subprocess.run([root / "build.sh", f"--bindings={selection}", "--build-dir", unused],
                                capture_output=True, text=True)
        assert result.returncode == 2 and reason in result.stderr and not unused.exists(), result
    pack = runpy.run_path(str(root / "scripts/package-release.py"))
    check_installer(pack, root, scratch)
    cache = pack["cache_values"](build)
    version = cache["CMAKE_PROJECT_VERSION"]
    stdlib = cache["KYTE_CXX_STDLIB"]
    for runtime in ("libcxx", "libstdcxx"):
        for role in ("server", "sdk"):
            name = pack["archive_name"](role, "release", version, "x86_64", runtime)
            assert name == f"kytestore-{role}-rel-v{version}-x86_64-{runtime}"
    for name in ("chunk_tools", *pack["SERVERS"]):
        program = build / name
        if program.exists():
            assert subprocess.check_output([program, "--version"], text=True).strip() == f"{name} {version}"

    # A library copied from the wrong build tree must fail even if its filename and SONAME match.
    library = build / "libkytestore_sdk.so"
    other = "libstdcxx" if stdlib == "libcxx" else "libcxx"
    try:
        pack["verify_stdlib"](library, other)
    except RuntimeError as error:
        assert "C++ runtime" in str(error)
    else:
        raise AssertionError("accepted an incorrectly labelled C++ standard library")
    pack["verify_stdlib"](library, stdlib)
    if (build / "libkytestore_client.so").exists():
        pack["verify_stdlib"](build / "libkytestore_client.so", stdlib)
    # A C dependency can introduce the wrong runtime indirectly even when the executable links the right one.
    shim = scratch / "libconsumer.so"
    subprocess.run([os.environ.get("CC", "cc"), "-x", "c", "-", "-x", "none", "-shared", "-fPIC",
                    "-Wl,--no-as-needed", library, f"-Wl,-rpath,{build}", "-o", shim],
                   input="int consumer(void) { return 0; }\n", text=True, check=True)
    dependencies = dict(pack["dependencies"](shim, os.environ, stdlib))
    assert pack["STDLIB"][stdlib] in dependencies
    try:
        list(pack["dependencies"](shim, os.environ, other))
    except RuntimeError as error:
        assert "loads" in str(error) and "build" in str(error)
    else:
        raise AssertionError("accepted the other standard library through a C dependency")

    # Independently valid downloads with the same product version can still come from different runtime builds.
    sys.path.insert(0, str(root / "tests/ut/integration"))
    unpack_pair = runpy.run_path(str(root / "tests/ut/integration/run_release_examples.py"))["unpack_pair"]
    profile = scratch / "release"
    extracted = scratch / "extracted"
    extracted.mkdir()
    for role, runtime in (("server", stdlib), ("sdk", other)):
        dest = profile / role
        dest.mkdir(parents=True)
        name = pack["archive_name"](role, "release", version, "x86_64", runtime)
        archive = dest / (name + ".tar.gz")
        manifest = dest / "manifest.json"
        manifest.write_text(json.dumps(dict(package=role, version=version, profile="release", architecture="x86_64",
                                            git_commit="same", working_tree_changes_sha256=None, cxx_runtime=runtime)))
        sums = dest / "SHA256SUMS"
        sums.write_text(f"{pack['digest'](manifest)}  manifest.json\n")
        with tarfile.open(archive, "w:gz") as tar:
            for member in (manifest, sums):
                tar.add(member, arcname=f"{name}/{member.name}")
        (dest / (archive.name + ".sha256")).write_text(f"{pack['digest'](archive)}  {archive.name}\n")
    try:
        unpack_pair(profile, extracted)
    except AssertionError as error:
        assert "mixed server and SDK" in str(error)
    else:
        raise AssertionError("accepted a mixed-runtime server and SDK pair")

    prefix = scratch / "installed SDK"
    for component in ("Runtime", "SDK"):
        subprocess.run(["cmake", "--install", build, "--prefix", prefix, "--component", component], check=True)
    assert not (prefix / "bin").exists() and not list(prefix.rglob("chunk_sdk.h"))
    assert not (prefix / "docs").exists() and not (prefix / "aiops").exists()
    assert f'#define KYTESTORE_VERSION_STRING "{version}"' in (prefix / "include/kytestore/version.h").read_text()
    if "java" in cache.get("KYTE_BINDINGS", "").split(";"):
        java = prefix / "bindings/java"
        assert (java / f"kytestore-blob-{version}.jar").is_file()
        assert (java / f"kytestore-blob-{version}.pom").is_file()
        assert (java / "examples/BlobExample.java").is_file()
        assert (prefix / cache["CMAKE_INSTALL_LIBDIR"] / "libkytestore_java.so").is_file()
    else:
        assert not (prefix / "bindings").exists()

    # An operator may work from a relocated installation without the source checkout. Preserve public documents
    # and their relative links while leaving developers' private notes on the build host.
    server = scratch / "installed server documentation"
    subprocess.run(["cmake", "--install", build, "--prefix", server, "--component", "ServerDocs"], check=True)
    for path in ("README.md", "CONTRIBUTING.md", "LICENSE", "THIRD_PARTY.md",
                 "tools/README.md", "tools/bench_tool/README.md", "tests/README.md", "TODO.md", "assets/kytestore-architecture.png",
                 "releases/README.md", "plugin/rocksdb/README.md", "plugin/rocksdb/examples/README.md",
                 f"releases/v{version}.md"):
        assert (server / path).read_bytes() == (root / path).read_bytes(), path
    guide = server / pack["AGENT_GUIDE"]
    assert guide.read_bytes() == (root / "tools/aiops/skills.md").read_bytes()
    assert (server / pack["DOCS_INDEX"]).is_file()
    for reference in re.findall(r"`([\w./-]+\.md)`", guide.read_text()):
        assert (server / reference).is_file(), reference
    # Relative screenshots must open when the operator reads a guide from the installed package.
    for page in (server / "docs/guides").rglob("*.md"):
        for image in re.findall(r"\]\((images/[^)]+)\)", page.read_text()):
            assert (page.parent / image).is_file(), (page, image)
    private_notes = {Path("docs/discussion"), Path("docs/discussions")}
    for directory in private_notes:
        assert not (server / directory).exists(), directory
    for directory in ("docs", "releases"):
        for source in (root / directory).rglob("*"):
            relative = source.relative_to(root)
            if not private_notes.intersection(relative.parents) and source.is_file() and source.name != ".gitkeep":
                assert (server / relative).read_bytes() == source.read_bytes(), relative

    consumer = scratch / "project"
    consumer.mkdir()
    (consumer / "example.c").write_text('#include <kytestore/c/blob.h>\n#include <kytestore/version.h>\nint main(void){return 0;}\n')
    (consumer / "CMakeLists.txt").write_text(f"""cmake_minimum_required(VERSION 3.20)
project(consumer LANGUAGES C)
find_package(KyteStoreClient {version} EXACT CONFIG REQUIRED)
if(TARGET KyteStore::client OR NOT TARGET KyteStore::sdk)
  message(FATAL_ERROR "Incorrect public SDK targets")
endif()
add_executable(example example.c)
target_link_libraries(example PRIVATE KyteStore::sdk)
""")
    subprocess.run(["cmake", "-S", consumer, "-B", scratch / "consumer-build", f"-DCMAKE_PREFIX_PATH={prefix}"], check=True)
    if (build / "libkytestore_client.so").exists():
        subprocess.run(["cmake", "--install", build, "--prefix", prefix, "--component", "InternalClient"], check=True)
        # The internal wrapper exposes std::span. Importing its target must enable C++20 in a C++17 project.
        (consumer / "internal.cc").write_text('#include <kytestore/chunk_sdk.h>\n')
        (consumer / "CMakeLists.txt").write_text("""cmake_minimum_required(VERSION 3.20)
project(internal_consumer LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 17)
find_package(KyteStoreClient CONFIG REQUIRED)
add_library(wrapper OBJECT internal.cc)
target_link_libraries(wrapper PRIVATE KyteStore::client)
""")
        directory = scratch / "internal-build"
        subprocess.run(["cmake", "-S", consumer, "-B", directory, f"-DCMAKE_PREFIX_PATH={prefix}"], check=True)
        subprocess.run(["cmake", "--build", directory, "--target", "wrapper"], check=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="package-contract-") as temp:
        check(Path(sys.argv[1]), Path(temp))
