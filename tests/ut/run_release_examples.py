"""Build the installed README and SDK guide examples and check their bytes on a live cluster."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
from cluster_chaos import Cluster
from postgres_fixture import private_database


def exercise(server, sdk, work):
    docs = sdk / "share/doc/kytestore"
    guide = (docs / "sdk-examples.md").read_text()
    readme = (server / "share/doc/kytestore/getting-started.md").read_text()
    examples = work / "examples"
    examples.mkdir()
    for document, language, filename in ((guide, "c", "blob.c"), (guide, "cpp", "blob.cc"),
                                         (guide, "cmake", "CMakeLists.txt"), (readme, "cpp", "random_read.cc")):
        blocks = re.findall(rf"^```{language}\n(.*?)^```$", document, re.M | re.S)
        if not blocks:
            raise ValueError(f"installed documentation has no source for {filename}")
        (examples / filename).write_text("\n".join(blocks))

    build = examples / "build"
    subprocess.run(["cmake", "-S", examples, "-B", build, f"-DCMAKE_PREFIX_PATH={sdk}"], check=True)
    subprocess.run(["cmake", "--build", build, "--parallel", "2"], check=True)
    # The host's psql may use a private libpq. Only the relocated services and SDK consumers need a clean loader.
    with private_database() as fixture:
        env = {k: v for k, v in fixture.items() if not k.startswith("LD_")}
        cluster = Cluster(server / "bin", env, work, work)
        try:
            cluster.bootstrap()
            for name, message in (("blob_c", "hello from C"), ("blob_cpp", "hello from C++")):
                for mode in ("sync", "async"):
                    output = subprocess.check_output(
                        [build / name, cluster.address, f"release/{name}-{mode}", mode],
                        env=env, text=True, timeout=30)
                    if output != message + "\n":
                        raise AssertionError(f"{name} {mode} returned {output!r}")
                    print(f"PASS {name} {mode} read back {message!r}", flush=True)
                blob_name = f"release/{name}-async"
                samples = subprocess.check_output([build / "random_read", cluster.address, blob_name],
                                                  env=env, text=True, timeout=30).splitlines()
                payload = message.encode()
                if len(samples) != 2:
                    raise AssertionError(f"expected two samples from {blob_name}, got {samples!r}")
                for sample in samples:
                    offset, value = map(int, sample.split())
                    if not 0 <= offset < len(payload) or value != payload[offset]:
                        raise AssertionError(f"incorrect random read from {blob_name}: {sample!r}")
                print(f"PASS README random read on {blob_name}", flush=True)
        except Exception:
            for log in sorted(work.glob("*.log")):
                print(f"{log.name}\n{log.read_text(errors='replace')[-2000:]}", file=sys.stderr)
            raise
        finally:
            cluster.close()
    print("PASS installed C and C++ Blob SDK examples")


def unpack_pair(profile, work):
    # Exercise what a customer downloads, including archive naming, relocation and independent checksums.
    versions = []
    for role in ("server", "sdk"):
        directory = profile / role
        archive, = directory.glob("*.tar.gz")
        subprocess.run(["sha256sum", "--quiet", "-c", archive.name + ".sha256"], cwd=directory, check=True)
        dest = work / role
        dest.mkdir()
        subprocess.run(["tar", "-xzf", archive, "-C", dest, "--strip-components=1"], check=True)
        subprocess.run(["sha256sum", "--quiet", "-c", "SHA256SUMS"], cwd=dest, check=True)
        m = json.loads((dest / "manifest.json").read_text())
        mode = {"debug": "dbg", "release": "rel"}[profile.name]
        runtime = m["cxx_runtime"]
        assert runtime in ("libcxx", "libstdcxx")
        assert (m["package"], m["profile"]) == (role, profile.name)
        assert archive.name == f"kytestore-{role}-{mode}-v{m['version']}-{m['architecture']}-{runtime}.tar.gz"
        versions.append((m["version"], m["git_commit"], m["working_tree_changes_sha256"], m["architecture"], runtime))
    assert versions[0] == versions[1], "mixed server and SDK releases or C++ runtimes"
    return work / "server", work / "sdk"


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3):
        sys.exit("usage: run_release_examples.py SERVER_PREFIX [SDK_PREFIX] | --packages OUTPUT_PROFILE")
    with tempfile.TemporaryDirectory(prefix="release-examples-") as directory:
        work = Path(directory)
        if sys.argv[1] == "--packages" and len(sys.argv) == 3:
            # Keep the output profile's logical name even when it is an atomic symlink.
            sources = unpack_pair(Path(sys.argv[2]).absolute(), work)
            server, sdk = work / "installed server", work / "installed SDK"
            for source, prefix in zip(sources, (server, sdk)):
                subprocess.run([source / "install.sh", "--prefix", prefix], check=True)
        else:
            server, sdk = Path(sys.argv[1]).resolve(), Path(sys.argv[-1]).resolve()
        exercise(server, sdk, work)
