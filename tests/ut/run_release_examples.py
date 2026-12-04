"""Build the installed README and SDK guide examples and check their bytes on a live cluster."""
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
from cluster_chaos import Cluster
from postgres_fixture import private_database


def exercise(prefix, work):
    docs = prefix / "share/doc/kytestore"
    guide = (docs / "docs/design/sdk-examples.md").read_text()
    readme = (docs / "getting-started.md").read_text()
    examples = work / "examples"
    examples.mkdir()
    for document, language, filename in ((guide, "c", "blob.c"), (guide, "cpp", "blob.cc"),
                                         (guide, "cmake", "CMakeLists.txt"), (readme, "cpp", "random_read.cc")):
        blocks = re.findall(rf"^```{language}\n(.*?)^```$", document, re.M | re.S)
        if not blocks:
            raise ValueError(f"installed documentation has no source for {filename}")
        (examples / filename).write_text("\n".join(blocks))

    build = examples / "build"
    subprocess.run(["cmake", "-S", examples, "-B", build, f"-DCMAKE_PREFIX_PATH={prefix}"], check=True)
    subprocess.run(["cmake", "--build", build, "--parallel", "2"], check=True)
    # Use the installed library search paths even when the builder has a private dependency prefix.
    clean = {k: v for k, v in os.environ.items() if not k.startswith("LD_")}
    with private_database(clean) as env:
        cluster = Cluster(prefix / "bin", env, work, work)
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


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="release-examples-") as directory:
        exercise(Path(sys.argv[1]).resolve(), Path(directory))
