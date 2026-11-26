"""Build the shipped README examples and verify their round trips on the packaged servers."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
from cluster_chaos import Cluster
from mysql_fixture import private_database


def exercise(prefix, work):
    guide = (prefix / "share/doc/kytestore/getting-started.md").read_text()
    examples = work / "examples"
    examples.mkdir()
    for language, filename in (("c", "blob.c"), ("cpp", "blob.cc"), ("cmake", "CMakeLists.txt")):
        body, = re.findall(rf"^```{language}\n(.*?)^```$", guide, re.M | re.S)
        (examples / filename).write_text(body)

    build = examples / "build"
    subprocess.run(["cmake", "-S", examples, "-B", build, f"-DCMAKE_PREFIX_PATH={prefix}"], check=True)
    subprocess.run(["cmake", "--build", build, "--parallel", "2"], check=True)
    manifest = json.loads((prefix / "manifest.json").read_text())
    servers = {"kytestore_chunkserver", "kytestore_metaserver", "kytestore_rootserver"}
    if set(manifest["servers"]) != servers:
        raise RuntimeError(f"Incomplete server manifest: {manifest['servers']}")
    # Use the installed library search paths even when the builder has a private dependency prefix.
    clean = {k: v for k, v in os.environ.items() if not k.startswith("LD_")}
    with private_database(clean) as env:
        cluster = Cluster(prefix / "bin", env, work, work)
        try:
            cluster.bootstrap()
            for name in ("blob_c", "blob_cpp"):
                subprocess.run([build / name, cluster.address, "release/" + name], env=env, check=True, timeout=30)
        except Exception:
            for log in sorted(work.glob("*.log")):
                print(f"{log.name}\n{log.read_text(errors='replace')[-2000:]}", file=sys.stderr)
            raise
        finally:
            cluster.close()
    print("PASS packaged C and C++ Blob create, append, close, reopen and read")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="release-examples-") as directory:
        exercise(Path(sys.argv[1]).resolve(), Path(directory))
