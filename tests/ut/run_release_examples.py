"""Compile the installed README examples and run them against the installed servers."""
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
    api = guide.split("## Blob API\n", 1)[1].split("## Architecture\n", 1)[0]
    examples = work / "examples"
    examples.mkdir()
    for language, filename in (("c", "blob.c"), ("cpp", "blob.cc"), ("cmake", "CMakeLists.txt")):
        blocks = re.findall(rf"^```{language}\n(.*?)^```$", api, re.M | re.S)
        if not blocks:
            raise ValueError(f"README has no {language} example")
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
