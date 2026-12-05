"""Run the exact cloud read-back probe on real loopback RS/MS/CS instances and a private Postgres database."""

from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests/ut"))
sys.path.insert(0, str(ROOT / "deploy/aliyun"))
from topology import CS
from run_rootserver import TEST_SCOPE, membership_cs, running, wait_placement_disks


def main(build, packaged_driver=None):
    rs, ms, cs = (build / ("kytestore_" + s) for s in ("rootserver", "metaserver", "chunkserver"))
    with ExitStack() as stack:
        driver = packaged_driver or build / "mini_cluster_bench"
        subprocess.run([rs, "schema", "apply", f"--cluster-id={TEST_SCOPE}"], check=True)
        port = stack.enter_context(running(str(rs)))
        addr = f"127.0.0.1:{port}"
        seeds = "--rootserver-endpoints=" + addr
        subprocess.run([ms, "schema", "apply", seeds], check=True)
        meta = subprocess.Popen([ms, "serve", "--port=0", "--unit-capacity-bytes=4194304", seeds])
        def stop_ms():
            meta.terminate()
            meta.wait(timeout=15)
        stack.callback(stop_ms)
        disks = set()
        for _ in range(CS.count):
            _, logged = stack.enter_context(membership_cs(str(cs), addr))
            disks.add(logged(r"registered node=([0-9a-f]{32}) disk=([0-9a-f]{32})"))
        wait_placement_disks(port, disks, lambda: None)
        env = dict(os.environ, LD_LIBRARY_PATH=str(build) + ":" + os.environ.get("LD_LIBRARY_PATH", ""))
        acknowledged = 0
        for phase in ("append", "pread"):
            epoch = int(time.time()) + 2
            proc = subprocess.run([driver, phase, addr, "cross-client", str(epoch), "2", "1", "1"],
                                  env=env, capture_output=True, text=True, timeout=45)
            assert proc.returncode == 0, (proc.stdout, proc.stderr)
            receipt = json.loads(proc.stdout)
            assert receipt["ops"] > 0 and receipt["errors"] == 0
            assert sum(receipt["bins_us"]) == sum(receipt["interval_ops"]) == receipt["ops"]
            if phase == "append":
                acknowledged = receipt["ops"] + receipt["late"]
            else:
                assert receipt["published_blocks"] == acknowledged
            print(json.dumps(receipt), flush=True)


if __name__ == "__main__":
    main(*map(Path, sys.argv[1:]))
