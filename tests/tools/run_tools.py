"""Exercise operator tools and the real fio SDK engine against a private loopback cluster."""
from contextlib import ExitStack
from pathlib import Path
import json
import os
import re
import secrets
import tempfile
from unittest.mock import patch
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ut"))
from run_rootserver import TEST_SCOPE, call, membership_cs, running, wait_placement_disks


def run(*args, ok=True):
    p = subprocess.run(args, capture_output=True, text=True, timeout=45)
    assert (p.returncode == 0) == ok, (args, p.returncode, p.stdout[-1800:], p.stderr[-2000:])
    return p.stdout


def main(rs, ms, cs, blob, admin, *fio):
    run(rs, "schema", "apply", f"--cluster-id={TEST_SCOPE}")
    with ExitStack() as stack:
        token = Path(stack.enter_context(tempfile.TemporaryDirectory())) / "admin"
        token.write_text(secrets.token_hex(16))
        stack.enter_context(patch.dict(os.environ, KYTE_RS_DISK_ADMIN_TOKEN_FILE=str(token)))
        port = stack.enter_context(running(rs))
        seeds = os.environ["KYTE_ROOTSERVER_ENDPOINTS"] = f"127.0.0.1:{port}"
        arg = "--rootserver-endpoints=" + seeds
        run(ms, "schema", "apply", arg)
        meta = subprocess.Popen([ms, "serve", "--port=0", arg], stdout=subprocess.DEVNULL)
        def stop_ms():
            meta.terminate()
            assert meta.wait(timeout=10) == 0
        stack.callback(stop_ms)
        deadline = time.monotonic() + 15
        while not (endpoints := call(port, ["DISCOVER", "", 0, 64])[7]):
            assert meta.poll() is None and time.monotonic() < deadline
            time.sleep(0.05)
        disk_process = stack.enter_context(ExitStack())
        _, wait = disk_process.enter_context(membership_cs(cs, seeds))
        node, disk = wait(r"registered node=([0-9a-f]{32}) disk=([0-9a-f]{32})")
        wait_placement_disks(port, {(node, disk)}, lambda: None)
        assert f"disk={disk} node={node}" in run(admin, "topology")
        policy = [admin, "disk-policy", "--disk", disk, "--ip", "127.0.0.1"]
        assert "mode=active revision=0" in run(*policy)
        run(*policy, "--node", "f" * 32, "--mode", "offline", ok=False)
        run(*policy, "--mode", "typo", ok=False)
        assert "mode=no-allocate revision=1" in run(*policy, "--mode", "no-allocate")
        assert f"disk={disk}" in run(admin, "disks", "--restricted", "1")
        assert "placement=0" in run(admin, "disks", "--limit", "1")
        assert "prior_lease_remaining_us=0" in run(*policy, "--wait-ms", "5000")
        run(*policy, "--mode", "offline", "--revision", "0", ok=False)
        assert "mode=active revision=2" in run(*policy, "--mode", "active", "--revision", "1")
        # RS commits the desired revision before the next CS heartbeat opens local Create admission.
        wait(rf"event=disk_policy_applied disk={disk} mode=active revision=2\b")
        wait_placement_disks(port, {(node, disk)}, lambda: None)
        assert f"after={disk}" in run(admin, "disks", "--limit", "1")
        assert run(admin, "disks", "--after", disk) == ""
        metrics = run(admin, "metrics", "--endpoint", "%s:%d" % endpoints[0])
        assert metrics.endswith("# EOF\n") and "kytestore_metaserver_physical_inflight_limit 128\n" in metrics
        assert "kytestore_metaserver_physical_peak_inflight_packets " in metrics
        run(admin, "metrics", "--endpoint", "127.0.0.1:1", ok=False)
        assert run(admin, "logs", "--file", __file__, "--bytes", "16") == Path(__file__).read_text()[-16:]
        run(admin, "logs", "--file", __file__, "--bytes", "0", ok=False)
        def create(name):
            value = run(blob, "create", "--name", name, "--capacity", "4194304", "--copies", "1").strip()
            assert re.fullmatch("[0-9a-f]{32}", value)
            return value
        first = create("tool/")
        second = create("tool/z")
        other = create("other")
        occupied = create("publish")
        move = [blob, "rename", "--id", other, "--name", "other", "--new-name", "publish"]
        run(*move, ok=False)
        run(*move, "--mode", "typo", ok=False)
        assert run(blob, "lookup", "--name", "publish").strip() == occupied
        run(*move, "--mode", "replace-existing")
        assert run(blob, "lookup", "--name", "publish").strip() == other
        run(blob, "stat", "--id", occupied, ok=False)
        run(blob, "link", "--id", first, "--name", "tool/link")
        assert run(blob, "list", "--prefix", "tool/", "--limit", "2").splitlines() == [
            first + "\ttool/", first + "\ttool/link", "has_more=1"]
        run(blob, "rename", "--id", first, "--name", "tool/link", "--new-name", "new-name")
        assert run(blob, "list", "--prefix", "tool/", "--after", "tool/link").splitlines() == [
            second + "\ttool/z", "has_more=0"]
        assert run(blob,"list","--prefix","absent") == "has_more=0\n"
        run(blob, "list", "--prefix", "tool/", "--after", "other", ok=False)
        run(blob, "list", "--limit", "257", ok=False)
        assert run(blob, "lookup", "--name", "new-name").strip() == first
        assert "readable_bytes=0" in run(blob, "check", "--id", first)
        metrics = run(admin, "metrics", "--endpoint", "%s:%d" % endpoints[0])
        assert metrics.count("# EOF\n") == 1 and len(metrics) < (1 << 24)
        # The catalog fast path and streamed read-map path both reach the same node-level counters.
        for operation in ("create_blob", "lookup_blob", "list_blobs", "open_read"):
            assert re.search(rf'kytestore_metaserver_rpc_requests_total\{{operation="{operation}",'
                             r'outcome="ok"\} [1-9]\d*\n', metrics), (operation, metrics)

        if fio:
            base = [fio[0], "--name=blob", "--filename=tool/z", "--size=64k", "--bs=4k",
                    "--iodepth=4", "--thread=1", "--output-format=json", "--verify=crc32c",
                    "--verify_state_save=0", "--verify_state_load=0"]
            def amount(direction, *opts):
                result = json.loads(run(*base, *opts))
                job = result["jobs"][0]
                assert job["error"] == 0 and job[direction]["io_bytes"] == 65536, job
            amount("write", "--rw=write", "--do_verify=0")
            assert "readable_bytes=65536" in run(blob, "check", "--id", second)
            amount("read", "--rw=randread")
            run(*base, "--rw=randwrite", ok=False)
            run(*base, "--rw=write", ok=False)
            assert "eof=65536" in run(blob,"stat","--id",second)
        run(blob,"unlink","--id",first,"--name","new-name")
        run(blob,"delete","--id",first)
        run(blob,"lookup","--name","tool/",ok=False)
        assert run(blob,"list","--prefix","tool/").splitlines() == [second+"\ttool/z","has_more=0"]
        if fio:
            # The metadata stays available. A missing sole copy must never be reported as readable.
            disk_process.close()
            run(blob, "check", "--id", second, ok=False)


if __name__ == "__main__":
    main(*sys.argv[1:])
