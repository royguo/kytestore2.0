"""Run the public SDK against real RS, MS, a SQL primary and 16 private SPDK AIO disks across 15 node identities."""
from contextlib import ExitStack
from pathlib import Path
import os
import re
import select
import secrets
import signal
import subprocess
import sys
import tempfile
import time

from aio_image import create_image, disk_args
from run_rootserver import TEST_SCOPE, call, wait_placement_disks, wait_ready


def main(ut, rs, ms, cs, scenario="full"):
    disk_policy = scenario == "disk-policy"
    with tempfile.TemporaryDirectory(prefix="blob-cluster.") as tmp, ExitStack() as resources:
        path = Path(tmp)

        def start(name, args, pipe=False):
            log = resources.enter_context((path / (name + ".log")).open("w+"))
            proc = subprocess.Popen(args, stdin=subprocess.PIPE if pipe else None,
                                    stdout=subprocess.PIPE if pipe else log, stderr=log, text=True)
            def stop():
                if proc.poll() is None:
                    proc.send_signal(signal.SIGCONT)
                    proc.terminate()
                    try:
                        proc.wait(10)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()
            resources.callback(stop)
            return proc

        def watch(name, proc, expression):
            deadline = time.monotonic() + 40
            while time.monotonic() < deadline:
                log = (path / (name + ".log")).read_text()
                if match := re.search(expression, log):
                    return match[1]
                if proc.poll() is not None:
                    raise RuntimeError(f"{name} exited {proc.returncode}: {log[-4000:]}")
                time.sleep(0.05)
            raise TimeoutError(f"{name}: {log[-4000:]}")

        subprocess.run([rs, "schema", "apply", f"--cluster-id={TEST_SCOPE}"], check=True)
        admin_token = path / "disk-admin"
        admin_token.write_text(secrets.token_hex(16) + "\n")
        root = start("rs", [rs, "serve", "--port=0", f"--cluster-id={TEST_SCOPE}",
                            f"--disk-admin-token-file={admin_token}"])
        port = int(watch("rs", root, r"listening 127\.0\.0\.1 (\d+)"))
        wait_ready(port)
        addr = f"127.0.0.1:{port}"
        seeds = "--rootserver-endpoints=" + addr
        # A disconnected stderr collector must preserve the ordinary missing-schema status.
        read_end, write_end = os.pipe()
        os.close(read_end)
        with os.fdopen(write_end, "wb") as disconnected:
            check = subprocess.run([ms, "schema", "check", seeds], stderr=disconnected, timeout=10)
        assert check.returncode == 1, check.returncode
        subprocess.run([ms, "schema", "apply", seeds], check=True)
        for value in ("0", "257"):
            invalid = subprocess.run([ms, "serve", seeds, "--physical-max-inflight=" + value],
                                     capture_output=True, text=True, timeout=5)
            assert invalid.returncode == 2 and "physical-max-inflight" in invalid.stderr, invalid
        for value in ("0", "17"):
            invalid = subprocess.run([ms, "serve", seeds, "--physical-claim-workers=" + value],
                                     capture_output=True, text=True, timeout=5)
            assert invalid.returncode == 2 and "physical-claim-workers" in invalid.stderr, invalid
        for value in ("0", "86400001"):
            invalid = subprocess.run([ms, "serve", seeds, "--physical-claim-lease-ms=" + value],
                                     capture_output=True, text=True, timeout=5)
            assert invalid.returncode == 2, invalid
        for key, value in (("rpc-workers", "0"), ("rpc-workers", "129"), ("rpc-workers", "4294967304"),
                           ("metrics-log-interval-seconds", "86401")):
            invalid = subprocess.run([ms, "serve", seeds, f"--{key}={value}"], capture_output=True, text=True, timeout=5)
            assert invalid.returncode == 2 and key in invalid.stderr, invalid
        # The takeover driver waits 30 s for a writer. Allow several physical grants after a worker or disk is stopped.
        ms_args = [ms, "serve", "--writer-group-window=0", "--port=0", seeds, "--session-lease-ms=6000",
                   "--physical-claim-lease-ms=2000",
                   "--unit-capacity-bytes=131072", "--redo-capacity-bytes=131250", "--missing-chunk-grace-ms=1200"]
        if disk_policy:
            ms_args.append("--placement-refresh-ms=100")
        meta = start("ms", [*ms_args, "--metrics-log-interval-seconds=1"])
        meta_port = watch("ms", meta, r"listening 127\.0\.0\.1 (\d+)")
        deadline = time.monotonic() + 15
        while not call(port, ["DISCOVER", "", 0, 64])[7]:
            assert time.monotonic() < deadline and meta.poll() is None
            time.sleep(0.05)

        def check_summary(name, proc, workers):
            line = watch(name, proc, r"(event=ms_performance[^\n]*)")
            assert re.search(r"\binstance_id=[0-9a-f]{32}\b", line), line
            assert f"rpc_workers={workers}" in line.split(), line

        def check_depth(observed, expected_depth, claim_workers=1):
            assert f"kytestore_metaserver_physical_claim_workers {claim_workers}\n" in observed
            assert f"kytestore_metaserver_physical_inflight_limit {expected_depth}\n" in observed
            assert "kytestore_metaserver_physical_cached_disk_limit 128\n" in observed

        check_depth(subprocess.check_output([ms, "metrics", seeds, f"--endpoint=127.0.0.1:{meta_port}"],
                                            text=True), 128)
        driver = start("sdk", [ut, "--case", "blob_cluster_driver", addr, *(["disk-policy"] if disk_policy else [])], True)
        disks = {}

        disk_names = {}

        def check_live():
            for proc in (root, meta, *disks.values()):
                if proc.poll() is not None:
                    raise RuntimeError(f"service {proc.args[0]} exited with {proc.returncode}")

        while True:
            assert select.select([driver.stdout], [], [], 60)[0], (path/"sdk.log").read_text()[-3000:]
            line = driver.stdout.readline().strip()
            if not line:
                code = driver.wait(10)
                if code:
                    log = (path/"sdk.log").read_text()
                    lines = [line for line in log.splitlines() if "photon:0" not in line]
                    for role in ("ms", "successor-ms", "rs"):
                        service_log = path / (role + ".log")
                        if service_log.exists():
                            lines.extend([role, *[msg for msg in service_log.read_text().splitlines()
                                                  if "photon:0" not in msg][-12:]])
                    raise AssertionError((code, "\n".join(lines[-65:])))
                if disk_policy:
                    metrics = subprocess.check_output([ms, "metrics", seeds], text=True)
                    assert re.search(r"kytestore_metaserver_offline_disk_checks_total [1-9]\d*", metrics)
                    return
                metrics = subprocess.check_output([ms, "metrics", seeds, f"--endpoint=127.0.0.1:{meta_port}"], text=True)
                sample = 'kytestore_metaserver_physical_work_attempts_total{operation="inspect_creation",outcome="complete"}'
                # The successor reports its own process counters after MS replacement.
                assert sample in metrics and metrics.endswith("# EOF\n")
                check_depth(metrics, 8, claim_workers=3)
                check_summary("successor-ms", meta, 3)
                break
            if line == "EMPTY":
                expected = set()
                disk_count = 4 if disk_policy else 16
                for i in range(disk_count):
                    node = path / f"node{i % (3 if disk_policy else 15)}"
                    data = path / f"d{i}" / "data"
                    create_image(data, 64)
                    name = f"cs{i}"
                    proc = start(name, [cs, *disk_args(data), "--format-spdk", "--spdk-memory-mib=128", seeds,
                                        f"--node-config-dir={node/'identity'}", f"--heartbeat-interval-seconds={1 if disk_policy else 10}"])
                    registered = watch(name, proc, r"registered (node=[0-9a-f]{32} disk=[0-9a-f]{32})")
                    node_id, disk = (field.split("=")[1] for field in registered.split())
                    expected.add((node_id, disk))
                    disk_names[disk] = name
                    disks[disk] = proc
                assert len(disks) == disk_count
                wait_placement_disks(port, expected, check_live)
            elif line.startswith("POLICY "):
                _, disk, mode = line.split()
                args = [str(Path(rs).with_name("admin_tool")), "disk-policy", "--rs", addr, "--disk", disk,
                        "--ip", "127.0.0.1", "--token-file", str(admin_token)]
                get = subprocess.check_output([*args, "--mode", mode], text=True, timeout=10)
                rev = re.search(r"revision=(\d+)", get)[1]
                assert f"mode={mode} " in subprocess.check_output(args, text=True, timeout=10)
                watch(disk_names[disk], disks[disk], rf"(event=disk_policy_applied disk={disk} mode={mode} revision={rev}\b)")
            elif line in ("PAUSE_CONTROL", "RESUME_CONTROL"):
                sig = signal.SIGSTOP if line == "PAUSE_CONTROL" else signal.SIGCONT
                for proc in (meta, root):
                    proc.send_signal(sig)
            elif line == "STOP_ALL_UNITS" or line.startswith(("STOP_UNIT ", "STOP_UNITS ")):
                damaged = list(disks.values()) if line == "STOP_ALL_UNITS" else [disks[disk] for disk in line.split()[1:]]
                for proc in damaged:
                    proc.send_signal(signal.SIGSTOP)
            elif line.startswith("RESUME_EXCEPT "):
                held = disks[line.split()[1]]
                assert held in damaged
                for proc in damaged:
                    if proc is not held:
                        proc.send_signal(signal.SIGCONT)
                damaged = [held]
            elif line == "RESUME_UNIT":
                for proc in damaged:
                    proc.send_signal(signal.SIGCONT)
            elif line == "START_CREATING":
                creating = start("creating-writer", [ut, "--case", "blob_cluster_driver", addr, "creating-writer"])
            elif line == "STOP_CREATING":
                assert creating.poll() is None
                creating.kill()
                creating.wait(5)
            elif line == "LOSE_WRITER":
                writer = start("lost-writer", [ut, "--case", "blob_cluster_driver", addr, "lost-writer"], True)
                assert select.select([writer.stdout], [], [], 20)[0]
                arm = writer.stdout.readline().strip().split()
                assert len(arm) == 2 and arm[0] == "ARM", arm
                missing = disks[arm[1]]
                meta.send_signal(signal.SIGSTOP)
                writer.stdin.write("continue\n")
                writer.stdin.flush()
                assert select.select([writer.stdout], [], [], 15)[0]
                assert writer.stdout.readline().strip() == "ACK", (path / "lost-writer.log").read_text()[-1000:]
                writer.kill()
                writer.wait(5)
                missing.send_signal(signal.SIGSTOP)
                meta.send_signal(signal.SIGCONT)
            elif line == "REPLACE_MS":
                observed = subprocess.check_output([ms, "metrics", seeds, f"--endpoint=127.0.0.1:{meta_port}"], text=True)
                assert re.search(r'inspect_creation",outcome="complete"\} [1-9]\d*', observed)
                assert re.search(r'inspect_creation",outcome="retry"\} [1-9]\d*', observed)
                check_summary("ms", meta, 8)
                meta.kill()
                meta.wait(5)
                meta = start("successor-ms", [*ms_args, "--physical-max-inflight=8", "--physical-claim-workers=3", "--rpc-workers=3",
                                               "--metrics-log-interval-seconds=1"])
                meta_port = watch("successor-ms", meta, r"listening 127\.0\.0\.1 (\d+)")
                watch("successor-ms", meta, r"MetaServer bound namespace_id=(\d+)")
            elif line == "RETURN_FROZEN_DISK":
                missing.send_signal(signal.SIGCONT)
            else:
                raise AssertionError(line)
            print(line, flush=True)
            driver.stdin.write("continue\n")
            driver.stdin.flush()

        # Exercise the default adaptive-grant path on the same real disks and PostgreSQL catalog. Fix the MS endpoint so
        # an existing RS membership entry leads to the new process immediately.
        meta.terminate()
        meta.wait(10)
        private_args = [arg if arg != "--port=0" else f"--port={meta_port}" for arg in ms_args
                        if not arg.startswith("--writer-group-window=")]
        # A returning disk can have a failed page from the previous, longer inventory cadence.
        meta = start("private-ms", [*private_args, "--writer-group-disk-reuse=1", "--inventory-interval-seconds=1",
                                    "--metrics-log-interval-seconds=0"])
        watch("private-ms", meta, r"MetaServer bound namespace_id=(\d+)")
        for mode in ("private-groups", "private-writer", "private-takeover", "private-writer-empty",
                     "private-takeover-empty"):
            child = start(mode, [ut, "--case", "blob_cluster_driver", addr, mode], mode != "private-groups")
            if mode.startswith("private-writer"):
                assert select.select([child.stdout], [], [], 35)[0]
                ack = child.stdout.readline().strip().split()
                assert len(ack) == 2 and ack[0] == "ACK_PRIVATE", (path / (mode + ".log")).read_text()[-4000:]
                child.kill()
                child.wait(5)
                missing = disks[ack[1]]
                missing.send_signal(signal.SIGSTOP)
                continue
            if mode.startswith("private-takeover"):
                # The old disk stays paused across both checks. First prove autonomous MS publication,
                # then independently acquire a writer and verify every acknowledged byte through the SDK.
                for expected in ("FENCED_PRIVATE", "RECOVERED_PRIVATE"):
                    ready = select.select([child.stdout], [], [], 50)[0]
                    observed = child.stdout.readline().strip() if ready else None
                    assert observed == expected, (expected, observed, (path / (mode + ".log")).read_text()[-4000:],
                                                  (path / "private-ms.log").read_text()[-4000:])
                    if expected == "FENCED_PRIVATE":
                        child.stdin.write("continue\n")
                        child.stdin.flush()
                missing.send_signal(signal.SIGCONT)
                child.stdin.write("continue\n")
                child.stdin.flush()
            # Private Groups checks two complete inventories for each of three layouts. Each walk owns its deadline.
            if child.wait(150 if mode == "private-groups" else 45):
                raise AssertionError((mode, (path / (mode + ".log")).read_text()[-4000:],
                                      (path / "private-ms.log").read_text()[-4000:]))

        metrics = subprocess.check_output([ms, "metrics", seeds, f"--endpoint=127.0.0.1:{meta_port}"], text=True)
        check_depth(metrics, 128)
        assert "event=ms_performance" not in (path / "private-ms.log").read_text()


if __name__ == "__main__":
    main(*sys.argv[1:])
