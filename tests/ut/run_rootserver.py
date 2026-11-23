"""Exercise independent RootServer processes sharing one private MySQL database."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
from dataclasses import dataclass, replace
from pathlib import Path
import re
import os
import selectors
import socket
import subprocess
import sys
import tempfile
import time
import uuid

from aio_image import create_image, disk_args


def identity():
    return uuid.uuid4().hex


@dataclass(frozen=True)
class Report:
    node: str
    disk: str
    port: int
    attempt: str
    period: int = 15
    ip: str = "127.0.0.1"
    sn: int = 1

    def fields(self, session=0):
        return ["REPORT", self.node, self.disk, self.ip, self.port, self.period, session, self.attempt, self.sn]


def call(port, fields, *, drop=False):
    frame = "\t".join(map(str, ["KRS1", *fields])).encode()
    assert len(frame) < 384
    with socket.create_connection(("127.0.0.1", port), timeout=4) as conn:
        conn.sendall(frame.ljust(384, b"\0"))
        if drop:
            return
        response = conn.makefile("rb").read(384)
        assert len(response) == 384, response
    version, kind, code, session, wait, ip, port, reason = response.rstrip(b"\0").decode().split("\t")
    assert (version, kind) == ("KRS1", "REPLY")
    return int(code), int(session), int(wait), ip, int(port), reason


def expect(port, fields, code=0):
    result = call(port, fields)
    assert result[0] == code, (fields, result)
    return result


@contextmanager
def running(binary):
    process = subprocess.Popen([binary, "serve", "--port=0"], stdout=subprocess.PIPE, text=True)
    try:
        with selectors.DefaultSelector() as ready:
            ready.register(process.stdout, selectors.EVENT_READ)
            assert ready.select(10), "RootServer startup timed out"
        line = process.stdout.readline().split()
        assert line[:2] == ["listening", "127.0.0.1"], (line, process.poll())
        yield int(line[2])
    finally:
        process.terminate()
        assert process.wait(timeout=10) == 0
        process.stdout.close()


def same_attempt_and_fencing(a, b):
    old = Report(identity(), identity(), 31001, identity())
    route = ["RESOLVE", old.node, old.disk]
    call(a, old.fields(), drop=True)
    # Resolve through a different RS before retrying, proving the dropped reply committed.
    deadline = time.monotonic() + 3
    while True:
        observed = call(b, route)
        if observed[0] != 2:
            assert observed[0] == 0, observed
            break
        assert time.monotonic() < deadline
        time.sleep(0.01)
    first = expect(b, old.fields())[1]
    assert first and expect(a, old.fields())[1] == first
    with ThreadPoolExecutor(max_workers=8) as pool:
        peers = [a, b] * 12
        assert all(reply[1] == first for reply in pool.map(lambda peer: expect(peer, old.fields()), peers))
    expect(a, replace(old, disk=identity()).fields(), 4)
    fresh = replace(old, attempt=identity())
    current = expect(b, fresh.fields())[1]
    assert current != first
    expect(a, old.fields(first), 4)
    expect(a, old.fields(), 4)
    expect(a, replace(fresh, node=identity(), attempt=identity()).fields(), 4)
    expect(b, ["RESOLVE", identity(), old.disk], 2)
    assert expect(a, route)[3:5] == (old.ip, old.port)
    # The same listener can acquire a new disk. Its old disk stays bound to its node.
    replacement = replace(fresh, node=identity(), disk=identity(), attempt=identity())
    expect(a, replacement.fields())
    expect(b, route, 11)
    expect(a, fresh.fields(current), 4)
    expect(a, replace(fresh, node=replacement.node, attempt=identity()).fields(), 4)
    expect(a, ["bad", old.node, old.disk], 26)


def delayed_heartbeat(a, b):
    holder = Report(identity(), identity(), 31008, identity(), period=1)
    session = expect(a, holder.fields())[1]
    longer = replace(holder, sn=2, period=15)
    expect(b, longer.fields(session))
    expect(a, holder.fields(session), 4)
    expect(a, holder.fields(), 4)
    expect(b, replace(longer, period=1).fields(session), 4)
    contender = replace(holder, port=31009, attempt=identity())
    assert expect(a, contender.fields(), 8)[2] > 20_000_000
    expect(b, replace(longer, sn=3, period=1).fields(session))


def competing(a, b):
    one = Report(identity(), identity(), 31002, identity(), period=1)
    two = replace(one, port=31003, attempt=identity())
    with ThreadPoolExecutor(max_workers=2) as pool:
        calls = [pool.submit(call, a, one.fields()), pool.submit(call, b, two.fields())]
        replies = [x.result() for x in calls]
    assert sorted(x[0] for x in replies) == [0, 8], replies
    winner, loser = (one, two) if not replies[0][0] else (two, one)
    session = next(x[1] for x in replies if x[0] == 0)
    assert expect(b, loser.fields(), 8)[2] > 0
    time.sleep(1.1)
    expect(a, winner.fields(session))
    assert expect(b, loser.fields(), 8)[2] > 1_000_000
    time.sleep(1.1)
    expect(b, loser.fields(), 8)
    time.sleep(1.1)
    expect(a, ["RESOLVE", one.node, one.disk], 11)
    expect(a, winner.fields(), 2)
    expect(b, loser.fields())
    expect(a, winner.fields(session), 4)


def siblings(a, b):
    old = Report(identity(), identity(), 31004, identity(), period=1)
    sibling = replace(old, disk=identity(), port=31005, attempt=identity())
    new = replace(old, ip="127.0.0.2", attempt=identity())
    expect(a, old.fields())
    token = expect(b, sibling.fields())[1]
    expect(a, new.fields(), 8)
    time.sleep(1.1)
    expect(b, sibling.fields(token))
    expect(a, new.fields(), 8)
    time.sleep(1.1)
    expect(b, ["RESOLVE", old.node, old.disk], 11)
    expect(a, new.fields(), 8)
    time.sleep(1.1)
    expect(a, new.fields())
    expect(b, sibling.fields(token), 4)


def live_cs(binary, client, a, b, stop_first):
    with tempfile.TemporaryDirectory(prefix="root-cs.", dir=Path.cwd()) as tmp:
        path = Path(tmp)
        data, meta, node = path / "data", path / "meta", path / "node"
        create_image(data)
        with (path / "cs.log").open("w+") as log:
            argv = [binary, *disk_args(data, meta), "--format-spdk", "--heartbeat-interval-seconds=1",
                    f"--rootserver-endpoints=localhost:{a},127.0.0.1:{b}", f"--node-config-dir={node}"]
            proc = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT)
            try:
                def wait_log(pattern):
                    deadline = time.monotonic() + 20
                    while time.monotonic() < deadline:
                        output = (path / "cs.log").read_text()
                        match = re.search(pattern, output)
                        if match:
                            return match.groups()
                        assert proc.poll() is None, output
                        time.sleep(0.03)
                    raise AssertionError(output)

                node_id, disk_id = wait_log(r"registered node=([0-9a-f]{32}) disk=([0-9a-f]{32})")
                port, = wait_log(r"listening 127\.0\.0\.1:(\d+)")
                route = ["RESOLVE", node_id, disk_id]
                assert expect(b, route)[3:5] == ("127.0.0.1", int(port))
                stop_first()
                # The original lease is two seconds. Only a renewal at the surviving RS keeps it live.
                time.sleep(2.5)
                assert expect(b, route)[4] == int(port)
                subprocess.run([client, "--case", "client_c", port], check=True, timeout=30)
                subprocess.run([client, "--case", "sdk", "exercise", port], check=True, timeout=30)
            finally:
                proc.terminate()
                assert proc.wait(timeout=20) == 0


def missing_storage(a, b):
    holder = Report(identity(), identity(), 31007, identity())
    token = expect(a, holder.fields())[1]
    env = os.environ
    cli = ["mysql", "--no-defaults", "--protocol=TCP", "-h", env.get("KYTE_MYSQL_HOST", "127.0.0.1"),
           "-P", env.get("KYTE_MYSQL_PORT", "3306"), "-u", env["KYTE_MYSQL_USER"], env["KYTE_MYSQL_DATABASE"]]

    def rename(source, destination):
        subprocess.run([*cli, "-e", f"RENAME TABLE {source} TO {destination}"],
                       env=dict(env, MYSQL_PWD=env.get("KYTE_MYSQL_PASSWORD", "")), check=True, timeout=8)

    rename("rs_disks", "unavailable_disks")
    try:
        expect(b, holder.fields(token), 11)
        expect(a, ["RESOLVE", holder.node, holder.disk], 11)
    finally:
        rename("unavailable_disks", "rs_disks")
    assert expect(b, holder.fields(token))[1] == token


def main(rs, *cs):
    def command(*args, ok):
        p = subprocess.run([rs, *args], capture_output=True, text=True, timeout=8)
        assert (p.returncode == 0) == ok, (args, p.stdout, p.stderr)

    command("schema", "check", ok=False)
    command("serve", "--port=0", ok=False)
    command("schema", "apply", ok=True)
    command("schema", "apply", ok=True)
    command("schema", "check", ok=True)
    with ExitStack() as all_instances:
        first = ExitStack()
        all_instances.callback(first.close)
        a = first.enter_context(running(rs))
        b = all_instances.enter_context(running(rs))
        same_attempt_and_fencing(a, b)
        competing(a, b)
        delayed_heartbeat(a, b)
        siblings(a, b)
        missing_storage(a, b)
        persistent = Report(identity(), identity(), 31006, identity(), period=60)
        session = expect(a, persistent.fields())[1]
        if cs:
            live_cs(*cs, a, b, first.close)
        first.close()
        with running(rs) as restarted:
            assert expect(restarted, persistent.fields())[1] == session
            assert expect(restarted, ["RESOLVE", persistent.node, persistent.disk])[4] == persistent.port
    print("PASS two-RootServer membership, durable retries, fencing, takeover and restart", flush=True)


if __name__ == "__main__":
    main(*sys.argv[1:])
