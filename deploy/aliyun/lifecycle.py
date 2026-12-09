"""Run one isolated, budgeted benchmark and preserve receipts across failures."""

import contextlib
from concurrent.futures import ThreadPoolExecutor, as_completed
import fcntl
import json
import os
from pathlib import Path
import tempfile
import time

from cloud import Cloud, CloudError
from topology import (ALLOWANCE, CAMPAIGN_LIMIT, NET_START, NET_END, PG_TMPFS_GIB, PROFILES, RUN_FORMAT_VERSION,
                      cents, labels, money, release_deadline, stamp)


def save(path, data):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
        try:
            json.dump(data, f, indent=2, sort_keys=True)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
            os.replace(tmp, path)
            fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            tmp.unlink(missing_ok=True)


def load(path):
    return json.loads(path.read_text())


@contextlib.contextmanager
def lock(path):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with path.open("a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        yield


def reserve(path, run, amount, limit, settle=False):
    with lock(path.with_suffix(".lock")):
        entries = load(path) if path.exists() else {}
        value = money(amount)
        if (not settle and run in entries) or (settle and (run not in entries or money(entries[run]) < value)):
            raise ValueError("invalid campaign reservation transition")
        if sum(money(n) for k, n in entries.items() if k != run) + value > min(money(limit), CAMPAIGN_LIMIT):
            raise ValueError("cumulative campaign budget exhausted")
        entries[run] = str(value)
        save(path, entries)


def parallel(names, fn):
    values, errors = {}, []
    with ThreadPoolExecutor(len(names)) as pool:
        futures = {pool.submit(fn, name): name for name in names}
        for future in as_completed(futures):
            name = futures[future]
            try:
                values[name] = future.result()
            except Exception as exc:
                errors.append(f"{name}: {exc}")
    if errors:
        raise CloudError("; ".join(errors))
    return values


def receipt(value):
    row = json.loads(value)
    if (row["ops"] < 0 or sum(row["bins_us"]) != row["ops"] or sum(row["interval_ops"]) != row["ops"]
            or len(row["bins_us"]) != 32 or len(row["interval_ops"]) != 30):
        raise ValueError("inconsistent SDK receipt")
    return row


def check_published(append, reads, clients):
    # Each client reads the next client's closed Blobs. Timed and late successful appends both extend EOF.
    for i, client in enumerate(clients):
        writer = append[clients[(i + 1) % len(clients)]]
        read = reads[client]
        if not writer["errors"] and not read["errors"] and read["published_blocks"] != writer["ops"] + writer["late"]:
            raise CloudError("published EOFs differ from acknowledged appends for " + client)


def measure(c, p, directory, hosts, expiry, out):
    profile = PROFILES[p["layout"]["mode"]]
    tuning = p["layout"]["tuning"]
    control_host = labels(profile.control)[0]
    control = hosts[control_host]["ip"]
    cs, clients = labels(profile.storage), labels(profile.load)
    windows = {phase.name: [phase.start, phase.start + phase.seconds] for phase in profile.phases}
    end_of_run = windows[profile.phases[-1].name][1]
    # First format clears the image. Leave enough of this already-paid lease for the complete
    # workload and collection, including the shared-clock start margin, before admitting it.
    ready_seconds = min(1800, int(expiry - time.time()) - end_of_run - 150)
    if ready_seconds < 15:
        raise CloudError("insufficient resource lifetime for disk registration and measurement")
    c.guest(hosts[control_host], "ready", control + ":9700", ready_seconds-5, *[hosts[n]["ip"] for n in cs],
            seconds=ready_seconds)
    if profile.network:
        parallel(cs, lambda n: c.guest(hosts[n], "net-server", hosts[n]["ip"]))
    epoch = int(time.time()) + 45
    if epoch + end_of_run + 60 >= expiry:
        raise CloudError("insufficient resource lifetime left for the complete observation window")
    if profile.network:
        windows["network"] = [NET_START, NET_END]
    out["epoch"] = epoch
    p["epoch"] = epoch
    p["stage"] = "measurement"
    save(directory / "state.json", p)
    print(stamp(), p["stage"], flush=True)
    # Each observer runs on its target host. The CS admin listener binds exclusively to loopback.
    parallel(hosts, lambda n: c.guest(hosts[n], "observe", epoch, json.dumps(windows, separators=(",", ":")),
                                      *(["127.0.0.1"] if n in (cs[0], cs[-1]) else [])))
    if profile.network:
        try:
            out["network"] = parallel(clients, lambda n: json.loads(c.guest(hosts[n], "net", epoch + NET_START,
                NET_END - NET_START, *[hosts[x]["ip"] for x in cs[2*clients.index(n):2*clients.index(n)+2]], seconds=150)))
        except CloudError as e:
            out["network_error"] = str(e)
    save(directory / "result.json", out)
    valid = True
    for phase in profile.phases:
        name = phase.name
        start, end = windows[name]
        time.sleep(max(0, epoch + start - 20 - time.time()))
        def run_phase(n):
            owner = n if name == "append" else clients[(clients.index(n) + 1) % len(clients)]
            row = receipt(c.guest(hosts[n], phase.operation, control + ":9700", p["run"] + "-" + owner, epoch + start,
                                   phase.seconds, tuning["lanes_per_client"], p["layout"]["sdks_per_client"],
                                   phase.io_bytes, profile.protection, 0, tuning["sdk_workers"], tuning["connections_per_disk"],
                                   tuning["sdk_rpc_depth"], tuning["sdk_memory_mib"],
                                   seconds=phase.seconds + 145))
            if (row["phase"], row["io_bytes"], row["seconds"], row["epoch"]) != (
                    phase.operation, phase.io_bytes, phase.seconds, epoch + start):
                raise CloudError(f"{n} returned a receipt for a different workload")
            return row
        out["phases"][name] = parallel(clients, run_phase)
        save(directory / "result.json", out)
        replies = out["phases"][name].values()
        if any(r["first_error"] == -1 for r in replies):
            raise CloudError("invalid data, EOF or append receipt during " + name)
        if name != "append":
            check_published(out["phases"]["append"], out["phases"][name], clients)
        valid = valid and all(r["ops"] and not r["errors"] for r in replies)
        if not any(r["ops"] for r in replies):
            raise CloudError("no successful SDK operations during " + name)
    time.sleep(max(0, epoch + end_of_run + 2 - time.time()))
    out["telemetry"] = parallel(hosts, lambda n: json.loads(c.guest(hosts[n], "sample-result")))
    if not valid:
        raise CloudError("SDK availability errors in one or more phases")


def execute(p, directory, ledger, cloud=None):
    c = cloud or Cloud(p)
    state = directory / "state.json"
    profile = PROFILES[p["layout"]["mode"]]
    tuning = p["layout"]["tuning"]
    out = dict(version=RUN_FORMAT_VERSION, run=p["run"], commit=p["commit"], workload=p["layout"], quote=p["quote"],
               digests=p["digests"], phases={}, started=stamp(),
               environment=dict(region=p["settings"]["region"], zone=p["settings"]["zone"], image=p["settings"]["image_id"]))
    names = ["server.tar.gz", "mini_cluster_bench", "observe.py"]
    network_touched = reserved = bucket_ready = False
    requested = False
    launch_unconfirmed = False
    hosts = {}
    def note(stage):
        p["stage"] = stage
        save(state, p)
        print(stamp(), stage, flush=True)
    try:
        c.bucket()
        bucket_ready = True
        for name in names:
            c.upload(directory / name, name)
        urls = [c.signed(name) for name in names]
        network_touched = True
        note("private network")
        net = c.create_network()
        save(state, p)
        # ECS only accepts Amount=1 in DryRun mode. The real call uses MinAmount=Amount per role.
        expiry = release_deadline(time.time())
        for role in profile.roles:
            c.launch(role, net, expiry, True)
        quote = c.quote(p["budget"])
        if money(quote["round_ceiling"]) > money(p["quote"]["round_ceiling"]):
            raise CloudError("live quote rose above the reviewed ceiling")
        reserve(ledger, p["run"], p["quote"]["round_ceiling"], p["campaign_budget"])
        reserved = True
        p["alloc_start"] = int(time.time())
        expiry = release_deadline(p["alloc_start"])
        p["release_at"] = stamp(expiry)
        note("allocate")
        requested = True
        # Try the largest scarce pool first, then acquire the remaining roles within the same fixed expiry.
        for role in profile.roles:
            launch_unconfirmed = True
            ids = c.launch(role, net, expiry, False)
            launch_unconfirmed = False
            p.setdefault("requested", {})[role.name] = ids
            save(state, p)
        hosts = c.inventory()
        p["hosts"] = hosts
        note("install")
        parallel(hosts, lambda n: c.guest(hosts[n], "install", *[p["digests"][i] for i in names], *urls))
        control_host = labels(profile.control)[0]
        control = hosts[control_host]["ip"]
        cs = labels(profile.storage)
        note("start services")
        def start(host):
            if host == control_host:
                c.guest(hosts[host], "control", control, int(p["run"][:7], 16) or 1, PG_TMPFS_GIB, seconds=300)
            if host in cs:
                c.guest(hosts[host], "storage", hosts[host]["ip"], control,
                        "local-nvme-" + str(profile.storage.local_nvme_gib), profile.image_gib,
                        tuning["io_depth"], tuning["aio_completion"], tuning["cs_memory_percent"], seconds=240)
        parallel(list(dict.fromkeys([control_host, *cs])), start)
        measure(c, p, directory, hosts, expiry, out)
        out["status"] = "complete"
    except BaseException as exc:
        out.update(status="failed", error=str(exc), failed_stage=p.get("stage", "artifact upload"))
        if hosts:
            for host in (labels(role)[0] for role in profile.roles):
                try:
                    out.setdefault("diagnostics", {})[host] = c.guest(hosts[host], "diagnostics", seconds=12)
                except Exception as diag:
                    out.setdefault("diagnostics", {})[host] = str(diag)
        raise
    finally:
        save(directory / "result.json", out)
        try:
            if network_touched:
                note("release and verify")
                c.release()
                p["verified_gone"] = stamp()
            if reserved and not launch_unconfirmed:
                # Charge conservatively from the first request until verified cleanup, plus the minimum billing
                # interval and object allowance. Keep the entire reservation if cleanup could not be confirmed.
                seconds = max(120, int(time.time()) - p["alloc_start"] + 120) if requested else 0
                bound = min(money(p["quote"]["round_ceiling"]),
                            cents(money(p["quote"]["hourly_ceiling"]) * seconds / 3600 + ALLOWANCE))
                reserve(ledger, p["run"], bound, p["campaign_budget"], settle=True)
                out["spend_upper_estimate_cny"] = str(bound)
            if reserved and launch_unconfirmed:
                out["spend_upper_estimate_cny"] = str(p["quote"]["round_ceiling"])
            note("released")
        finally:
            out["finished"] = stamp()
            out["release_verified"] = "verified_gone" in p
            save(directory / "result.json", out)
            if bucket_ready:
                try:
                    c.upload(directory / "result.json", "result.json")
                finally:
                    c.remove_inputs(names)
    return out
