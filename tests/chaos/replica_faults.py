"""Seeded repair and lifecycle failures on private source and target SPDK AIO images."""
import concurrent.futures
import ctypes as c
import os
import re
import shutil
import threading
import time

from replica_lifecycle import aio, command, control, observe, INTERNAL, PAGE
from replica_repair import append, client, ec_shards, verify
from append_decision import info, seal
from recovery_receipts import bind_seal, ClientError, SealReceipt

CHUNK, WITNESS = 11, 19
KIND = {"pages": 0, "whole": 1, "install": 2, "missing_tail": 3}
# Cover each boundary every round, then vary site, hit probability and window.
CASES = (
    ("whole", "spdk.delete_flush", 7),
    ("pages", "repair.window_buffer", 28),
    ("pages", "spdk.write_complete", 7),
    ("whole", "rpc.send_error", 7),
    ("install", "repair.staged_payload_corrupt", 22),
    ("whole", "repair.before_replace", 25),
    ("install", "journal.write", 7),
    ("whole", "journal.sync", 7),
    ("install", "meta.put", 28),
    ("seal", "journal.write", 7),
    ("quarantine", "journal.sync", 7),
    ("install", "repair.before_replace_pause", 7),
    ("whole", "repair.after_replace_pause", 7),
)


class ReplicaTrial:
    def __init__(self, suite, number, mode, site, error, probability):
        self.suite, self.mode, self.site = suite, mode, site
        self.error, self.probability = error, probability
        self.source = suite.node(f"replica-{number}-source")
        self.target = suite.node(f"replica-{number}-target")
        cpus = sorted(os.sched_getaffinity(0))
        self.target.cpu = cpus[min(1, len(cpus)-1)]
        self.build = self.target.binary.parent
        self.probe, self.lib = aio.replica_probe(self.build), self.build/"libkytestore_client.so"
        self.size = suite.rng.randrange(11, 18)*PAGE + suite.rng.randrange(1, PAGE)
        self.capacity = self.size + PAGE
        self.old = aio.pattern(suite.seed, 3*number, self.size)
        self.new = aio.pattern(suite.seed, 3*number+1, self.size)
        if mode == "pages":
            self.old = self.new
        self.witness = aio.pattern(suite.seed, 3*number+2, PAGE+29)
        self.extra_witness = b"confirmed while publication was paused"
        self.hole = 2 if mode in ("whole", "install") and suite.rng.getrandbits(1) else None
        window_sites = ("repair.window_buffer", "spdk.write_complete", "repair.staged_payload_corrupt", "rpc.send_error")
        self.skip = suite.rng.randrange(1, 4) if site in window_sites else 0
        self.paused = site.endswith("_pause")
        self.rule = (site, probability, self.skip, 1, error, 1_000_000 if self.paused else 0)
        self.endpoint = self.source if site == "rpc.send_error" else self.target
        self.revision = suite.rng.randrange(1, 1 << 32)
        self.old_uid = 0

    def prepare(self, target_rules=None):
        src, dst = self.source, self.target
        src.start(rules=[self.rule] if self.endpoint is src else [])
        src.ok(1, CHUNK, self.capacity)
        src.ok(2, CHUNK, 0, self.size, self.new)
        src.finalize(CHUNK,self.size,self.revision,0)
        if self.hole is not None:
            src.ok(6, CHUNK, self.hole*PAGE, PAGE, unique_id=src.unique_id(CHUNK))
        plan = dst.root/"topology"
        discard = "-" if self.hole is None else f"{self.hole}+1"
        plan.write_text(f"{CHUNK} {self.size} {self.capacity} sealed 0 replica - "
                        f"127.0.0.1 {src.port} {CHUNK} - {self.revision} {discard} {src.node_id} {src.disk_id}\n")
        self.options = [f"--mock-repair-topology={plan}", "--repair-window-pages=2",
                        "--chunk-meta-checkpoint-interval-us=70000", "--request-timeout-us=3000000"]
        if target_rules is None:
            target_rules = [self.rule] if self.endpoint is dst else []
        dst.start(rules=target_rules, extra=self.options)
        dst.ok(1, WITNESS, 1 << 20)
        dst.ok(2, WITNESS, 0, len(self.witness), self.witness)
        if self.mode != "install":
            dst.ok(1, CHUNK, self.capacity)
            dst.ok(2, CHUNK, 0, self.size, self.old)
            self.old_uid = self.uid()
            if self.mode == "pages":
                dst.finalize(CHUNK,self.size,self.revision,0)
                dst.stop()
                dst.corrupt_pages(CHUNK,self.old_uid,self.old,range(1,9))
                dst.start(rules=target_rules, extra=self.options)
                dst.observe_corrupt_pages(CHUNK,range(1,9))
            elif self.mode == "quarantine":
                dst.finalize(CHUNK,self.size,self.revision,0)
            elif self.mode != "seal":
                dst.ok(INTERNAL|9, CHUNK, self.size, self.old_uid)
                aio.require(seal(dst, CHUNK, self.size, self.revision, self.old_uid, 0) == (32, self.size),
                            "read-only target lost its seal decision")
        dst.oracle(old=self.old, authoritative=self.new, witness=self.witness, witness_suffix=self.extra_witness)

    def uid(self):
        return int.from_bytes(self.target.ok(INTERNAL|12, CHUNK)[:8], "big")

    def invoke(self):
        if self.mode in KIND:
            first, count = (1, 8) if self.mode == "pages" else (0, 0)
            return control(self.probe, self.target, CHUNK, KIND[self.mode], first, count)
        if self.mode == "seal":
            code, actual = command(self.probe, self.target, CHUNK, self.mode, self.size, 0, self.revision, self.old_uid)
            return {"code": code, "actual": actual}
        code, _ = command(self.probe, self.target, CHUNK, self.mode, self.revision, self.observed_sn)
        return {"code": code}

    def verify_state(self, committed, hit_call=None, mode=None):
        dst = self.target
        mode = mode or self.mode
        if mode == "install" and not committed:
            aio.require(dst.call(7, CHUNK)[0] == 2 and dst.call(3, CHUNK, 0, 1)[0] == 2,
                        "unpublished installation became visible")
            return 0
        state = observe(self.lib, dst, CHUNK)
        uid = self.uid()
        if mode == "quarantine":
            axes = (1, 2 if committed else 0)
        elif mode == "seal":
            axes = (1 if committed else 0, 0)
        elif mode == "pages":
            axes = (1, 2 if hit_call and self.site == "spdk.write_complete" else (0 if committed else 1))
        else:
            axes = (1, 0) if committed and mode != "pages" else (0, 1)
        readable = 0 if axes[1] == 2 else self.size
        aio.require((state["phase"], state["health"], state["eof"], state["readable_end"]) ==
                    (*axes, self.size, readable), f"wrong directory state {state}, expected {axes}")
        replaced = committed and mode in ("whole", "install")
        aio.require(bool(uid) and (uid != self.old_uid) == replaced, f"wrong physical selection uid={uid}")
        if axes[1] == 2:
            aio.require(dst.call(3, CHUNK, 0, 1)[0] == 20, "unavailable replica served data")
            return uid
        for page, pos in enumerate(range(0, self.size, PAGE)):
            count = min(PAGE, self.size-pos)
            code, data = dst.call(3, CHUNK, pos, count)
            if replaced and page == self.hole:
                aio.require(code == 22, "trusted discard returned data or changed shape")
                continue
            # Each completed write window contains two pages. A fault that first
            # fires during the readback pass leaves all four write windows in place.
            repaired_pages = min((hit_call-1)*2, 8) if hit_call and not committed else 8
            repaired = mode == "pages" and 1 <= page < 1+repaired_pages
            if mode == "pages" and 1 <= page <= 8 and not repaired:
                aio.require(code == 22, f"unrepaired page {page} returned data")
                continue
            expected = self.new if replaced or repaired else self.old
            aio.require(code == 0 and data == expected[pos:pos+count],
                        f"incorrect data at page {page}: mode={self.mode} code={code} uid={uid}")
        return uid

    def run(self):
        self.prepare()
        dst, site = self.target, self.site
        self.observed_sn = 0 if self.mode == "install" else observe(self.lib, dst, CHUNK)["sn"]
        self.endpoint.arm()
        if self.paused:
            with concurrent.futures.ThreadPoolExecutor(1) as pool:
                job = pool.submit(self.invoke)
                dst.wait_hit(site, timeout=8)
                if self.mode == "install":
                    aio.require(dst.call(7, CHUNK)[0] == 8 and dst.call(3, CHUNK, 0, 1)[0] == 8,
                                "incomplete staging visible")
                else:
                    self.verify_state(False)
                aio.require(dst.ok(3, WITNESS, 0, len(self.witness)) == self.witness, "other chunk read stalled")
                dst.ok(2, WITNESS, len(self.witness), len(self.extra_witness), self.extra_witness)
                self.witness += self.extra_witness
                aio.require(not job.done(), "pause expired before process kill")
                dst.stop(crash=True)
                receipt = job.result()
        else:
            receipt = self.invoke()
            if site == "spdk.delete_flush":
                dst.wait_hit(site, timeout=8)
            self.endpoint.disarm()
        matches = re.findall(rf"fault_hit site={re.escape(site)} call=(\d+) hit=1\b",
                             self.endpoint.logs[-1].read_text(errors="replace"))
        hit = bool(matches)
        hit_call = int(matches[0]) if hit else None
        aio.require(len(matches) <= 1 and (hit or self.probability < 1_000_000), f"unexercised fault {self.rule}")
        fenced = hit and site in ("journal.write", "journal.sync", "meta.put")
        retryable = site in ("repair.window_buffer", "rpc.send_error", "repair.staged_payload_corrupt", "repair.before_replace")
        committed = not hit or retryable or site in ("journal.sync", "meta.put", "repair.after_replace_pause", "spdk.delete_flush")
        if hit and not retryable and site != "spdk.delete_flush":
            expected_codes = {self.error}
            if self.mode in KIND:
                aio.require(not receipt["published"], f"failed repair reported publication: {receipt}")
            if self.paused or site == "journal.sync" or (fenced and (self.mode in KIND or self.mode == "seal")):
                expected_codes = {12}
            aio.require(receipt["code"] in expected_codes, f"{self.mode} at {site}: unexpected fault receipt {receipt}")
        else:
            aio.require(receipt["code"] == 0, f"unexpected failure {receipt}")
            if self.mode in KIND:
                verified = 8*PAGE if self.mode == "pages" else self.size
                aio.require(receipt["verified"] == verified and receipt["published"],
                            f"bad confirmation {receipt}")
        confirmed_uid = None
        if not self.paused:
            if fenced:
                for id_ in (WITNESS, CHUNK):
                    aio.require(dst.call(7, id_)[0] == 27 and dst.call(3, id_, 0, 1)[0] == 27,
                                "journal uncertain but stale information or data was served")
            else:
                confirmed_uid = self.verify_state(committed, hit_call)
                aio.require(dst.ok(3, WITNESS, 0, len(self.witness)) == self.witness, "lost healthy witness")
                if self.mode in KIND and receipt["code"] == 0:
                    aio.require(confirmed_uid == receipt["uid"], "receipt selected a different instance")
        if site == "spdk.delete_flush":
            until = time.monotonic()+12
            while True:
                metrics = dst.create_metrics()
                if metrics["metadata_locators"] == 2 and metrics["metadata_preparing"] == 0:
                    break
                aio.require(time.monotonic() < until, f"retired locator leaked after failed delete flush: {metrics}")
            self.suite.record("repair_gc_retry", locators=metrics["metadata_locators"], before_restart=True)
            dst.ok(5, CHUNK, unique_id=dst.unique_id(CHUNK))
            dst.ok(1, CHUNK, self.capacity)
            reused_uid = self.uid()
            aio.require(reused_uid != confirmed_uid and dst.full_info(CHUNK)[0] == 0, "live ID reuse adopted old data")
            dst.ok(2, CHUNK, 0, len(self.extra_witness), self.extra_witness)
        dst.stop(crash=True)
        dst.start(extra=self.options)
        if site == "spdk.delete_flush":
            uid = self.uid()
            aio.require(uid == reused_uid and dst.full_info(CHUNK)[0] == len(self.extra_witness)
                        and dst.ok(3, CHUNK, 0, len(self.extra_witness)) == self.extra_witness, "reused ID lost across restart")
        else:
            uid = self.verify_state(committed, hit_call)
            aio.require(confirmed_uid is None or uid == confirmed_uid, "selected instance changed after restart")
        recovered = observe(self.lib, dst, CHUNK) if uid else None
        aio.require(dst.ok(3, WITNESS, 0, len(self.witness)) == self.witness, "lost acknowledged witness after restart")
        if self.mode in KIND and not committed:
            retry_whole = hit and site == "spdk.write_complete"
            until = time.monotonic()+8
            while True:
                retry = control(self.probe, dst, CHUNK, KIND["whole"]) if retry_whole else self.invoke()
                if retry["code"] != 8:
                    break
                aio.require(time.monotonic() < until, f"retry stuck waiting for repair garbage: {retry}")
                time.sleep(.02)
            aio.require(retry["code"] == 0, f"healthy retry failed: {retry}")
            retry_uid = self.verify_state(True, mode="whole" if retry_whole else self.mode)
            aio.require(retry["uid"] == retry_uid, "retry acknowledged a different physical instance")
        for node in (self.source, dst):
            node.stop()
            shutil.rmtree(node.image_directory)
        self.suite.record("replica_fault", mode=self.mode, site=site, probability_ppm=self.probability,
                          node_seed=self.endpoint.seed, skip=self.skip, hit_call=hit_call,
                          receipt=receipt, committed=committed, selected_uid=uid, old_uid=self.old_uid,
                          input_bytes=self.size, recovered=recovered, witness_bytes=len(self.witness), discard_page=self.hole)


def continuous_repair(suite, number, cycles):
    trial = ReplicaTrial(suite, number, "whole", "repair.before_replace", 25, 180_000)
    rules = [trial.rule, ("repair.window_buffer", 12_000, 0, 16, 28, 0),
             ("repair.staged_payload_corrupt", 8_000, 0, 16, 22, 0),
             ("spdk.delete_flush", 100_000, 0, 1, 7, 0)]
    trial.prepare(rules)
    dst = trial.target
    dst.arm()
    stopped = threading.Event()
    confirmed = bytearray(trial.witness)

    def foreground():
        pairs = 0
        with dst.connect() as stream:
            while not stopped.is_set():
                part = aio.pattern(suite.seed, pairs, 64)
                stream.sendall(dst.append_frame(WITNESS, len(confirmed), len(part), part))
                code, offset, _ = aio.response_with_offset(stream)
                aio.require(code == 0 and offset == len(confirmed), f"unexpected witness append {code}/{offset}")
                confirmed.extend(part)
                aio.require(dst.ok(3, WITNESS, offset, len(part), stream=stream) == part, "incorrect foreground read")
                pairs += 1
                stopped.wait(.01)
        return pairs

    seen = {trial.old_uid}
    errors = {}
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        worker = pool.submit(foreground)
        try:
            for cycle in range(cycles):
                before = observe(trial.lib, dst, CHUNK)
                old_uid = trial.uid()
                if cycle:
                    code, _ = command(trial.probe, dst, CHUNK, "quarantine", trial.revision, before["sn"])
                    aio.require(code == 0 and dst.call(3, CHUNK, 0, 1)[0] == 20, "quarantine did not isolate the old replica")
                deadline = time.monotonic() + 20
                while True:
                    result = trial.invoke()
                    if result["code"] == 0:
                        break
                    code = result["code"]
                    aio.require(code in (8, 22, 25, 28) and time.monotonic() < deadline, f"repair stopped making progress: {result}")
                    errors[code] = errors.get(code, 0)+1
                    aio.require(trial.uid() == old_uid, "failed repair selected a new physical object")
                    if cycle:
                        aio.require(dst.call(3, CHUNK, 0, 1)[0] == 20, "failed repair exposed a quarantined target")
                    else:
                        trial.verify_state(False)
                    time.sleep(.05)
                uid = trial.verify_state(True)
                aio.require(result["published"] and result["uid"] == uid and uid not in seen and
                            result["verified"] == trial.size, "lost or duplicate repair publication")
                seen.add(uid)
        finally:
            stopped.set()
        pairs = worker.result()
    dst.disarm()
    aio.require(pairs >= cycles, "healthy foreground failed to progress during repeated repairs")
    tail_sn = observe(trial.lib, dst, CHUNK)["sn"]
    until = time.monotonic()+12
    while True:
        meta = dst.create_metrics()
        if meta["metadata_locators"] == 2 and meta["metadata_preparing"] == 0 and dst.checkpoint_head()[0] >= tail_sn:
            break
        aio.require(time.monotonic() < until, f"reclamation or checkpoint failed to converge: {meta}")
    metrics = dst.metrics()
    attempts, completed, verified = (repair_counter(metrics, "whole", name)
                                     for name in ("attempts", "completed", "verified_bytes"))
    aio.require(attempts == cycles + sum(errors.values()) and completed == cycles and verified == cycles*trial.size,
                f"repair counters disagree with receipts: {attempts}/{completed}/{verified}")
    hits = {r[0]: len(re.findall(rf"fault_hit site={re.escape(r[0])} ", dst.logs[-1].read_text())) for r in rules}
    dst.oracle(foreground_acked=confirmed, authoritative=trial.new)
    dst.stop(crash=True)
    dst.start(extra=trial.options)
    aio.require(trial.verify_state(True) == uid and dst.verify(WITNESS, confirmed, len(confirmed))["length"] == len(confirmed),
                "checkpoint restart lost the selected instance or acknowledged foreground data")
    for node in (trial.source, dst):
        node.stop()
        shutil.rmtree(node.image_directory)
    suite.record("continuous_replica_faults", cycles=cycles, repair_attempts=attempts, repair_errors=errors,
                 fault_hits=hits, seed=dst.seed, verified_bytes=verified, foreground_pairs=pairs,
                 acknowledged_bytes=len(confirmed), checkpoint_sn=tail_sn, live_locators=meta["metadata_locators"])


def prepare_ec_sources(source, target, size, wanted, inputs):
    seal_time = 17
    rows = []
    for shard, data in inputs:
        id_ = 100+shard
        source.ok(1, id_, size, (2 << 8) | ((shard+1) << 16))
        source.ok(2, id_, 0, size, data)
        source.finalize(id_,size,1,seal_time)
        rows.append(f"{CHUNK} {size} {size} sealed {seal_time} ec_6_3 {wanted} "
                    f"127.0.0.1 {source.port} {id_} {shard} 1 - {source.node_id} {source.disk_id}\n")
    plan = target.root/"topology"
    plan.write_text("".join(rows))
    return [f"--mock-repair-topology={plan}", "--repair-window-pages=2"]


def degraded_ec(suite):
    source = suite.node("ec-source")
    target = suite.node("ec-target")
    cpus = sorted(os.sched_getaffinity(0))
    target.cpu = cpus[min(1, len(cpus)-1)]
    probe = aio.replica_probe(target.binary.parent)
    size = suite.rng.randrange(10, 17)*PAGE + 79
    shards = ec_shards(size)
    wanted = suite.rng.choice((2, 7))
    candidates = suite.rng.sample([i for i in range(9) if i != wanted], 7)
    skip = suite.rng.randrange(1, 6)
    source.start(rules=[("spdk.read", 1_000_000, skip, 1, 24, 0)])
    options = prepare_ec_sources(source, target, size, wanted, [(s, shards[s]) for s in candidates])
    target.start(extra=options)
    witness = aio.pattern(suite.seed, WITNESS, 512)
    target.put(WITNESS, witness)
    target.oracle(expected_shard=shards[wanted], witness=witness)
    source.arm()
    result = control(probe, target, CHUNK, KIND["install"])
    source.wait_hit("spdk.read")
    source.disarm()
    damaged = [s for s in candidates if source.info(100+s)[2] == 4]
    aio.require(len(damaged) == 1 and damaged[0] in candidates[:6],
                f"failed to identify exactly one timed-out source: {damaged}")
    aio.require(target.ok(3, WITNESS, 0, len(witness)) == witness, "source timeout interrupted other target IO")
    aio.require(result["code"] == 0 and result["published"] and result["verified"] == size,
                f"EC reconstruction with six healthy shards failed: {result}")
    target.verify(CHUNK, shards[wanted], size)
    target.stop(crash=True)
    target.start(extra=options)
    uid = int.from_bytes(target.ok(INTERNAL|12, CHUNK)[:8], "big")
    aio.require(uid == result["uid"] and target.full_info(CHUNK)[2] == 1, "EC restart selected a different shard")
    target.verify(CHUNK, shards[wanted], size)
    target.verify(WITNESS, witness, len(witness))
    for node in (source, target):
        node.stop()
        shutil.rmtree(node.image_directory)
    suite.record("degraded_ec_install", target_shard=wanted, candidates=candidates, failed_shard=damaged[0],
                 node_seed=source.seed, hit_call=skip+1, selected_uid=uid,
                 source_shards_used=6, verified_bytes=size, verified_after_restart=True)


def repair_counter(metrics, kind, suffix):
    sample = rf'^kytestore_chunkserver_replica_repair_{suffix}_total\{{[^\n]*kind="{kind}"[^\n]*\}} (\S+)$'
    match = re.search(sample, metrics, re.M)
    aio.require(match, f"missing {kind} repair counter {suffix}")
    return int(float(match[1]))


def live_source_reselection(suite):
    busy, healthy, target = (suite.node("live-donor-"+role) for role in ("busy", "healthy", "target"))
    mirror, ec, insufficient = 400, 401, 402
    size, wanted = 8*PAGE+77, 2
    payload = aio.pattern(suite.seed, mirror, size)
    shards = ec_shards(size)
    options = ["--scrub-interval-us=0", "--repair-window-pages=2"]
    rows = []
    def location(chunk, profile, index, node, donor_id, shard):
        return (f"{chunk} {size} {size} sealed 53 {profile} {index} 127.0.0.1 {node.port} "
                f"{donor_id} {shard} 1 - {node.node_id} {node.disk_id}\n")
    try:
        busy.start(rules=[("spdk.read", 1_000_000, 0, 1000, 8, 0)], extra=options)
        healthy.start(extra=options)
        for node in (busy, healthy):
            node.ok(1, mirror, size)
            node.ok(2, mirror, 0, size, payload)
            node.finalize(mirror, size, 1, 53)
            rows.append(location(mirror, "replica", "-", node, mirror, "-"))
        for shard in (0, 1, 3, 4, 5, 6, 7, wanted):
            node = busy if shard in (4, wanted) else healthy
            donor_id = 100+shard
            node.ok(1, donor_id, size, (2 << 8) | ((shard+1) << 16))
            node.ok(2, donor_id, 0, size, shards[shard])
            node.finalize(donor_id, size, 1, 53)
            rows.append(location(ec, "ec_6_3", wanted, node, donor_id, shard))
            if shard not in (7, wanted):
                rows.append(location(insufficient, "ec_6_3", wanted, node, donor_id, shard))
        plan = target.root/"topology"
        plan.write_text("".join(rows))
        target_options = [*options, f"--mock-repair-topology={plan}"]
        target.start(extra=target_options)
        target.ok(1, mirror, size)
        target.ok(2, mirror, 0, PAGE, payload[:PAGE])
        uid = target.unique_id(mirror)
        aio.require(seal(target,mirror,size,1,uid,53)[0]==32, "short replica did not request suffix repair")
        busy.arm()
        target.configure(scrub_interval_us=10000)
        wait_for(lambda: target.info(mirror)[2]==1)
        target.verify(mirror, payload, size)
        aio.require(target.unique_id(mirror)==uid, "suffix repair changed the target instance")
        probe = aio.replica_probe(target.binary.parent)
        result = control(probe, target, ec, KIND["install"])
        aio.require(result["code"]==0 and result["published"] and result["verified"]==size, str(result))
        target.verify(ec, shards[wanted], size)
        # Each completed repair has its own kind here. Snapshot before the next Install
        # changes that counter. The warning log is rate-limited across all chunks.
        snapshot = target.metrics(after=time.time())
        mirror_switches = repair_counter(snapshot, "missing_tail", "source_reselections")
        ec_switches = repair_counter(snapshot, "install", "source_reselections")
        aio.require((mirror_switches, ec_switches) == (1, 2),
                    f"unexpected mirror/EC reselections: {mirror_switches}/{ec_switches}")
        failed = control(probe, target, insufficient, KIND["install"])
        aio.require(failed["code"]==8 and not failed["published"] and target.call(7,insufficient)[0]==2,
                    f"insufficient EC members published a shard: {failed}")
        aio.require(busy.info(mirror)[2]==1 and busy.info(100+wanted)[2]==1 and busy.info(104)[2]==1,
                    "fallback required the busy source to go offline or lose its healthy descriptor")
        target.stop(crash=True)
        target.start(extra=target_options)
        target.verify(mirror, payload, size)
        target.verify(ec, shards[wanted], size)
        aio.require(target.call(7,insufficient)[0]==2, "restart exposed an incomplete EC installation")
        suite.record("live_source_reselection", mirror_bytes=size, ec_bytes=size, mirror_reselections=mirror_switches,
                     ec_reselections=ec_switches, insufficient_ec_code=failed["code"], verified_after_restart=True)
    finally:
        for node in (target, healthy, busy):
            node.stop()
    for node in (target, healthy, busy):
        shutil.rmtree(node.image_directory)


def wait_for(predicate, timeout=15):
    until = time.monotonic()+timeout
    while not predicate():
        aio.require(time.monotonic()<until, "maintenance progress timed out")
        time.sleep(.05)

def counter(text, name, role=None):
    lines = [line for line in text.splitlines()
             if line.startswith("kytestore_chunkserver_"+name+"{")
             and (role is None or f'operation="{role}"' in line)]
    aio.require(len(lines)==1, f"missing/duplicate counter {name} {role}")
    return int(float(lines[0].split()[-1]))

def throttled_automatic_repair(suite):
    size, prefix, chunk = 128 << 20, 8192, 407
    source = suite.node("slow-repair-source", image_bytes=256 << 20)
    target = suite.node("slow-repair-target", image_bytes=256 << 20)
    cpus = sorted(os.sched_getaffinity(0))
    target.cpu = cpus[min(1, len(cpus)-1)]
    options = ["--scrub-interval-us=0", "--request-timeout-us=5000000"]
    library = source.binary.parent / "libkytestore_client.so"
    data = aio.pattern(suite.seed, chunk, size)
    source.start(extra=options)
    source.ok(1, chunk, size)
    with client(library, source.port) as session:
        append(session, chunk, source.unique_id(chunk), data)
    source.finalize(chunk, size, 1, 53)
    plan = target.root / "topology"
    plan.write_text(f"{chunk} {size} {size} sealed 53 replica - 127.0.0.1 {source.port} "
                    f"{chunk} - 1 - {source.node_id} {source.disk_id}\n")
    target.start(extra=[*options, f"--mock-repair-topology={plan}", "--repair-io-mib-per-second=1"])
    target.ok(1, chunk, size)
    target.ok(2, chunk, 0, prefix, data[:prefix])
    uid = target.unique_id(chunk)
    aio.require(seal(target, chunk, size, 1, uid) == (32, prefix), "expected missing suffix")
    # Receiving, writing and verifying the suffix at this rate takes over 300 seconds.
    start = time.monotonic()
    target.configure(scrub_interval_us=10000, stop_writing_capacity_rate=1)
    while info(target, chunk)["axes"] != 1:
        aio.require(time.monotonic()-start < 500, "throttled repair did not complete")
        aio.require(counter(target.metrics(), "scrub_repair_failures_total") == 0, "automatic repair restarted")
        time.sleep(1)
    elapsed = time.monotonic()-start
    snapshot = target.metrics(after=time.time())
    aio.require(elapsed > 300 and counter(snapshot, "scrub_repair_attempts_total") == 1 and
                counter(snapshot, "scrub_repair_completed_total") == 1, "unexpected repair lifetime")
    aio.require(target.call(1, chunk+1, size)[0] == 25, "foreground Create bypassed the watermark")
    with client(library, target.port) as session:
        verify(session, chunk, data)
    target.stop(crash=True)
    target.start(extra=options)
    aio.require(info(target, chunk)["uid"] == uid, "wrong replica after restart")
    with client(library, target.port) as session:
        verify(session, chunk, data)
    suite.record("throttled_automatic_repair", seconds=round(elapsed,2), mib_per_second=1, attempts=1,
                 published_bytes=size, verified_after_restart=True, foreground_watermark_percent=1)
    for node in (target, source):
        node.stop()
        shutil.rmtree(node.image_directory)


def unsealed_crc_decision(suite):
    source, target = suite.node("unsealed-source"), suite.node("unsealed-target")
    cpus = sorted(os.sched_getaffinity(0))
    target.cpu = cpus[min(1, len(cpus)-1)]
    chunk, marker = 703, 704
    data = aio.pattern(suite.seed, chunk, 15*PAGE+7)
    final_size, revision, capacity = len(data)-13, 19, 1 << 20
    options = ["--scrub-interval-us=0", "--request-timeout-us=15000000", "--repair-retry-interval-us=1000000"]
    source.start(extra=options)
    source.ok(1, chunk, capacity)
    source.ok(2, chunk, 0, final_size, data[:final_size])
    source.finalize(chunk, final_size, revision, 53)
    source.ok(1, WITNESS, capacity)
    held = source.append_frame(WITNESS, 0, 1, b"!")
    plan = target.root/"topology"
    plan.write_text(f"{chunk} {final_size} {capacity} sealed 53 replica - 127.0.0.1 {source.port} "
                    f"{chunk} - {revision} - {source.node_id} {source.disk_id}\n")
    options = [*options, f"--mock-repair-topology={plan}"]
    target.start(extra=options)
    target.ok(1, chunk, capacity)
    target.ok(2, chunk, 0, len(data), data)
    uid = target.unique_id(chunk)
    target.ok(1, marker)
    target.configure(chunk_meta_checkpoint_interval_us=50000)
    marker_sn = info(target, marker)["sn"]
    wait_for(lambda: target.checkpoint_head()[0] >= marker_sn)
    target.stop(crash=True)
    target.corrupt_pages(chunk, uid, data, [3])
    target.start(extra=options)

    aio.require(info(target, chunk)["axes"]==0, "startup changed a page before the checkpoint tail")
    aio.require(target.call(3,chunk,3*PAGE,1)[0]==22, "corrupt foreground read did not return CrcFailed")
    damaged = info(target, chunk)
    aio.require(damaged["axes"]==4 and damaged["pages"]==[(3,1)] and not damaged["revision"], str(damaged))
    aio.require(target.ok(3,chunk,4*PAGE,PAGE)==data[4*PAGE:5*PAGE] and
                target.call(2,chunk,len(data),1,b"!")[0]==20, "wrong read-only boundary after CRC failure")
    for kind in ("whole", "pages"):
        first, count = (3, 1) if kind=="pages" else (0, 0)
        repair = control(aio.replica_probe(target.binary.parent),target,chunk,KIND[kind],first,count)
        aio.require(repair["code"]==4 and not repair["published"], f"expected seal decision conflict: {repair}")
    target.stop(crash=True)
    target.start(extra=options)
    target.configure(scrub_interval_us=50000)
    before = target.metrics(after=time.time())
    after = target.metrics(after=time.time())
    aio.require(info(target,chunk)==damaged and counter(after,"scrub_repair_attempts_total")==0 and
                counter(after,"scrub_chunks_total")>counter(before,"scrub_chunks_total"),
                "unsealed damage changed during maintenance or restart")

    # Hold the sole donor foreground permit while the target publishes its repair.
    source.configure(max_inflight=1)
    with source.connect(timeout=15) as stream:
        stream.sendall(held[:-1])
        wait_for(lambda: source.stats()["inflight"]==1)
        aio.require(source.call(7,chunk)[0]==8, "donor foreground permit was available")
        with client(target.binary.parent/"libkytestore_client.so",target.port) as (lib,handle):
            receipt, error = SealReceipt(), ClientError()
            code = bind_seal(lib)(handle,chunk,final_size,revision,53,uid,c.byref(receipt),c.byref(error))
            aio.require(code==32 and receipt.replied and receipt.eof==final_size, "lost authoritative seal receipt")
        wait_for(lambda: info(target,chunk)["axes"]==1)
        published = info(target,chunk)
        aio.require(published["uid"]!=uid and published["revision"]==revision and published["eof"]==final_size and
                    source.stats()["inflight"]==1, "repair needed a foreground permit or published the wrong instance")
        stream.sendall(held[-1:])
        aio.require(aio.response(stream)[0]==0, "held foreground write was lost")
    target.stop(crash=True)
    target.start(extra=options)
    aio.require(info(target,chunk)["uid"]==published["uid"] and target.ok(3,chunk,0,final_size)==data[:final_size]
                and target.call(3,chunk,final_size,1)[0]==17 and source.ok(3,WITNESS,0,1)==b"!",
                "sealed repair or witness failed restart validation")
    suite.record("unsealed_crc_decision", damaged_page=3, read_crc_code=22, unsealed_manual_repair_code=4,
                 attempts_before_decision=0, local_eof=len(data), client_sealed_size=final_size, revision=revision,
                 occupied_donor_foreground=True, verified_bytes=final_size, restart_verified=True)
    for node in (source,target):
        node.stop()
        shutil.rmtree(node.image_directory)


def scrub_repair(suite):
    source = suite.node("scrub-source")
    target = suite.node("scrub-target")
    cpus = sorted(os.sched_getaffinity(0))
    target.cpu = cpus[min(1, len(cpus)-1)]
    probe = aio.replica_probe(target.binary.parent)
    chunk, missing = 701, 702
    size = 2*(1 << 20)+19
    data = aio.pattern(suite.seed, chunk, size)
    options = ["--scrub-interval-us=0", "--request-timeout-us=8000000"]
    fault_build = target.binary.name != "kytestore_chunkserver"

    source.start(extra=options)
    target.start(extra=options)
    for node, ids in ((source, (chunk, missing)), (target, (chunk,))):
        for id_ in ids:
            node.ok(1, id_, size)
            node.ok(2, id_, 0, size, data)
            node.finalize(id_,size,1,55)
            if id_ == chunk:
                node.ok(6, id_, PAGE, PAGE, unique_id=node.unique_id(id_))
    # Leave one SDK append waiting for its last byte. Maintenance retains its own admission.
    target.ok(1,WITNESS,65536)
    target.configure(scrub_interval_us=2000, max_inflight=1)
    witness=b"confirmed after foreground pressure"
    pending=target.append_frame(WITNESS,0,len(witness),witness)
    with target.connect(timeout=8) as stream:
        stream.sendall(pending[:-1])
        wait_for(lambda: target.stats()["inflight"]==1)
        before=target.metrics(after=time.time())
        aio.require(target.call(7,chunk)[0]==8, "foreground permit was not occupied")
        with target.connect() as view:
            target.ok(INTERNAL|10,chunk,stream=view)
            aio.require(target.ok(INTERNAL|3,chunk,0,PAGE,stream=view)==data[:PAGE], "donor read blocked by SDK admission")
        after=target.metrics(after=time.time())
        foreground_pages=counter(after,"scrub_pages_total")-counter(before,"scrub_pages_total")
        aio.require(foreground_pages>0 and target.stats()["inflight"]==1,
                    "scrub failed to advance while the foreground permit was occupied")
        stream.sendall(pending[-1:])
        aio.require(aio.response(stream)[0]==0,"admitted foreground append failed")
    aio.require(target.ok(3,WITNESS,0,len(witness))==witness,"foreground write did not survive pressure")
    target.configure(scrub_interval_us=100000)
    stop = threading.Event()
    def frequent_getinfo():
        count = 0
        with target.connect() as stream:
            while not stop.is_set():
                target.ok(7,chunk,stream=stream)
                count += 1
                stop.wait(.025)
        return count
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        job = pool.submit(frequent_getinfo)
        try:
            before = target.metrics(after=time.time())
            time.sleep(1)
            after = target.metrics(after=time.time())
        finally:
            stop.set()
        queries = job.result()
    getinfo_pages = counter(after,"scrub_pages_total")-counter(before,"scrub_pages_total")
    aio.require(queries>=25 and getinfo_pages>0, "GetInfo starved the maintenance cursor")
    old_uid = int.from_bytes(target.ok(INTERNAL|12, chunk)[:8], "big")
    target.stop()
    def corrupt(image):
        page = target.locate(image, data[2*PAGE:3*PAGE])
        image[page+aio.DATA_HEADER+13] ^= 1
    target.mutate(corrupt)
    plan = target.root/"topology"
    plan.write_text("".join(f"{i} {size} {size} sealed 55 replica - 127.0.0.1 {source.port} {i} - 1 {hole} {source.node_id} {source.disk_id}\n"
                            for i,hole in ((chunk,"1+1"), (missing,"-"))))
    target.start(extra=options)
    aio.require("repair_io_mib_per_second=128" in target.text("config"), "missing default process budget")
    target.configure(scrub_interval_us=1000, scrub_pages=1)
    wait_for(lambda: target.info(chunk)[2]==2)  # the only foreground request here is GetInfo
    target.configure(scrub_interval_us=0)
    target.stop(crash=True)
    target.start(rules=[("repair.window_buffer", 1_000_000, 0, 1, 28, 0)] if fault_build else [],
                 extra=[*options, f"--mock-repair-topology={plan}"])
    page = control(probe, target, chunk, KIND["pages"], 2, 1)
    aio.require(page["code"]==0 and page["published"] and page["uid"]==old_uid and page["verified"]==PAGE, str(page))
    aio.require(target.ok(3,chunk,2*PAGE,PAGE)==data[2*PAGE:3*PAGE] and target.info(chunk)[2]==1,
                "range repair failed to publish the verified sealed instance")
    # A separate authoritative exclusion requires a whole replacement and exercises
    # fault retry and live bandwidth changes independently of the repaired page.
    target.ok(INTERNAL|14,chunk,1,target.info(chunk)[4])
    if fault_build:
        target.arm()
    target.configure(scrub_interval_us=2000, repair_io_mib_per_second=1, repair_retry_interval_us=1000000)
    if fault_build:
        target.wait_hit("repair.window_buffer")
        target.disarm()
    wait_for(lambda: counter(target.metrics(),"repair_charged_bytes_total","receive")>300000)
    aio.require(target.info(chunk)[2]==4, "rate update raced past publication")
    changed = time.monotonic()
    target.configure(repair_io_mib_per_second=64, scrub_pages=32)
    wait_for(lambda: target.info(chunk)[2]==1)
    accelerated = time.monotonic()-changed
    aio.require(accelerated<4, "in-flight repair continued at 1 MiB/s")
    selected = int.from_bytes(target.ok(INTERNAL|12,chunk)[:8],"big")
    aio.require(selected!=old_uid and target.ok(3,chunk,0,PAGE)==data[:PAGE] and
                target.ok(3,chunk,2*PAGE,size-2*PAGE)==data[2*PAGE:] and
                target.call(3,chunk,PAGE,PAGE)[0]==22, "replacement or discard content mismatch")
    snapshot = target.metrics(after=time.time())
    attempts = counter(snapshot,"scrub_repair_attempts_total")
    successes = counter(snapshot,"scrub_repair_completed_total")
    aio.require(successes==1 and attempts>=1, "automatic repair completion counters missing")
    if fault_build:
        retries=re.search(r'^kytestore_chunkserver_replica_repair_retries_total\{[^\n]*kind="whole"[^\n]*\} (\S+)$',snapshot,re.M)
        aio.require(retries and float(retries[1])>=1, "target buffer failure did not retry the copy")
    # An entirely absent directory entry requires an authoritative InstallReplica request.
    aio.require(target.call(7,missing)[0]==2, "scrub resurrected an absent chunk")
    install = control(probe,target,missing,KIND["install"])
    aio.require(install["code"]==0 and install["published"] and install["verified"]==size, str(install))
    target.stop(crash=True)
    target.start(extra=[*options,f"--mock-repair-topology={plan}"])
    aio.require(int.from_bytes(target.ok(INTERNAL|12,chunk)[:8],"big")==selected and
                target.ok(3,missing,0,size)==data and target.ok(3,chunk,2*PAGE,size-2*PAGE)==data[2*PAGE:],
                "published replacements did not survive process death")
    # Three independent donor sessions share both read and send credits.
    source.configure(repair_io_mib_per_second=4)
    baseline = source.metrics(after=time.time())
    length = 1 << 20
    def donor_read(_):
        with source.connect(timeout=8) as stream:
            source.ok(INTERNAL|10,missing,stream=stream)
            aio.require(source.ok(INTERNAL|3,missing,0,length,stream=stream)==data[:length], "donor content mismatch")
    started = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(3) as pool:
        list(pool.map(donor_read,range(3)))
    elapsed = time.monotonic()-started
    snapshot = source.metrics(after=time.time())
    charged = sum(counter(snapshot,"repair_charged_bytes_total",role)-counter(baseline,"repair_charged_bytes_total",role)
                  for role in ("serve","send"))
    aio.require(charged>=6*length and charged<=(4*(1<<20))*elapsed+(256<<10), "donors exceeded shared token bucket")
    suite.record("maintenance_scrub_repair", verified_bytes=size, page_verified=page["verified"],
                 cold_crc_found=True, discard_preserved=True, pages_with_foreground_occupied=foreground_pages,
                 getinfo_requests=queries, pages_with_getinfo=getinfo_pages, auto_attempts=attempts, auto_completed=successes,
                 install_survived_restart=True, accelerated_seconds=round(accelerated,4),
                 donor_connections=3, donor_charged_bytes=charged, donor_seconds=round(elapsed,4))
    for node in (source,target):
        node.stop()
        shutil.rmtree(node.image_directory)


def best_effort_trim(suite):
    source = suite.node("trim-source")
    target = suite.node("trim-target")
    chunk, size = 713, (3 << 20) + 19
    discard_pages = 513
    live_suffix = (1 + discard_pages) * PAGE
    data = aio.pattern(suite.seed, chunk, size)
    options = ["--scrub-interval-us=0", "--request-timeout-us=8000000"]
    for node in (source, target):
        node.start(extra=options)
        node.ok(1, chunk, size)
        node.ok(2, chunk, 0, size, data)
        node.finalize(chunk, size, 1, 55)

    # The source misses the entire decision. The target misses its last page.
    # This span also covers a full spdk blob cluster in the thin replacement.
    plan = target.root / "topology"
    plan.write_text(f"{chunk} {size} {size} sealed 55 replica - 127.0.0.1 {source.port} "
                    f"{chunk} - 1 1+{discard_pages} {source.node_id} {source.disk_id}\n")
    with_plan = [*options, f"--mock-repair-topology={plan}"]
    old_uid = target.unique_id(chunk)
    old_sn = target.info(chunk)[4]
    gauges = ("disk_logical_used_bytes", "disk_logical_capacity_bytes", "disk_physical_used_bytes", "disk_free_bytes")
    before = target.metrics(after=time.time())
    for _ in range(2):
        target.ok(6, chunk, PAGE, (discard_pages-1)*PAGE, unique_id=old_uid)
    after = target.metrics(after=time.time())
    space = {name: counter(after, name) for name in gauges}
    aio.require(space == {name: counter(before, name) for name in gauges}, "write-zeroes changed space accounting")
    aio.require(target.info(chunk)[4] == old_sn and target.call(3, chunk, PAGE, 1)[0] == 22 and
                target.info(chunk)[2] == 1, "physical Trim changed journal or sealed health")
    aio.require(source.ok(3, chunk, PAGE, discard_pages*PAGE) == data[PAGE:live_suffix], "donor lost missed Trim bytes")
    target.stop(crash=True)
    target.corrupt_pages(chunk, old_uid, data, [discard_pages])
    target.start(extra=with_plan)
    target.observe_corrupt_pages(chunk, [discard_pages])
    target.configure(scrub_interval_us=10000)
    wait_for(lambda: target.info(chunk)[2] == 1)
    replacement = target.unique_id(chunk)
    aio.require(replacement != old_uid, "overlapping repair did not publish a fresh instance")
    target.stop(crash=True)
    # Recover without the topology provider. Normal reads require only the local data.
    target.start(extra=options)
    aio.require(target.unique_id(chunk) == replacement and target.info(chunk)[:3] == (size, size, 1),
                "replacement identity, capacity or EOF changed across restart")
    with target.connect() as stream:
        for index in range(1, 1+discard_pages):
            aio.require(target.call(3, chunk, index*PAGE, 1, stream=stream)[0] == 22,
                        f"abandoned page {index} returned data")
    aio.require(target.ok(3, chunk, 0, PAGE) == data[:PAGE] and
                target.ok(3, chunk, live_suffix, size-live_suffix) == data[live_suffix:],
                "retained bytes differ across restart")
    wait_for(lambda: counter(target.metrics(), "metadata_locators") == 1)
    metrics = target.metrics(after=time.time())
    sparse_space = {name: counter(metrics, name) for name in gauges}
    aio.require(sparse_space["disk_physical_used_bytes"] < space["disk_physical_used_bytes"],
                "thin replacement did not skip a complete discarded cluster")
    # Page 300 is inside the middle, unallocated 1 MiB cluster of this fixture.
    target.ok(6, chunk, 300*PAGE, PAGE, unique_id=replacement)
    target.ok(6, chunk, PAGE, discard_pages*PAGE, unique_id=replacement)
    metrics = target.metrics(after=time.time())
    retrim_space = {name: counter(metrics, name) for name in gauges}
    aio.require(retrim_space == sparse_space, f"repeated Trim allocated a sparse cluster: {sparse_space} -> {retrim_space}")
    suite.record("best_effort_trim", eof=size, trimmed_locally=(discard_pages-1)*PAGE,
                 authoritative_bytes=discard_pages*PAGE, verified_live_bytes=size-discard_pages*PAGE,
                 donor_retained=True, restart_verified=True, space=space, retrim_space=retrim_space)
    for node in (source, target):
        node.stop()
        shutil.rmtree(node.image_directory)


def missing_tail_boundary(suite):
    source, target = suite.node("boundary-source"), suite.node("boundary-target")
    prefixes = {705: 4*PAGE, 706: 3*PAGE+101}
    data = aio.pattern(suite.seed, 705, 11*PAGE+9)
    size = len(data)
    options = ["--scrub-interval-us=0", "--request-timeout-us=5000000"]
    probe = aio.replica_probe(target.binary.parent)
    source.start(extra=options)
    plan = target.root / "topology"
    plan.write_text("".join(f"{chunk} {size} {size} sealed 55 replica - 127.0.0.1 {source.port} "
                            f"{chunk} - 1 - {source.node_id} {source.disk_id}\n" for chunk in prefixes))
    with_plan = [*options, f"--mock-repair-topology={plan}"]
    target.start(extra=with_plan)
    uids = {}
    for chunk, prefix in prefixes.items():
        source.ok(1, chunk, size)
        source.ok(2, chunk, 0, size, data)
        source.finalize(chunk, size, 1, 55)
        target.ok(1, chunk, size)
        target.ok(2, chunk, 0, prefix, data[:prefix])
        uids[chunk] = target.unique_id(chunk)
        aio.require(seal(target, chunk, size, 1, uids[chunk], 55) == (32, prefix), "expected missing suffix")

    target.stop(crash=True)
    for chunk, prefix in prefixes.items():
        target.corrupt_pages(chunk, uids[chunk], data[:prefix], [3])
    target.start(extra=with_plan)
    damage_sn = {}
    for chunk, prefix in prefixes.items():
        before = info(target, chunk)
        aio.require(before["reasons"] == 8 and not before["pages"], f"unexpected initial damage: {before}")
        receipt = control(probe, target, chunk, KIND["missing_tail"])
        after = info(target, chunk)
        aio.require(receipt["code"] == 22 and not receipt["published"] and not receipt["verified"], str(receipt))
        aio.require(after["uid"] == uids[chunk] and after["sn"] > before["sn"] and after["reasons"] == (8 | 1)
                    and after["pages"] == [(3, 1)] and after["readable"] == prefix - prefix % PAGE,
                    f"missing durable boundary damage: {after}")
        aio.require(target.ok(3, chunk, 0, 3*PAGE) == data[:3*PAGE], "healthy prefix changed")
        aio.require(control(probe, target, chunk, KIND["missing_tail"])["code"] == 4, "stale suffix repair accepted")
        damage_sn[chunk] = after["sn"]

    target.stop(crash=True)
    target.start(extra=with_plan)
    for chunk in prefixes:
        state = info(target, chunk)
        aio.require(state["sn"] == damage_sn[chunk] and state["reasons"] == (8 | 1) and state["pages"] == [(3, 1)],
                    f"journal replay lost boundary damage: {state}")
    target.configure(scrub_interval_us=2000, repair_retry_interval_us=1000000)
    wait_for(lambda: all(info(target, chunk)["axes"] == 1 for chunk in prefixes))
    replacements = {chunk: target.unique_id(chunk) for chunk in prefixes}
    target.stop(crash=True)
    target.start(extra=options)
    for chunk in prefixes:
        state = info(target, chunk)
        aio.require(state["uid"] == replacements[chunk] != uids[chunk] and state["axes"] == 1 and not state["reasons"]
                    and target.ok(3, chunk, 0, size) == data, f"automatic replacement failed restart: {state}")
    suite.record("missing_tail_boundary", prefixes=list(prefixes.values()), damaged_page=3,
                 automatic_replacements=len(replacements), verified_bytes=size*len(replacements), journal_replay=True)
    for node in (target, source):
        node.stop()
        shutil.rmtree(node.image_directory)


def maintenance(suite):
    unsealed_crc_decision(suite)
    scrub_repair(suite)
    best_effort_trim(suite)
    missing_tail_boundary(suite)


def run(suite, trials):
    maintenance(suite)
    live_source_reselection(suite)
    choices = [case for case in CASES if not case[1].endswith("_pause") and case[1] != "spdk.delete_flush"]
    for number, (mode, site, error) in enumerate(CASES):
        ReplicaTrial(suite, number, mode, site, error, 1_000_000).run()
    for i in range(trials):
        mode, site, error = suite.rng.choice(choices)
        probability = suite.rng.choice((100_000, 350_000, 800_000))
        ReplicaTrial(suite, len(CASES)+i, mode, site, error, probability).run()
    continuous_repair(suite, len(CASES)+trials, min(32, max(4, trials)))
    degraded_ec(suite)
