"""Join full-stripe events by logical and physical offsets. Report duration percentiles in microseconds."""
import argparse
from bisect import bisect_right
from collections import defaultdict, namedtuple
import csv
import json
import math


Event = namedtuple("Event", "ts stage obj offset a b c d")
UNIT = ("issue", "queued", "selected", "sending", "sent", "header", "returned")
GROUP = ("encode", "fanout", "joined")


class Occupancy:
    """Integrate the time a condition holds on one disk between two monotonic timestamps."""

    def __init__(self, changes):
        self.times, self.area, self.active = [], [], []
        total, last, active = 0, 0, False
        for ts, value in changes:
            total += (ts - last) * active
            self.times.append(ts)
            self.area.append(total)
            self.active.append(value)
            last, active = ts, value

    def before(self, ts):
        i = bisect_right(self.times, ts) - 1
        return 0 if i < 0 else self.area[i] + (ts - self.times[i]) * self.active[i]

    def between(self, start, end):
        return self.before(end) - self.before(start)


def distribution(values):
    ordered = sorted(values)
    return {name: round(ordered[math.ceil(p * len(ordered)) - 1], 3)
            for name, p in (("p50", .5), ("p95", .95), ("p99", .99), ("max", 1))}


def need(condition, message):
    if not condition:
        raise ValueError(message)


def analyze(path, expected, lanes, depth, slots, skip_bytes):
    with open(path, newline="") as source:
        reader = csv.reader(source)
        need(next(reader, None) == "time_ns stage id offset a b c d".split(), "unexpected trace format")
        rows = [Event(int(ts), stage, *map(int, fields)) for ts, stage, *fields in reader]
    rows.sort(key=lambda e: e.ts)
    units, groups, members = defaultdict(dict), defaultdict(dict), defaultdict(list)
    busy, permits = defaultdict(list), defaultdict(list)
    waiting = {}
    peak = 0
    for e in rows:
        key = (e.obj, e.offset)
        if e.stage in ("selected", "released", "queued", "permit_in", "permit_out"):
            peak = max(peak, e.c)
        if e.stage in ("selected", "released"):
            need(e.b <= lanes, "configured lane limit does not match trace")
            busy[e.a].append((e.ts, e.b == lanes))
        if e.stage == "permit_in":
            need(e.a not in waiting, "overlapping permit attempts on a disk")
            waiting[e.a] = e
        if e.stage == "permit_out":
            start = waiting.pop(e.a)
            # Counting only attempts that entered at capacity avoids charging an uncontended acquire to the limit.
            if start.c == depth:
                permits[e.a].extend(((start.ts, True), (e.ts, False)))
        if e.stage in GROUP or (e.obj and e.stage in UNIT):
            store = groups if e.stage in GROUP else units
            need(e.stage not in store[key], f"duplicate {e.stage} {key}")
            store[key][e.stage] = e
        if e.stage == "issue":
            members[e.a, e.b].append(key)
    need(not waiting, "unterminated permit wait")
    need(len(groups) == expected and groups.keys() == members.keys(), "unexpected number or identity of stripe groups")
    need(len(units) == expected * slots, "missing physical units or unresolved coalesced writes")
    need(peak <= depth, "configured RPC depth does not match trace")
    saturated = {disk: Occupancy(changes) for disk, changes in busy.items()}
    permit = {disk: Occupancy(permits[disk]) for disk in busy}
    samples, totals = defaultdict(list), defaultdict(int)
    warm = issued_bytes = warm_peak = 0
    def add(name, ns):
        need(ns >= 0, f"negative duration for {name}")
        samples[name].append(ns / 1000)
    for key, g in groups.items():
        need(set(g) == set(GROUP) and g["joined"].a == 0 and g["joined"].b == slots, f"invalid group receipt {key}")
        parts = [units[k] for k in members[key]]
        need(sorted(u["issue"].c for u in parts) == list(range(slots)), f"unexpected or duplicated unit slots {key}")
        lengths = {u["issue"].d for u in parts}
        need(len(lengths) == 1 and 0 not in lengths, f"expected equal nonempty full-stripe fragments {key}")
        issued_bytes += sum(u["issue"].d for u in parts)
        for u in parts:
            need(set(u) == set(UNIT) and u["returned"].a == 0, f"missing stage or failed physical receipt {key}")
            ts = [g["encode"].ts, g["fanout"].ts, *(u[s].ts for s in UNIT), g["joined"].ts]
            need(ts == sorted(ts), f"out-of-order stages {key}")
        if key[1] < skip_bytes:
            continue
        warm += 1
        joined = g["joined"].ts
        add("group", joined - g["encode"].ts)
        add("encode_to_fanout", g["fanout"].ts - g["encode"].ts)
        for stage in ("issue", "queued", "selected", "sending", "sent", "header", "returned"):
            values = [u[stage].ts for u in parts]
            add(stage + "_spread", max(values) - min(values))
        last = max(parts, key=lambda u: u["returned"].ts)
        chain = [("encode", g["encode"]), ("fanout", g["fanout"]),
                 *((s, last[s]) for s in UNIT), ("joined", g["joined"])]
        for (a, e), (b, f) in zip(chain, chain[1:]):
            delta = f.ts - e.ts
            add(f"critical_{a}_{b}", delta)
            totals[f"critical_{a}_{b}"] += delta
        for u in parts:
            q, end = u["queued"], u["selected"]
            warm_peak = max(warm_peak, q.c, end.c)
            full = saturated[q.a].between(q.ts, end.ts)
            at_limit = permit[q.a].between(q.ts, end.ts)
            delay = end.ts - q.ts
            totals["queue_ns"] += delay
            totals["disk_full_ns"] += full
            totals["global_at_limit_ns"] += at_limit
            add("unit_queue", delay)
            add("unit_queue_with_free_lane", delay - full)
            add("unit_wait_after_send", u["header"].ts - u["sent"].ts)
            add("unit_header_to_returned", u["returned"].ts - u["header"].ts)
    need(warm > 0, "no stripes remain after warm-up")
    return dict(groups=len(groups), fragments=len(units), issued_bytes=issued_bytes, warm_groups=warm,
                peak_permits=peak, warm_append_peak_permits=warm_peak,
                durations_us={k: distribution(v) for k, v in samples.items()}, totals_ns=dict(totals))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("trace")
    p.add_argument("--groups", required=True, type=int, help="acknowledged stripes from the writer result")
    p.add_argument("--lanes", required=True, type=int, help="configured channels per target disk")
    p.add_argument("--depth", required=True, type=int, help="configured SDK-wide physical RPC limit")
    p.add_argument("--slots", type=int, default=6)
    p.add_argument("--skip-first-bytes", type=int, default=0, help="exclude cold stripes from timings only")
    a = p.parse_args()
    print(json.dumps(analyze(a.trace, a.groups, a.lanes, a.depth, a.slots, a.skip_first_bytes), indent=2))


if __name__ == "__main__":
    main()
