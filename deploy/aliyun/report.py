"""Render public, timestamped reports from private benchmark receipts."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import mean
import argparse
import json

from topology import CLIENT, CONTROL, CS, STRIPE, labels


def percentile(bins, pct):
    rank = (sum(bins) * pct + 99) // 100
    total = 0
    for i, n in enumerate(bins):
        total += n
        if rank and total >= rank:
            return 1 << i
    return None


def summary(rows):
    if set(rows) != {f"client{i+1}" for i in range(CLIENT.count)}:
        raise ValueError("a cluster rate needs every client")
    values = list(rows.values())
    seconds = values[0]["seconds"]
    if seconds <= 0 or any((v["epoch"], v["seconds"], v["phase"]) !=
                           (values[0]["epoch"], seconds, values[0]["phase"]) for v in values):
        raise ValueError("cannot aggregate different client windows")
    ops = sum(x["ops"] for x in values)
    bins = list(map(sum, zip(*(x["bins_us"] for x in values))))
    intervals = list(map(sum, zip(*(x["interval_ops"] for x in values))))
    if len(bins) != 32 or len(intervals) != 30 or sum(bins) != ops or sum(intervals) != ops:
        raise ValueError("inconsistent latency or time bins")
    return dict(ops=ops, errors=sum(x["errors"] for x in values), late=sum(x["late"] for x in values),
                gib_s=ops*STRIPE/2**30/seconds, steady_gib_s=sum(intervals[3:-3])*STRIPE/2**30/(seconds*.8),
                p50=percentile(bins, 50), p99=percentile(bins, 99), seconds=seconds)


SCENARIOS = {
    "append": "Sequential full-stripe append",
    "pread": "Cross-client random read",
    "repeat": "Random read replay, fresh SDK",
}

STAGES = {
    "validate": "Validate RPC parameters",
    "receive": "Receive the request body",
    "request_crc": "Check request CRC",
    "writer_wait": "Acquire the Chunk writer slot",
    "chunk": "Execute the Chunk operation (inclusive)",
    "tail_wait": "Wait for outstanding tail reads before overwrite",
    "tail_read": "Look up or load a tail page",
    "dma_acquire": "Acquire DMA buffers",
    "page_work": "Assemble or verify data pages",
    "backend_io": "Submit SPDK I/O through completion callback",
    "io_resume": "Resume the RTC coroutine after callback",
    "response_crc": "Compute response CRC",
    "send": "Send the response on the local socket",
}


def stage_table(telemetry):
    hosts = ("cs1", f"cs{CS.count}")
    if not any(telemetry[h][phase].get("stages") for h in hosts for phase in ("append", "pread")):
        return ["## ChunkServer latency", "", "Stage samples were unavailable on both sampled ChunkServers."]
    lines = ["## ChunkServer latency", "",
             f"Mean microseconds per sampled physical Chunk request, shown as {hosts[0]} / {hosts[1]}. "
             "Each mean divides the change in the stage's accumulated time by its sample count. "
             "Chunk execution includes its storage stages. Adding these means would double-count work. "
             "A dash denotes a stage with no samples.", "",
             "| Stage | Append (µs) | Random read (µs) |",
             "|---|---:|---:|"]
    for stage, name in STAGES.items():
        values = []
        for phase in ("append", "pread"):
            pairs = [telemetry[h][phase].get("stages", {}).get(stage) for h in hosts]
            values.append(" / ".join(f"{v['mean_us']:.2f}" if v else "—" for v in pairs) if any(pairs) else "—")
        lines.append(f"| {name} | {values[0]} | {values[1]} |")
    return lines


def render(p, result):
    started = datetime.fromisoformat(result["started"].replace("Z", "+00:00")).astimezone(timezone(timedelta(hours=8)))
    title = started.strftime("%Y-%m-%d %H:%M:%S UTC+8")
    slug = started.strftime("%Y-%m-%d-%H%M%S-CST") + ".md"
    env = result["environment"]
    lines = [f"# EC_UAW mini-cluster benchmark · {title}", "", "## Environment and deployment", "",
             f"Alibaba Cloud `{env['zone']}`, one private VPC. Server and SDK revision `{p['commit']}`, "
             f"Clang/libc++, x86-64. Guest image `{env['image']}`.", "",
             "| Role | Hosts × instance type | vCPU / RAM per host | Sustained NIC per host | Deployment |",
             "|---|---|---|---:|---|"]
    role_names = {"cs": "ChunkServer", "client": "SDK client", "control": "Control plane"}
    for r, purpose in ((CS, "One CS per 1,788 GiB local NVMe, ext4 with a 1 TiB SPDK AIO file."),
                       (CLIENT, f"{p['lanes']} synchronous application lanes across {p['sdks']} SDK instances per host."),
                       (CONTROL, "One RS, one MS and PostgreSQL 16 with WAL on 16 GiB tmpfs and 4 GiB shared buffers.")):
        lines.append(f"| {role_names[r.name]} | {r.count} × `{r.sku}` | {r.vcpu} / {r.memory_gib} GiB | "
                     f"{r.network_gbps} Gbit/s | {purpose} |")
    lines += ["", "EC_UAW 4+2, two redo Chunks, 512 KiB stripes (4 × 128 KiB of data), 64 MiB per data Chunk "
              "and 4 GiB per Blob. Each SDK uses four I/O threads, two connections per disk and a 3 s call timeout. "
              "Each CS uses one RTC owner, SPDK AIO depth 32, 128 in-flight RPCs, 128 connections, 1 MiB fiber stacks, "
              "a 2 GiB memory budget and unlimited foreground bandwidth.", "",
              "## SDK throughput and latency", "",
              "| Scenario (512 KiB per call) | Client hosts × SDKs per host | Duration | Successful calls | Calls/s | Logical GiB/s | P50 / P99 (ms) |",
              "|---|---|---:|---:|---:|---:|---:|"]
    for key, name in SCENARIOS.items():
        s = summary(result["phases"][key])
        if s["errors"] or not s["ops"]:
            raise ValueError("cannot publish a phase with failed or zero SDK operations")
        lines.append(f"| {name} | {CLIENT.count} clients × {p['sdks']} SDKs | {s['seconds']} s | {s['ops']:,} | {s['ops']/s['seconds']:,.0f} | "
                     f"{s['gib_s']:.3f} | {s['p50']/1000:.3f} / {s['p99']/1000:.3f} |")
    lines += ["", f"All three phases ran separately on the same {CLIENT.count} client hosts "
              f"({CLIENT.count*p['sdks']} SDK instances, {CLIENT.count*p['lanes']} synchronous lanes in total). "
              "Each rate sums successful logical bytes across those hosts over one shared wall-clock window. "
              "Writers rotate at 4 GiB. Each reader verifies every byte from a different client's Blobs. Replay starts "
              "new SDK processes with the same deterministic sequence of random aligned offsets. "
              "P50 and P99 are upper edges of the merged SDK call-duration histogram. "
              "Validation and Blob rotation consume wall time outside the timed SDK calls.", ""]
    net = result["network"]
    windows = {(r["epoch"], r["seconds"]) for r in net.values()}
    if set(net) != set(labels(CLIENT)) or len(windows) != 1:
        raise ValueError("incomplete TCP calibration")
    seconds = next(iter(windows))[1]
    gbps = 8 * sum(r["bytes"] for r in net.values()) / (seconds * 1e9)
    lines += [f"TCP calibration sent **{gbps:.2f} Gbit/s** client-to-CS over {seconds} s "
              "(two targets per client, four streams per target). This short window can use NIC burst bandwidth.", "",
              "## NIC and local NVMe load", "",
              "| Scenario | Client RX / TX (Gbit/s) | CS RX / TX (Gbit/s) | NVMe read / write (GiB/s) | "
              "NVMe read / write (kIOPS) | Mean disk busy | Mean disk queue |",
              "|---|---:|---:|---:|---:|---:|---:|"]
    telemetry = result["telemetry"]
    for phase, name in SCENARIOS.items():
        storage = [telemetry[h][phase] for h in labels(CS)]
        clients = [telemetry[h][phase] for h in labels(CLIENT)]
        def rates(rows, keys, scale, places):
            return " / ".join(f"{sum(r[k] for r in rows)*scale:.{places}f}" for k in keys)
        lines.append(f"| {name} | {rates(clients, ('rx', 'tx'), 8e-9, 2)} | {rates(storage, ('rx', 'tx'), 8e-9, 2)} | "
                     f"{rates(storage, ('read_bytes', 'write_bytes'), 2**-30, 3)} | "
                     f"{rates(storage, ('reads', 'writes'), .001, 2)} | "
                     f"{mean(r['io_busy_pct'] for r in storage):.1f}% | {mean(r['avg_queue'] for r in storage):.2f} |")
    lines += ["", "Linux interface and block-device counters cover the same phase windows. Rates are summed over "
              "four client NICs, eight CS NICs and eight local SSDs. Busy time and weighted outstanding I/O "
              "are means per disk. Clients use only a 40 GiB boot ESSD. Boot-volume traffic was outside the disk sample.", ""]
    lines += stage_table(telemetry)
    lines += ["", "## Resource limits", "",
              "The eight storage NICs provide 160 Gbit/s sustained. Before protocol overhead, healthy reads have "
              "an 18.63 GiB/s network ceiling. Full-stripe 4+2 appends send 1.5 physical bytes per logical byte, "
              "giving a 12.42 GiB/s network ceiling.", "",
              "| Scenario | Mean client / CS / control CPU busy | All-host CPU-seconds per logical GiB |",
              "|---|---:|---:|"]
    for phase, name in SCENARIOS.items():
        busy = [mean(telemetry[h][phase]["cpu_busy_pct"] for h in labels(role)) for role in (CLIENT, CS, CONTROL)]
        cores = sum(role.vcpu*role.count*pct/100 for role, pct in zip((CLIENT, CS, CONTROL), busy))
        lines.append(f"| {name} | {' / '.join(f'{n:.2f}%' for n in busy)} | "
                     f"{cores/summary(result['phases'][phase])['gib_s']:.2f} |")
    write = summary(result["phases"]["append"])["gib_s"]
    read = summary(result["phases"]["pread"])["gib_s"]
    lines += ["", f"Append delivered {100*write/read:.1f}% of the read rate. One aligned 512 KiB write sends "
              "six 128 KiB fragments (768 KiB) and waits for all six acknowledgements. A healthy read fetches "
              "four fragments (512 KiB). Full stripes use the two parity Chunks directly and generate no tail redo. "
              f"At the observed read payload rate, the 1.5× traffic factor alone predicts {read/1.5:.2f} GiB/s "
              "for writes if both directions sustain equal wire throughput."]
    return slug, "\n".join(lines) + "\n"

def write(directory, p, result):
    if result.get("status") != "complete" or not result.get("network"):
        return None
    name, body = render(p, result)
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_text(body)
    return path


def compare(baseline, current):
    for key in ("workload", "environment"):
        if not baseline.get(key) or baseline[key] != current.get(key):
            raise ValueError("different or missing benchmark " + key)
    if any(r.get("status") != "complete" for r in (baseline, current)):
        raise ValueError("compare two successfully verified complete rounds")
    lines = ["| Phase | Baseline GiB/s | Current GiB/s | Throughput change | P99 bound before / after |",
             "|---|---:|---:|---:|---:|"]
    for phase, name in SCENARIOS.items():
        a, b = (summary(r["phases"][phase]) for r in (baseline, current))
        if a["errors"] or b["errors"] or not a["ops"] or not b["ops"]:
            raise ValueError("each phase needs verified successful IO without errors")
        lines.append(f"| {name} | {a['gib_s']:.3f} | {b['gib_s']:.3f} | "
                     f"{100*(b['gib_s']/a['gib_s']-1):+.2f}% | {a['p99']} / {b['p99']} µs |")
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Compare two complete, matching cluster receipts.")
    parser.add_argument("baseline", type=Path)
    parser.add_argument("current", type=Path)
    args = parser.parse_args()
    print(compare(json.loads(args.baseline.read_text()), json.loads(args.current.read_text())))
