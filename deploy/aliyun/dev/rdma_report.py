#!/usr/bin/env python3
"""Summarize paired RDMA lab receipts and optionally export every validated sample."""
import argparse
import csv
import json
from pathlib import Path
from statistics import median


def load(path):
    return json.loads(path.read_text())


def samples(root):
    plan = load(root / "state.json")
    params = plan["spec"]["params"]
    depths = {"fio-rdma": 1, "fio-rdma-1": 1, "fio-rdma-4": 4, "fio-rdma-16": 16, "fio-tcp": 1,
              "send-lat": 1, "write-qd1": 1, "write-qd16": 16, "write-steady": 16}
    fio_cases = {"fio-rdma", "fio-tcp"} if "suite" not in params else {"fio-rdma-1", "fio-rdma-4", "fio-rdma-16", "fio-tcp"}
    rows = []
    for n in (1, 2, 3):
        folder = root / "results" / f"round-{n}"
        client, server = (load(folder / (role + "-0.json"))["output"] for role in ("client", "server"))
        expected = set(fio_cases)
        if params.get("suite") != "send-depth":
            expected.update(("send-lat", "write-qd1", "write-qd16"))
            if n == 3:
                expected.add("write-steady")
        if (client["round"], server["round"]) != (n, n) or any(set(r["cases"]) != expected for r in (client, server)):
            raise ValueError(f"incomplete or mismatched case list in {folder}")
        for case in sorted(expected):
            a, b = client["cases"][case], server["cases"][case]
            if not (a["ok"] and a["peer_ok"] and b["ok"]):
                raise ValueError(f"{folder.name} {case} failed in {root.name}: {a.get('error') or b.get('error')}")
            m = a["metrics"]
            fio = case.startswith("fio-")
            if fio and not (m["bytes"] == b["metrics"]["bytes"] == params["size_mib"] * (1 << 20)):
                raise ValueError(f"partial {case} transfer in {folder}")
            rows.append(dict(run=plan["run"], session_pass=plan.get("session_pass", 1), round=n, workload=case,
                             depth=depths[case], block_B=64 if case == "send-lat" else 65536,
                             bytes_sent=m.get("bytes"), bytes_received=b["metrics"]["bytes"] if fio else None,
                             gbps=m["bandwidth_Bps"] * 8e-9 if fio else m.get("gbps"), iops=m.get("iops"),
                             p50_us=m.get("p50_us"), p99_us=m.get("p99_us"), fio_cpu_percent=m.get("cpu_percent"),
                             target_depth_percent=m.get("iodepth_percent", {}).get(str(depths[case])),
                             erdma_tx_bytes=a["counters"].get("tx_bytes_cnt"),
                             erdma_rx_bytes=b["counters"].get("rx_bytes_cnt")))
    return rows


def table(rows):
    lines = ["| Workload | Depth | Runs | Gbit/s | IOPS | p50 µs | p99 µs |",
             "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for case in dict.fromkeys(row["workload"] for row in rows):
        cases = [r for r in rows if r["workload"] == case]
        columns = []
        for metric in ("gbps", "iops", "p50_us", "p99_us"):
            data = [r[metric] for r in cases if r[metric] is not None]
            columns.append(f"{median(data):,.2f}" if data else "—")
        lines.append("| " + " | ".join([case, str(cases[0]["depth"]), str(len(cases)), *columns]) + " |")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path, nargs="+", help="run directories, including saved passes in each session")
    parser.add_argument("--csv", type=Path, help="write validated client samples and receiver byte counts")
    args = parser.parse_args()
    all_rows = []
    for root in args.runs:
        passes = load(root / "state.json").get("passes")
        directories = [root]
        if passes is not None:
            directories = []
            for p in passes:
                if p["outcome"] == "complete":
                    directories.append((root / p["results"]).parent)
                else:
                    print(f"Pass {p['pass']}: {p['outcome']} ({root / p['results']})")
        for directory in directories:
            rows = samples(directory)
            print(f"## Run {rows[0]['run']} pass {rows[0]['session_pass']}\n\n{table(rows)}\n")
            all_rows.extend(rows)
    if args.csv:
        if not all_rows:
            parser.error("no successfully verified passes to export")
        with args.csv.open("w", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=list(all_rows[0]))
            writer.writeheader()
            writer.writerows(all_rows)


if __name__ == "__main__":
    main()
