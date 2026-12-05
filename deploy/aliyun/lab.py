#!/usr/bin/env python3
"""Interactive and non-interactive entry points for the Alibaba Cloud storage benchmarks."""

import argparse
from datetime import date
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import uuid

import artifacts
import report
from cli_setup import DEFAULT_PROFILE, cli_profile_name, configure_profile
from cloud import Cloud
from lifecycle import execute, load, lock, save
from topology import (CAMPAIGN_LIMIT, DEFAULT_LANES, IMAGE_ID, MODE, PROFILES, REGION, REGIONS, ROUND_BUDGET, ZONE,
                      layout, money, selected_zone, stamp, validate_settings)


def state_root():
    return Path(os.environ.get("XDG_STATE_HOME", Path.home() / ".local/state")) / "kytestore/aliyun"


def initialize(args):
    config = load(args.settings) if args.settings.is_file() else {}
    interactive = sys.stdin.isatty() and not args.non_interactive
    region = args.region or config.get("region", REGION)
    if interactive and not args.region:
        regions = list(REGIONS)
        for i, key in enumerate(regions, 1):
            print(f"  {i}. {REGIONS[key]} ({key})")
        pick = input(f"Region [{region}]: ").strip()
        if pick:
            region = regions[int(pick)-1] if pick in map(str, range(1, len(regions)+1)) else pick
    zone = args.zone or (config.get("zone") if config.get("region") == region else None)
    if not zone or zone == "auto":
        zone = ZONE if region == REGION else region + "-b"
    config = dict(region=region, zone=zone, profile=cli_profile_name(args.credentials or config.get("profile", DEFAULT_PROFILE)),
                  bucket=args.bucket or config.get("bucket", ""), resource_group=args.resource_group or config.get("resource_group", ""))
    validate_settings(config)
    configure_profile(config["profile"], region, args, interactive, save)
    save(args.settings, config)
    print(f"Saved {args.settings}. Run python3 deploy/aliyun/lab.py bench to see the live CNY quote.")
    print("Agent mode: bench --preview, then bench --approve RUN_ID. Use --budget and --campaign-budget to lower costs.")


def display(profile, lanes, zone):
    print(f"{profile.mode} | up to 15 minutes of measurement | 45-minute ECS auto-release | private VPC")
    print(f"Selected zone: {zone}; guest image: {IMAGE_ID}")
    for role in profile.roles:
        disk = f"1 × {role.local_nvme_gib} GiB local NVMe" if role.local_nvme_gib else "cloud boot only"
        print(f"  {role.count} x {role.name:7s} {role.sku:18s} {role.vcpu:2d} vCPU  {role.memory_gib:3d} GiB"
              f"  {role.network_gbps:2d} Gbit/s sustained per host  {disk}")
    placement = "Dedicated control, storage and client hosts" if profile.network else "RS, MS, PG, CS and SDK on one host"
    protection = "1 replica" if profile.replica_count else "EC_UAW 4+2, 2 redo"
    print(f"{placement}. PostgreSQL on tmpfs. One {profile.image_gib} GiB SPDK AIO image per CS.")
    print(f"{protection}; 64 MiB Chunks, 4 GiB Blobs. Load: {lanes} concurrent application lanes across {profile.sdks} SDK(s) per client.")
    for phase in profile.phases:
        print(f"  {phase.name:10s} {phase.io_bytes >> 10:3d} KiB per call, {phase.seconds} s")


def fingerprint():
    paths = [*sorted(artifacts.HERE.glob("*.py")), artifacts.HERE / "guest.sh",
             artifacts.ROOT / "tests/benchmarks/mini_cluster_bench.cc"]
    return hashlib.sha256("".join(artifacts.sha256(p) for p in paths).encode()).hexdigest()


def run_dir(root, run):
    if not re.fullmatch("[0-9a-f]{32}", run):
        raise ValueError("invalid run ID")
    return root / "runs" / run


def bench(args):
    root = args.state_dir.expanduser().resolve()
    profile = PROFILES[args.mode]
    if not (args.release or args.status or args.approve) and args.lanes_per_client < profile.sdks:
        raise ValueError(f"{profile.mode} needs at least {profile.sdks} lanes for its SDK instances")
    if args.describe:
        settings = load(args.settings) if args.settings.is_file() else dict(region=REGION, zone=ZONE)
        settings["zone"] = selected_zone(profile, settings, args.zone)
        validate_settings(settings)
        display(profile, args.lanes_per_client, settings["zone"])
        return
    if args.release or args.status:
        folder = run_dir(root, args.release or args.status)
        path = folder / "state.json"
        p = load(path)
        if args.release and p.get("stage") != "released":
            with lock(folder / "execution.lock"):
                p = load(path)
                c = Cloud(p)
                if str(c.api("sts", "GetCallerIdentity")["AccountId"]) != p["account"]:
                    raise ValueError("the CLI account differs from the approved run")
                c.release()
                p.update(verified_gone=stamp(), stage="released")
                save(path, p)
        print(json.dumps({k: p.get(k) for k in ("run", "stage", "release_at", "verified_gone")}))
        return
    if args.approve:
        folder = run_dir(root, args.approve)
        p = load(folder / "state.json")
    else:
        if not args.settings.is_file():
            raise ValueError("configure your CLI profile with python3 deploy/aliyun/lab.py init")
        settings = load(args.settings)
        settings["zone"] = selected_zone(profile, settings, args.zone)
        validate_settings(settings)
        display(profile, args.lanes_per_client, settings["zone"])
        if not re.fullmatch("[A-Za-z0-9_-]{1,64}", args.campaign):
            raise ValueError("invalid campaign identifier")
        if not 0 < money(args.budget) <= ROUND_BUDGET or not 0 < money(args.campaign_budget) <= CAMPAIGN_LIMIT:
            raise ValueError("choose a positive round budget up to CNY 52 and campaign budget up to CNY 100")
        run = uuid.uuid4().hex
        folder = run_dir(root, run)
        p = dict(version=2, run=run, stack="kyte-lab-" + run, layout=layout(profile), settings=settings, stage="quoted",
                 profile=cli_profile_name(settings["profile"]), commit=artifacts.revision(args.ref), lanes=args.lanes_per_client, sdks=profile.sdks,
                 budget=args.budget, campaign=args.campaign, campaign_budget=args.campaign_budget, controller=fingerprint(),
                 quoted_at=int(time.time()))
        c = Cloud(p)
        c.discover()
        p["quote"] = c.quote(p["budget"])
        save(folder / "state.json", p)
        for row in p["quote"]["roles"]:
            print(f"  {row['role']:7s} {row['count']} x CNY {row['hourly']}/hour")
        print(f"CNY {p['quote']['hourly']}/hour now; round ceiling CNY {p['quote']['round_ceiling']}. Run ID: {run}")
        if args.preview or not sys.stdin.isatty():
            print(f"Approve within 15 minutes with: python3 deploy/aliyun/lab.py bench --approve {run}")
            return
        if input("Submit this benchmark and release after completion? [y/N] ").strip().lower() not in ("y", "yes"):
            return
    with lock(folder / "execution.lock"):
        p = load(folder / "state.json")
        if p["stage"] != "quoted" or time.time() - p["quoted_at"] > 900 or p["controller"] != fingerprint():
            raise ValueError("quote already used, expired or workload changed; run bench --preview again")
        c = Cloud(p)
        if str(c.api("sts", "GetCallerIdentity")["AccountId"]) != p["account"]:
            raise ValueError("the CLI account differs from the quoted account")
        p["digests"] = artifacts.prepare(p, folder, args.bundle)
        try:
            execute(p, folder, root / "campaigns" / (p["campaign"] + ".json"), c)
        finally:
            receipt = folder / "result.json"
            if receipt.is_file():
                result = load(receipt)
                if path := report.write(args.report_dir or artifacts.ROOT / "docs/benchmarks" / p["layout"]["mode"], p, result):
                    print(f"Report: {path}")
                print(f"Raw receipt: {receipt}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    init = commands.add_parser("init", help="configure your local profile and region")
    run = commands.add_parser("bench", help="quote or run a storage benchmark")
    for sub in (init, run):
        sub.add_argument("--settings", type=Path, default=Path.home() / ".config/kytestore/aliyun-lab.json")
    for key in ("region", "zone", "bucket", "resource-group"):
        init.add_argument("--" + key)
    init.add_argument("--credentials", type=cli_profile_name)
    init.add_argument("--from-env", action="store_true")
    init.add_argument("--install-cli", action="store_true")
    init.add_argument("--download-dir", type=Path)
    init.add_argument("--non-interactive", action="store_true")
    actions = run.add_mutually_exclusive_group()
    for key in ("describe", "preview"):
        actions.add_argument("--" + key, action="store_true")
    for key in ("approve", "status", "release"):
        actions.add_argument("--" + key, metavar="RUN_ID")
    run.add_argument("--mode", choices=PROFILES, default=MODE)
    run.add_argument("--zone", help="override the preset zone for this quote")
    def lanes(value):
        count = int(value)
        if not 1 <= count <= 128:
            raise argparse.ArgumentTypeError("choose 1 to 128 concurrent lanes per client")
        return count
    run.add_argument("--lanes-per-client", type=lanes, default=DEFAULT_LANES,
                     help="concurrent workload lanes per client (default: %(default)s)")
    run.add_argument("--ref", default="HEAD", help="server/SDK revision")
    run.add_argument("--bundle", type=Path, help="prebuilt clean archive of the selected revision")
    run.add_argument("--budget", default=str(ROUND_BUDGET))
    run.add_argument("--campaign-budget", default=str(CAMPAIGN_LIMIT))
    run.add_argument("--campaign", default=date.today().isoformat(), help="shared local accounting key for all retries")
    run.add_argument("--report-dir", type=Path, help="default: docs/benchmarks/<approved mode>")
    run.add_argument("--state-dir", type=Path, default=state_root())
    args = parser.parse_args()
    if args.action == "init":
        initialize(args)
    else:
        bench(args)


if __name__ == "__main__":
    def interrupted(*_):
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, interrupted)
    try:
        main()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError, KeyboardInterrupt) as e:
        sys.exit(f"lab: {e}")
