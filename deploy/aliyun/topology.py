"""Fixed placement, workload, price ceilings and the private benchmark network."""

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_CEILING
import re


@dataclass(frozen=True)
class Role:
    name: str               # Role prefix used in receipts, resource names and topology discovery.
    count: int              # Number of separate ECS instances of this role.
    sku: str                # Fixed x86 ECS instance type for repeatable performance comparisons.
    vcpu: int               # Virtual CPUs per instance.
    memory_gib: int         # RAM provisioned per instance, in GiB.
    network_gbps: int       # Sustained VPC network rate per instance, in decimal Gbit/s.
    spot_bid: str           # Maximum compute-only hourly spot bid in CNY, or empty for normal pay-as-you-go.
    local_nvme_gib: int = 0 # Nominal capacity of the single included local NVMe, zero for cloud-boot-only hosts.


CONTROL = Role("control", 1, "ecs.g8i.4xlarge", 16, 64, 12, "0.900")
CLIENT = Role("client", 4, "ecs.c9ae.24xlarge", 96, 192, 50, "7.500")
CS = Role("cs", 8, "ecs.i5.2xlarge", 8, 64, 20, "", 1788)
ROLES = (CS, CONTROL, CLIENT)
MODE = "mini-cluster"
REGIONS = {"cn-hangzhou": "Hangzhou", "cn-beijing": "Beijing"}
REGION, ZONE = "cn-hangzhou", "cn-hangzhou-b"
IMAGE_ID = "ubuntu_24_04_x64_20G_alibase_20261123.vhd"
DEFAULT_LANES, SDK_INSTANCES = 16, 4
BOOT_GIB, AIO_GIB, PG_TMPFS_GIB = 40, 1024, 16
DATA, PARITY, STRIPE = 4, 2, 512 << 10
WALL_MINUTES = 45
ROUND_SECONDS = 900
HOURLY_LIMIT, ROUND_BUDGET, CAMPAIGN_LIMIT = map(Decimal, ("66", "52", "100"))
ALLOWANCE = Decimal("2")
TAG = "kytestore-lab-run"
CIDR = "172.27.1.0/24"
# The controller uses short UTC-labelled windows on every machine. Offsets reserve time for close, manifest
# handoff, cross-client validation and receipt collection within the same 15-minute testing window.
NET_START, NET_END = 10, 75
WRITE_START, WRITE_END = 90, 390
READ_START, READ_END = 455, 755
REPEAT_START, REPEAT_END = 775, 865


def stamp(epoch=None):
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if epoch is not None else datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def release_deadline(now):
    # Four or more vCPUs have a two-minute billing minimum in the last hourly bucket. Preserve the
    # full wall-time allowance unless expiry in that bucket would exceed 45 billed minutes.
    deadline = (int(now) // 60 + WALL_MINUTES) * 60
    hour = deadline // 3600 * 3600
    if 0 < deadline - hour < 120 and (hour - now + 120) > WALL_MINUTES * 60:
        return hour
    return deadline


def money(value):
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        raise ValueError("invalid cost") from None
    if not number.is_finite() or number < 0:
        raise ValueError("cost must be finite and nonnegative")
    return number


def cents(value):
    return money(value).quantize(Decimal("0.01"), rounding=ROUND_CEILING)


def labels(role):
    return [f"{role.name}{index + 1}" for index in range(role.count)]


def layout():
    return dict(mode=MODE, roles=[asdict(r) for r in ROLES], data_units=DATA, parity_units=PARITY, redo_units=PARITY,
                stripe_bytes=STRIPE, chunk_bytes=64 << 20, blob_bytes=4 << 30, aio_gib=AIO_GIB, pg_tmpfs_gib=PG_TMPFS_GIB,
                boot_gib=BOOT_GIB, round_seconds=ROUND_SECONDS, resource_ttl_minutes=WALL_MINUTES)


def validate_settings(s):
    if not re.fullmatch(r"[a-z][a-z0-9-]{2,30}", s["region"]) or not s["zone"].startswith(s["region"] + "-"):
        raise ValueError("choose a matching ECS region and zone")
    if s.get("bucket") and not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", s["bucket"]):
        raise ValueError("invalid OSS bucket name")
    if s.get("resource_group") and not re.fullmatch(r"rg-[a-zA-Z0-9]+", s["resource_group"]):
        raise ValueError("invalid resource group")


def price_summary(rows, budget=ROUND_BUDGET):
    if [r["role"] for r in rows] != [r.name for r in ROLES]:
        raise ValueError("incomplete role prices")
    current = sum(r.count * money(row["hourly"]) for r, row in zip(ROLES, rows))
    ceiling = sum(r.count * money(row["ceiling"]) for r, row in zip(ROLES, rows))
    estimate = cents(ceiling * WALL_MINUTES / 60 + ALLOWANCE)
    if current > ceiling or ceiling > HOURLY_LIMIT or estimate > money(budget):
        raise ValueError(f"live price exceeds approved ceilings: hourly={current}, bounded hourly={ceiling}, round={estimate}")
    return dict(currency="CNY", roles=rows, hourly=str(current), hourly_ceiling=str(ceiling), round_ceiling=str(estimate),
                max_minutes=WALL_MINUTES, allowance=str(ALLOWANCE))


def network_template(run, settings):
    ref = lambda name: {"Ref": name}
    tags = [{"Key": TAG, "Value": run}]
    resources = {}
    def add(name, kind, **props):
        resources[name] = {"Type": "ALIYUN::ECS::" + kind, "Properties": props}
    add("Vpc", "VPC", VpcName="kyte-lab-" + run, ResourceGroupId=settings["resource_group"],
        CidrBlock="172.27.0.0/16", Tags=tags)
    add("Subnet", "VSwitch", VpcId=ref("Vpc"), ZoneId=settings["zone"], CidrBlock=CIDR, Tags=tags)
    add("Group", "SecurityGroup", VpcId=ref("Vpc"), SecurityGroupName="kyte-lab-" + run,
        ResourceGroupId=settings["resource_group"], Tags=tags,
        SecurityGroupIngress=[dict(IpProtocol="tcp", PortRange=f"{port}/{port}", SourceCidrIp=CIDR)
                              for port in (9700, 9800, 19000, 19001, 19100)])
    return {"ROSTemplateFormatVersion": "2015-09-01", "Resources": resources,
            "Outputs": {name: {"Value": ref(name)} for name in ("Subnet", "Group")}}
