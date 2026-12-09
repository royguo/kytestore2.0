"""Describe and price the GPU storage and metadata hosts in the KV cache lab."""

import json
from pathlib import Path

from cli_setup import cli_profile_name
from cloud import AliyunApi, CloudError
from topology import stamp, validate_settings


TEMPLATE = Path(__file__).with_name("gpu-mini-cluster.ros.json")


def quote(api, group, image):
    sku = group["InstanceType"]
    images = api.api("ecs", "DescribeImages", ImageId=image, InstanceType=sku, Architecture="x86_64",
                     OSType="linux", Status="Available")["Images"]["Image"]
    if not any(row["ImageId"] == image for row in images):
        raise CloudError(f"image {image} is unavailable for {sku} in {api.s['region']}")
    selection = dict(InstanceType=sku, NetworkCategory="vpc", SpotStrategy=group["SpotStrategy"])
    api.require_available("InstanceType", sku, **selection)
    api.require_available("SystemDisk", group["SystemDiskCategory"], **selection)

    # ECS can round or discount a group separately from an individual host.
    options = dict(ResourceType="instance", InstanceType=sku, ImageId=image, SpotStrategy=group["SpotStrategy"],
                   InternetMaxBandwidthOut=group["InternetMaxBandwidthOut"])
    options.update({"SystemDisk.Category": group["SystemDiskCategory"], "SystemDisk.Size": group["SystemDiskSize"],
                    "SystemDisk.PerformanceLevel": group["SystemDiskPerformanceLevel"]})
    for index, disk in enumerate(group.get("DiskMappings", []), 1):
        api.require_available("DataDisk", disk["Category"], **selection)
        for field in ("Category", "Size", "PerformanceLevel"):
            if field in disk:
                options[f"DataDisk.{index}.{field}"] = disk[field]
    single = api.hourly_price(**options)
    total = single if group["MaxAmount"] == 1 else api.hourly_price(amount=group["MaxAmount"], **options)
    if min(single, total) <= 0:
        raise CloudError(f"missing pay-as-you-go price for {sku}")
    return single, total


def show(args):
    template = json.loads(TEMPLATE.read_text())
    params = template["Parameters"]
    groups = {name: resource["Properties"] for name, resource in template["Resources"].items()
              if resource["Type"] == "ALIYUN::ECS::InstanceGroup"}
    default_zone = params["ZoneId"]["Default"]
    default_region = default_zone.rsplit("-", 1)[0]
    settings = dict(region=default_region, zone=default_zone)
    if args.settings.is_file():
        settings.update(json.loads(args.settings.read_text()))
    elif args.preview:
        raise ValueError("run python3 deploy/aliyun/lab.py init before requesting live prices")
    settings["zone"] = args.zone or (default_zone if settings["region"] == default_region else settings["zone"])
    validate_settings(settings)
    image = args.image_id or params["ImageId"]["Default"]
    print(template["Description"])
    copies = template["Outputs"]["CacheReplicaCount"]["Value"]
    print(f"{settings['zone']} | {image} | {copies} replicas per cache Blob")
    for name, group in groups.items():
        disks = [f"{group['SystemDiskSize']} GiB {group['SystemDiskCategory']} {group['SystemDiskPerformanceLevel']} boot"]
        disks.extend(f"{disk['Size']} GiB {disk['Category']} cache" for disk in group.get("DiskMappings", []))
        print(f"  {name} | {group['MaxAmount']} x {group['InstanceType']} | {' + '.join(disks)} per host")
    if args.preview:
        api = AliyunApi(settings, cli_profile_name(settings.get("profile")))
        prices = {name: quote(api, group, image) for name, group in groups.items()}
        for name, (single, subtotal) in prices.items():
            print(f"  {name} | CNY {single}/hour per host, CNY {subtotal}/hour for the group")
        total = sum(subtotal for _, subtotal in prices.values())
        print(f"{stamp()} | CNY {total}/hour for the cluster (pay-as-you-go)")
        print(f"Estimated cluster charge is CNY {total / 2:.2f} for 30 minutes or CNY {total * 45 / 60:.2f} for 45 minutes.")
