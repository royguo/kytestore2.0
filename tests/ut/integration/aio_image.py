"""Prepare private disk directories for standalone process tests."""

# These SDK fixtures assert immediate operation results while bursting large reads and writes.
# The admission suite exercises bandwidth rejection and refill against a controlled clock.
SDK_CONTRACT_RATES = ("--read-mib-per-second=0", "--write-mib-per-second=0")
# Formatting initializes the backing image before CS can publish either listener.
FRESH_DISK_START_SECONDS = 60
# This multi-operation contract includes waiting for the physical reclamation of a specific UID.
SDK_LIFECYCLE_SECONDS = 120


def create_image(data_dir, mib=1024):
    # Shared SDK tests create several default-size, preallocated 64 MiB Chunks.
    data_dir.mkdir(parents=True, exist_ok=True)
    image = data_dir / "device.img"
    with image.open("xb") as stream:
        stream.truncate(mib << 20)
    return image


def disk_args(data_dir, meta_dir=None, port=0):
    if meta_dir is None:
        meta_dir = data_dir.with_name(data_dir.name + ".meta")
    return [str(port), f"--disk-data-dir={data_dir}", f"--disk-meta-dir={meta_dir}"]
