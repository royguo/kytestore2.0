"""Local CLI installation and credential setup for the Alibaba Cloud lab."""

import fcntl
import os
import platform
import re
import shlex
import shutil
import subprocess
import tempfile
from pathlib import Path


DEFAULT_PROFILE = "kytestore-lab"

INSTALL_HELP = (
    "If the lab runs in Docker, install the CLI inside that container or its image. "
    "To install into ~/.local/bin with live download progress, run this from the repository root.\n"
    "  python3 deploy/aliyun/lab.py init\n"
    "To resume an archive left here by the official installer, add --download-dir .\n"
    "With APT, check 'apt-cache policy aliyun-cli'. If it lists a suitable Candidate, "
    "run 'sudo apt install aliyun-cli'.\n"
    "On Alibaba Cloud Linux 3, use 'sudo yum install aliyun-cli' or 'sudo dnf install aliyun-cli'.\n"
    "Check the installed CLI with 'aliyun version'.")


def cli_profile_name(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,63}", value):
        raise ValueError("invalid CLI profile name")
    return value


def credential_help(profile=DEFAULT_PROFILE):
    return ("Configure or reuse this local CLI profile with\n"
            f"  python3 deploy/aliyun/lab.py init --credentials {shlex.quote(profile)}")


def find_cli():
    return shutil.which("aliyun") or shutil.which("aliyun", path=str(Path.home() / ".local/bin"))


def profile_home(profile):
    return Path.home() / ".config/kytestore/aliyun-profiles" / cli_profile_name(profile)


def cli_environment(profile):
    # Keep lab-managed keys out of argv, the run plan and the operator's existing CLI configuration.
    home = profile_home(profile)
    if (home / ".aliyun/config.json").is_file():
        return dict(os.environ, HOME=str(home), ALIBABA_CLOUD_IGNORE_PROFILE="FALSE")
    return None


def has_profile(cli, profile):
    listing = subprocess.run([cli, "configure", "list"], stdin=subprocess.DEVNULL, capture_output=True,
                             text=True, timeout=10, env=cli_environment(profile))
    for line in listing.stdout.splitlines() if listing.returncode == 0 else ():
        columns = line.split("|")
        if (len(columns) >= 3 and columns[1].strip() != "Credential" and columns[2].strip() == "Valid"
                and columns[0].strip().removesuffix("*").rstrip() == profile):
            return True
    return False


def configure_profile(profile, region, args, interactive, save):
    cli = find_cli()
    if cli is None:
        consent = args.install_cli or (interactive and input(
            "Alibaba Cloud CLI is missing. Install in ~/.local/bin? [y/N] ").strip().lower() in ("y", "yes"))
        if not consent:
            raise ValueError(f"Alibaba Cloud CLI is required. Use init --install-cli or install it locally.\n{INSTALL_HELP}")
        cli = install_cli(args.download_dir)
    if not args.from_env and has_profile(cli, profile):
        if not interactive or input(f"Reuse CLI profile {profile}? [Y/n] ").strip().lower() not in ("n", "no"):
            return
    if args.from_env:
        access = os.environ.get("ALIBABA_CLOUD_ACCESS_KEY_ID", "")
        secret = os.environ.get("ALIBABA_CLOUD_ACCESS_KEY_SECRET", "")
        token = os.environ.get("ALIBABA_CLOUD_SECURITY_TOKEN")
    elif interactive:
        access = input("AccessKey ID: ").strip()
        secret = input("AccessKey Secret (visible in this terminal): ").strip()
        token = None
    else:
        raise ValueError("select an existing --credentials profile or use --from-env with "
                         "ALIBABA_CLOUD_ACCESS_KEY_ID and ALIBABA_CLOUD_ACCESS_KEY_SECRET")
    if not access.strip() or not secret.strip():
        raise ValueError("both AccessKey ID and AccessKey Secret are required")
    record = dict(name=profile, mode="StsToken" if token else "AK", access_key_id=access,
                  access_key_secret=secret, region_id=region, language="en", output_format="json")
    if token:
        record["sts_token"] = token
    # Use a separate native CLI home per lab profile. The atomic writer creates the credential file with mode 0600.
    save(profile_home(profile) / ".aliyun/config.json", {"current": profile, "profiles": [record]})


def install_cli(download_dir):
    arch = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(platform.machine().lower())
    if platform.system() != "Linux" or not arch:
        raise ValueError("the CLI archive installer supports Linux x86_64 and ARM64")
    missing = [tool for tool in ("curl", "tar", "gzip") if not shutil.which(tool)]
    if missing:
        packages = " ".join(missing)
        raise ValueError(f"install the missing download tools with 'sudo apt install {packages}' "
                         f"or 'sudo yum install {packages}', then rerun init")
    if download_dir is None:
        download_dir = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "kytestore" / "aliyun"
    download_dir = download_dir.expanduser().resolve()
    download_dir.mkdir(parents=True, exist_ok=True)
    archive = download_dir / f"aliyun-cli-linux-latest-{arch}.tgz"
    bin_dir = Path.home() / ".local/bin"
    check = ["gzip", "-t", str(archive)]
    with archive.open("ab") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError(f"another installation is using {archive}") from None
        size = archive.stat().st_size
        if size and subprocess.run(check, stderr=subprocess.DEVNULL).returncode == 0:
            print(f"Using complete cached archive {archive}", flush=True)
        else:
            print(f"Downloading {archive.name} ({size:,} bytes already on disk). Rerun to resume.", flush=True)
            result = subprocess.run(["curl", "--disable", "--fail", "--location", "--show-error", "--progress-bar",
                                     "--connect-timeout", "10", "--speed-time", "30", "--speed-limit", "1",
                                     "--retry", "2", "--continue-at", "-", "--output", str(archive),
                                     f"https://aliyuncli.alicdn.com/{archive.name}"])
            if result.returncode:
                raise RuntimeError(f"curl exited with {result.returncode}. The download is at {archive}. "
                                   "Retry with the same download directory to resume, or a fresh one to start over.")
            if subprocess.run(check).returncode:
                raise ValueError(f"{archive} failed its gzip integrity check. Retry with a fresh --download-dir.")

        # Stage on the destination filesystem so a failed extraction or version check preserves the installed CLI.
        bin_dir.mkdir(parents=True, exist_ok=True)
        print(f"Extracting and checking the CLI for {bin_dir}", flush=True)
        with tempfile.TemporaryDirectory(dir=bin_dir) as staging:
            binary = Path(staging) / "aliyun"
            with binary.open("wb") as out:
                subprocess.run(["tar", "-xzOf", str(archive), "aliyun"], stdout=out, check=True)
            binary.chmod(0o755)
            subprocess.run([str(binary), "version"], check=True)
            binary.replace(bin_dir / "aliyun")
    print(f"Installed {bin_dir / 'aliyun'}")
    if str(bin_dir.resolve()) not in {os.path.realpath(p) for p in os.get_exec_path()}:
        print('Add the CLI to this shell with\n  export PATH="$HOME/.local/bin:$PATH"')
    return bin_dir / "aliyun"
