"""Exercise the MS benchmark entry point, name conflict accounting and opt-in stage timings."""
import csv
from pathlib import Path
import subprocess
import sys
import tempfile

DRIVER = Path(__file__).resolve().parents[2] / "tools/bench_tool/run.py"


def rows(path):
    with path.open(newline="") as source:
        return list(csv.DictReader(source))


def run(build, output, mode, count, stages):
    args = [sys.executable, DRIVER, "metaserver", "--build-dir", build, "--output", output, "--workload", mode,
            "--threads", "2", "--iterations", str(count), "--warmup", "0", "--trials", "1"]
    if stages:
        args.append("--stage-profile")
    try:
        subprocess.run(args, check=True, timeout=90)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        for log in output.glob("*.log"):
            print(log.read_text()[-4000:], file=sys.stderr)
        raise
    result, = rows(output / "results.csv")
    assert int(result["count"]) == count and int(result["trial"]) == 1, result
    if mode == "create_contended":
        assert (int(result["created"]), int(result["already_exists"])) == (2, 6), result
    profiles = list(output.glob("*-stages.csv"))
    if not stages:
        assert not profiles, profiles
        return
    profile, = profiles
    assert profile.name == "trial-1-stages.csv", profile
    actual = rows(profile)
    assert {r["stage"] for r in actual} == stages, actual
    for row in actual:
        assert int(row["attempts"]) >= count and int(row["service_us"]) >= int(row["p99_us"]), row
        assert 0 <= int(row["p50_us"]) <= int(row["p99_us"]), row


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as root:
        for mode, count, stages in [("create", 4, set()), ("create_contended", 8, {"create"}),
                                    ("delete", 4, {"delete"}), ("prepare_group", 4, {"prepare_group"}),
                                    ("commit_group", 4, {"commit_group"}), ("open_write", 4, {"open_write"}),
                                    ("close", 4, {"close"}), ("work", 4, {"claim", "report"})]:
            run(Path(sys.argv[1]), Path(root) / mode, mode, count, stages)
