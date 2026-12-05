#!/usr/bin/env python3
"""Clean-profile full production coverage; fails below 90% line coverage."""
import argparse
import fcntl
import hashlib
import json
import re
from pathlib import Path
import subprocess
import sys

p = argparse.ArgumentParser(description=__doc__)
p.add_argument("--build-dir", type=Path, required=True)
p.add_argument("--output", type=Path, required=True)
p.add_argument("--gcovr", default="gcovr")
a = p.parse_args()
root = Path(__file__).resolve().parents[2]
build = a.build_dir.resolve(strict=True)
cache = (build / "CMakeCache.txt").read_text()
for flag in ("KYTE_ENABLE_COVERAGE", "KYTE_ENABLE_PHOTON", "KYTE_ENABLE_SPDK", "KYTE_ENABLE_FAULT_INJECTION"):
    if f"{flag}:BOOL=ON" not in cache:
        p.error(f"full coverage gate requires {flag}=ON")
if "KYTE_TEST_BASIC_ONLY:BOOL=ON" in cache:
    p.error("the full local gate requires the complete unit suite")
if "CMAKE_BUILD_TYPE:STRING=Debug" not in cache:
    p.error("coverage gate requires Debug to retain error paths")
lock = (build / "coverage.lock").open("w")
fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
a.output.mkdir(parents=True, exist_ok=False)
output = a.output.resolve()
# gcovr also reads zero-hit .gcno files from other targets. Rebuild all targets so
# shared inline functions never mix current source locations with stale notes.
subprocess.run(["cmake", "--build", str(build), "-j4"], check=True)
for data in build.rglob("*.gcda"):
    data.unlink()
with (output / "ut.log").open("w") as log:
    test = ["ctest", "--test-dir", str(build), "--output-on-failure", "--no-tests=error"]
    if "KYTE_TEST_POSTGRES_INTEGRATION:BOOL=ON" in cache:
        test = [sys.executable, str(root / "tests/ut/with_postgres.py"), *test]
    result = subprocess.run(test, stdout=log, stderr=subprocess.STDOUT)
command = [a.gcovr, "--root", str(root), "--filter", str(root / "src") + "/",
           "--filter", str(root / "include") + "/", "--filter", str(root / "tools") + "/",
           "--exclude", str(root / "tools/bench_tool") + "/",
           "--html-details", str(output / "index.html"), "--json", str(output / "coverage.json"),
           "--json-summary", str(output / "summary.json"), "--txt", str(output / "coverage.txt"),
           "--fail-under-line", "90", str(build)]
compiler_info = next((build / "CMakeFiles").glob("*/CMakeCXXCompiler.cmake"))
compiler_path = re.search(r'^set\(CMAKE_CXX_COMPILER "([^"]+)"\)', compiler_info.read_text(), re.M)[1]
compiler = subprocess.check_output([compiler_path, "--version"], text=True).splitlines()[0]
if match := re.search(r"clang version (\d+)", compiler):
    command[1:1] = ["--gcov-executable", f"llvm-cov-{match[1]} gcov"]
coverage = subprocess.run(command, cwd=root)
manifest = {"scope": "compiled production src/, include/, tools/; benchmark drivers, third-party and tests excluded",
            "line_gate": 90, "ut_exit": result.returncode, "coverage_exit": coverage.returncode,
            "compiler": compiler,
            "gcovr": subprocess.check_output([a.gcovr, "--version"], text=True).splitlines()[0],
            "head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip(),
            "binary_sha256": hashlib.sha256((build / "kytestore_ut").read_bytes()).hexdigest(),
            "command": command, "clean_profiles": True, "chaos_included": False}
(output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
print((output / "coverage.txt").read_text() if (output / "coverage.txt").exists() else "coverage report failed")
raise SystemExit(result.returncode or coverage.returncode)
