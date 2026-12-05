"""Report overall production line coverage and gate executable lines changed since BASE."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess


def production(path):
    return (path.parts[:1] in (("src",), ("include",), ("tools",)) and path.parts[:2] != ("tools", "bench_tool")
            and path.suffix in {".c", ".cc", ".cpp", ".cxx", ".h", ".hh", ".hpp", ".hxx", ".inc", ".inl"})


def read_coverage(root, trace):
    files = {}
    lines = None
    for record in trace:
        if record.startswith("SF:"):
            path = (root / record[3:].rstrip("\n")).resolve()
            name = path.relative_to(root) if path.is_relative_to(root) else None
            lines = files.setdefault(name, {}) if name and production(name) else None
        elif record.startswith("DA:") and lines is not None:
            number, count, *_ = record[3:].split(",")
            number = int(number)
            lines[number] = max(lines.get(number, 0), int(count))
        elif record.startswith("end_of_record"):
            lines = None
    if not any(files.values()):
        raise ValueError("No executable production lines in the coverage trace")
    return files


def git(root, *args):
    return subprocess.check_output(["git", "-C", root, *args])


def changed_lines(root, base, head):
    # Keep both sides of renames. Moving an unchanged file contributes no new lines.
    fields = iter(git(root, "diff", "--find-renames", "--name-status", "-z", "--diff-filter=AMRT", base, head).split(b"\0"))
    for status in fields:
        if not status:
            break
        old = os.fsdecode(next(fields))
        new = os.fsdecode(next(fields)) if status.startswith(b"R") else old
        path = Path(new)
        if not production(path) or status == b"R100":
            continue
        if status == b"A":
            data = git(root, "show", f"{head}:{new}")
            yield path, set(range(1, len(data.splitlines()) + 1))
            continue
        diff = git(root, "diff", "--no-ext-diff", "--no-textconv", "-U0", f"{base}:{old}", f"{head}:{new}")
        numbers = set()
        for first, size in re.findall(rb"^@@ -[0-9,]+ \+(\d+)(?:,(\d+))? @@", diff, re.M):
            numbers.update(range(int(first), int(first) + int(size or 1)))
        if numbers:
            yield path, numbers


def ratio(hits, total):
    return f"{hits}/{total} ({100 * hits / total:.2f}%)" if total else "N/A (0 executable lines)"


def compiled_headers(root, build):
    # A compiled declaration-only header has no executable lines. Its dependency record
    # distinguishes it from a changed header that no target has even compiled.
    deps = subprocess.check_output(["ninja", "-C", build, "-t", "deps"], text=True)
    headers = set()
    for line in deps.splitlines():
        if line.startswith("    "):
            path = (build / line.strip()).resolve()
            if path.is_relative_to(root) and path.suffix in {".h", ".hh", ".hpp", ".hxx", ".inc", ".inl"}:
                headers.add(path.relative_to(root))
    return headers


def report(files, changes, base, head, headers):
    hits = sum(count > 0 for lines in files.values() for count in lines.values())
    total = sum(len(lines) for lines in files.values())
    changed_hits = changed_total = 0
    missing = []
    uncovered = []
    for path, numbers in changes:
        # An absent implementation could be a missing target or a disabled backend.
        # Headers containing declarations alone legitimately have no coverage mapping.
        if path not in files and path not in headers:
            missing.append(path)
            continue
        lines = files.get(path, {})
        executable = numbers.intersection(lines)
        missed = sorted(line for line in executable if not lines[line])
        changed_hits += len(executable) - len(missed)
        changed_total += len(executable)
        if missed:
            uncovered.append(f"- `{path}` lines " + ", ".join(map(str, missed)))
    passed = not missing and changed_hits * 100 >= changed_total * 90
    result = ["## Production C/C++ line coverage", "", "| Measure | Covered / executable |",
              "|---|---:|", f"| Changed lines (minimum 90%) | {ratio(changed_hits, changed_total)} |",
              f"| Overall (basic and mock UT) | {ratio(hits, total)} |", "",
              f"Comparison `{base[:12]}..{head[:12]}`", ""]
    if missing:
        result += ["Missing build or coverage mapping for changed production files", "", *(f"- `{p}`" for p in missing), ""]
    if uncovered:
        result += ["Uncovered changed lines", "", *uncovered, ""]
    measurement = {"base": base, "head": head, "passed": passed,
                   "changed": {"covered": changed_hits, "executable": changed_total, "threshold": 90},
                   "overall": {"covered": hits, "executable": total, "percentage": f"{100 * hits / total:.2f}%"}}
    return measurement, "\n".join(result) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base")
    parser.add_argument("trace", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--build-dir", required=True, type=Path)
    args = parser.parse_args()
    root = Path(os.fsdecode(git(".", "rev-parse", "--show-toplevel").strip()))
    base = git(root, "rev-parse", "--verify", args.base).decode().strip()
    head = git(root, "rev-parse", "HEAD").decode().strip()
    with args.trace.open() as trace:
        files = read_coverage(root, trace)
    changes = dict(changed_lines(root, base, head))
    headers = compiled_headers(root, args.build_dir.resolve()) if changes.keys() - files.keys() else set()
    measurement, summary = report(files, changes.items(), base, head, headers)
    args.output.write_text(summary)
    args.output.with_suffix(".json").write_text(json.dumps(measurement, indent=2) + "\n")
    print(summary)
    return 0 if measurement["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
