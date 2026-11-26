"""Check the formatting and column limit of the project's tracked sources."""

import os
from pathlib import Path
import re
import subprocess
import sys


def main():
    patterns = ("*.h", "*.hh", "*.hpp", "*.c", "*.cc", "*.cpp", "*.cxx", "*.inc", "*.proto")
    paths = subprocess.check_output(["git", "ls-files", "-z", "--", *patterns]).split(b"\0")
    files = [Path(os.fsdecode(path)) for path in paths if path]
    style = Path(".clang-format").read_text()
    limit = int(re.search(r"^ColumnLimit:\s*(\d+)$", style, re.MULTILINE)[1])
    result = subprocess.run(["clang-format-16", "--dry-run", "--Werror", *files])
    failed = result.returncode != 0
    # The formatter preserves some indivisible tokens even when they exceed ColumnLimit.
    for path in files:
        for number, line in enumerate(path.read_text().splitlines(), 1):
            if len(line.expandtabs()) > limit:
                print(f"{path}:{number}: exceeds {limit} columns", file=sys.stderr)
                failed = True
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
