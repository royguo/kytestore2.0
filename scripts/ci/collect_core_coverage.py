"""Run gcovr on core C/C++ objects from an instrumented build."""
import argparse
import os
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[2]
CORE_FILE = re.compile(r"^(src|include)/.*[.](c|cc|cpp|cxx|h|hh|hpp|hxx|inc|inl)$")


def gcovr_command(executable, build, options):
    build = build.resolve()
    # Workload probes recompile SDK sources with different feature flags. Their
    # .gcno files describe different functions even when their .gcda files are absent.
    excluded_objects = re.escape(build.as_posix()) + r"/(tools|tests/chaos)$"
    # A header line shared by several template instantiations has one source location.
    return [executable, "--root", str(ROOT), "--filter", CORE_FILE.pattern, "--merge-lines",
            "--gcov-exclude-directory", excluded_objects, *options, str(build)]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gcovr")
    parser.add_argument("build", type=Path)
    parser.add_argument("options", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = gcovr_command(args.gcovr, args.build, args.options)
    os.chdir(ROOT)
    os.execvp(command[0], command)
