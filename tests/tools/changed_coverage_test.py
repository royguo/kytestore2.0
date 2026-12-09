"""Verify the changed-line coverage gate against real Git renames, additions and edits."""
from io import StringIO
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts/ci"))
import changed_coverage as coverage
from collect_core_coverage import gcovr_command


class ChangedCoverage(unittest.TestCase):
    def test_readme_badge_keeps_the_last_measurement(self):
        publisher = Path(__file__).resolve().parents[2] / "scripts/ci/publish-coverage-badge.sh"
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            remote = Path(tmp) / "remote"
            subprocess.run(["git", "init", "--bare", "-q", str(remote)], check=True)
            subprocess.run(["git", "init", "-qb", "main", str(work)], check=True)

            def git(*args):
                return subprocess.check_output(["git", *args], cwd=work, text=True).strip()

            def main_commit():
                git("-c", "user.name=Test", "-c", "user.email=test@example.org", "commit", "-q", "--allow-empty", "-m", "source")
                git("push", "-q", "origin", "main")
                return git("rev-parse", "HEAD")

            def publish(sha, percentage):
                return subprocess.run(["bash", publisher, "main", sha, percentage], cwd=work, capture_output=True).returncode

            badge = "refs/heads/coverage-badges"
            git("remote", "add", "origin", str(remote))
            first = main_commit()
            self.assertEqual(publish(first, "0.00%"), 0)
            previous = git("--git-dir", str(remote), "rev-parse", badge)
            second = main_commit()
            self.assertEqual(publish(first, "98.00%"), 0)
            self.assertNotEqual(publish(second, "100.01%"), 0)
            self.assertEqual(git("--git-dir", str(remote), "rev-parse", badge), previous)
            self.assertEqual(publish(second, "100.00%"), 0)
            self.assertEqual(git("--git-dir", str(remote), "rev-parse", badge + "^"), previous)
            current = git("--git-dir", str(remote), "rev-parse", badge)
            self.assertEqual(publish(second, "100.00%"), 0)
            self.assertEqual(git("--git-dir", str(remote), "rev-parse", badge), current)
            self.assertEqual(git("--git-dir", str(remote), "rev-parse", "main"), second)
            self.assertEqual(git("--git-dir", str(remote), "ls-tree", "--name-only", badge), "core-line-coverage.svg")
            svg = ET.fromstring(git("--git-dir", str(remote), "show", badge + ":core-line-coverage.svg"))
            self.assertEqual(svg.find("{*}title").text, "Core line coverage: 100.00%")
            self.assertIn(second, svg.find("{*}desc").text)

    def test_raw_objects_exclude_separate_workload_builds(self):
        build = Path("/tmp/build.v2[coverage]")
        args = gcovr_command("gcovr", build, [])
        self.assertIn("--merge-lines", args)
        excluded = re.compile(args[args.index("--gcov-exclude-directory") + 1])
        for directory in ("tools", "tests/chaos"):
            self.assertIsNotNone(excluded.match(str(build / directory)))
        for directory in ("CMakeFiles", "tests/ut", "tests/chaos_model", "src/tools"):
            self.assertIsNone(excluded.match(str(build / directory)))

    def test_threshold_empty_and_missing_inputs(self):
        src = Path("src/f.cc")
        numbers = set(range(1, 11))
        lines = {src: {n: int(n != 10) for n in numbers}}
        check = lambda changes: coverage.report(lines, changes, "base", "head", {Path("include/api.h")})
        measurement, summary = check([(src, numbers)])
        self.assertTrue(measurement["passed"])
        self.assertIn("9/10 (90.00%)", summary)
        self.assertEqual(measurement["overall"]["percentage"], "90.00%")
        lines[src][9] = 0
        self.assertFalse(check([(src, numbers)])[0]["passed"])
        self.assertFalse(check([(Path("src/missing.cc"), {1})])[0]["passed"])
        self.assertFalse(check([(Path("include/unused.h"), {1})])[0]["passed"])
        measurement, summary = check([(Path("include/api.h"), {1})])
        self.assertTrue(measurement["passed"])
        self.assertIn("N/A (0 executable lines)", summary)
        self.assertIn("8/10 (80.00%)", summary)
        with self.assertRaises(ValueError):
            coverage.read_coverage(Path.cwd(), StringIO(""))

    def test_changed_lines_and_scope(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            def git(*args):
                return subprocess.check_output(["git", "-C", root, *args], text=True).strip()
            def commit():
                git("add", "-A")
                git("-c", "user.name=Coverage", "-c", "user.email=coverage@example.org", "commit", "-qm", "fixture")
                return git("rev-parse", "HEAD")
            git("init", "-q")
            (root / "src").mkdir()
            src = root / "src/original file.cc"
            keep = root / "src/pure.cc"
            keep.write_text("int keep();\n")
            src.write_text("".join(f"int f{i}();\n" for i in range(15)))
            (root / "tools").mkdir()
            (root / "tools/import.cc").write_text("int imported() { return 42; }\n")
            (root / "src/export.cc").write_text("int exported() { return 7; }\n")
            base = commit()
            excluded = ["tools/bench_tool/bench.cc", "tools/fio_tool/engine.c", "tools/chunk_tool/cli.cc",
                        "deploy/aliyun/lab.cc", "scripts/ops.cc", "src/client/probe.py", "tests/ut/unit.cc"]
            for name in excluded:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("int probe() { return 0; }\n")
            tools_only = commit()
            self.assertEqual(dict(coverage.changed_lines(root, base, tools_only)), {})
            dest = root / "src/moved file.cc"
            src.rename(dest)
            dest.write_text(dest.read_text().replace("f8()", "changed()"))
            keep.rename(root / "src/pure rename.cc")
            (root / "src/new.c").write_text("int added() {\n    return 1;\n}\n")
            (root / "tools/import.cc").rename(root / "src/import.cc")
            (root / "src/export.cc").rename(root / "tools/export.cc")
            head = commit()
            changes = dict(coverage.changed_lines(root, base, head))
            self.assertEqual(changes, {Path("src/moved file.cc"): {9}, Path("src/new.c"): {1, 2, 3},
                                       Path("src/import.cc"): {1}})
            trace = StringIO(f"SF:{dest}\nDA:9,0\nend_of_record\nSF:src/new.c\nDA:2,3\nend_of_record\n"
                             "SF:include/api.hpp\nDA:7,0\nend_of_record\n"
                             "SF:src/import.cc\nDA:1,0\nend_of_record\nSF:include/api.hpp\nDA:7,5\nend_of_record\n" +
                             "".join(f"SF:{name}\nDA:1,99\nDA:2,0\nend_of_record\n" for name in excluded))
            lines = coverage.read_coverage(root, trace)
            measurement, summary = coverage.report(lines, changes.items(), base, head, set())
            self.assertFalse(measurement["passed"])
            self.assertEqual(measurement["overall"], {"covered": 2, "executable": 4, "percentage": "50.00%"})
            self.assertIn("1/3 (33.33%)", summary)
            self.assertIn("moved file.cc` lines 9", summary)


if __name__ == "__main__":
    unittest.main()
