"""Check SDK and service pairing when comparing catalog wire revisions."""
from contextlib import nullcontext
import csv
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools/bench_tool"))
import metaserver_create_postgres as bench


class RevisionComparison(unittest.TestCase):
    def test_warmup_and_measurement_use_each_revisions_sdk(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            cases = SimpleNamespace(baseline=root / "old", candidate=root / "new", output=root / "results.csv",
                                    rounds=2, callers=[1], calls=10, occupied_pct=[20])

            def cluster(build, *args, **kwargs):
                return Mock(address=build.name, env={})

            def answer(command, **kwargs):
                driver, address, *_ = command
                self.assertEqual(driver, root / address / "metaserver_create_rpc_bench")
                return "8,2,1000,100,200,250" if address == "old" else "8,2,1000,100,200,250,800.00,2"

            with patch.object(bench, "Cluster", side_effect=cluster), \
                 patch.object(bench.postgres_fixture, "private_database", side_effect=lambda: nullcontext({})), \
                 patch.object(bench.subprocess, "check_output", side_effect=answer) as sdk:
                bench.run(cases)
            self.assertEqual(sdk.call_count, 8)
            with cases.output.open() as result:
                rows = list(csv.DictReader(result))
                self.assertTrue(all(float(row["successful_creates_per_s"]) == 800 for row in rows))
                self.assertEqual([r["transient_lookups"] for r in rows], ["", "2", "2", ""])
                self.assertEqual([r["arm"] for r in rows],
                                 ["baseline", "candidate", "candidate", "baseline"])


if __name__ == "__main__":
    unittest.main()
