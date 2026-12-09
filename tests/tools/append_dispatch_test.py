"""Exercise attribution and completeness checks for native SDK fragment captures."""
import csv
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools/bench_tool"))
from analyze_append_dispatch import analyze


class AppendDispatchTest(unittest.TestCase):
    # One in-flight peer holds the disk from t=0 to 30. The request enters at 20,
    # waits for a global permit from 32 to 36, and is assigned its own lane at 40.
    events = [
        (0, "selected", 0, 0, 99, 1, 1, 0),
        (10, "encode", 42, 0, 0, 0, 0, 0), (11, "fanout", 42, 0, 0, 0, 0, 0),
        (12, "issue", 101, 0, 42, 0, 0, 131072), (20, "queued", 101, 0, 99, 1, 1, 1),
        (30, "released", 0, 0, 99, 0, 0, 1), (32, "permit_in", 0, 0, 99, 0, 1, 1),
        (36, "permit_out", 0, 0, 99, 0, 1, 1), (40, "selected", 101, 0, 99, 1, 1, 0),
        (44, "sending", 101, 0, 0, 0, 0, 0), (46, "sent", 101, 0, 0, 0, 0, 0),
        (65, "header", 101, 0, 0, 0, 0, 0), (67, "released", 0, 0, 99, 0, 0, 0),
        (70, "returned", 101, 0, 0, 0, 0, 0), (75, "joined", 42, 0, 0, 1, 0, 0),
    ]

    def summary(self, events):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "capture.csv"
            with p.open("w", newline="") as f:
                writer = csv.writer(f)
                writer.writerow("time_ns stage id offset a b c d".split())
                writer.writerows(reversed(events))
            return analyze(p, 1, 1, 1, 1, 0)

    def test_distinguishes_disk_and_global_wait(self):
        s = self.summary(self.events)
        self.assertEqual((s["groups"], s["fragments"], s["issued_bytes"]), (1, 1, 131072))
        self.assertEqual(s["warm_append_peak_permits"], 1)
        t = s["totals_ns"]
        self.assertEqual((t["queue_ns"], t["disk_full_ns"], t["global_at_limit_ns"]), (20, 10, 4))
        self.assertEqual(t["critical_sent_header"], 19)

    def test_incomplete_reordered_and_duplicate_receipts_rejected(self):
        for rows in ([e for e in self.events if e[1] != "header"], self.events + [self.events[-1]],
                     [(45, *e[1:]) if e[1] == "header" else e for e in self.events],
                     [(t, s, i, o, 5, b, c, d) if s == "returned" else (t, s, i, o, a, b, c, d)
                      for t, s, i, o, a, b, c, d in self.events]):
            with self.subTest(events=rows), self.assertRaises(ValueError):
                self.summary(rows)


if __name__ == "__main__":
    unittest.main()
