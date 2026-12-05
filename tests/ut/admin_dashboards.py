"""Evaluate the shipped Grafana expressions with deterministic Prometheus samples."""

import json
from pathlib import Path
import re
import subprocess


def expand(expr, **filters):
    expr = expr.replace("$__rate_interval", "2m")
    return re.sub(r"\$\{(node|disk|service|endpoint):regex\}", lambda m: filters.get(m[1], ".*"), expr)


def verify_queries(promtool, work):
    folder = Path(__file__).resolve().parents[2] / "adminserver" / "monitoring"
    panels = {}
    rules = []
    for name in ("cluster", "disks", "health", "control"):
        board = json.loads((folder / (name + ".json")).read_text())
        assert board["uid"] == "kytestore-" + name and "kytestore-ops" in board["tags"]
        for panel in board["panels"]:
            queries = [expand(q["expr"]) for q in panel["targets"]]
            panels[panel["title"]] = panel["targets"]
            for query in queries:
                assert "$" not in query, query
                rules.append({"record": f"kytestore_dashboard_test_{len(rules)}", "expr": query})
    rulefile = work / "dashboard-rules.json"
    rulefile.write_text(json.dumps({"groups": [{"name": "shipped-panels", "rules": rules}]}))
    subprocess.run([promtool, "check", "rules", rulefile], check=True)

    fixtures, checks = [], []

    def series(name, labels, values):
        fields = ",".join(f'{k}="{v}"' for k, v in labels.items())
        fixtures.append({"series": name + "{" + fields + "}", "values": values})

    def check(title, index, expected, **filters):
        expr = expand(panels[title][index]["expr"], **filters)
        samples = [{"labels": labels, "value": value} for labels, value in expected]
        checks.append({"expr": expr, "eval_time": "1m", "exp_samples": samples})

    def value(n):
        return [("{}", n)]

    # Seven measured disks span every boundary, a registered eighth has no capacity observation.
    tib = 2**40
    disks = [(1000, 500), (tib, 0), (4*tib, 4*tib), (8*tib, 4*tib), (5000, 4250), (1000, 950), (1000, 700)]
    for idx in range(8):
        labels = {"job": "kytestore-admin", "kyte_cluster": "7", "kyte_node": "n", "kyte_disk": str(idx)}
        series("kytestore_admin_disk_capacity_sampled", labels, f"{int(idx < 7)}+0x4")
        policy = dict(labels, policy="active" if idx in (0, 1, 2, 7) else "offline")
        series("kytestore_admin_disk_lease_live", policy, f"{int(idx < 7)}+0x4")
        if idx < 7:
            cap, used = disks[idx]
            series("kytestore_admin_disk_usable_bytes", labels, f"{cap}+0x4")
            series("kytestore_admin_disk_used_bytes", labels, f"{used}+0x4")
    for idx, count in enumerate([1, 2, 1, 1, 2]):
        check("Disk utilization distribution", idx, value(count))
    for idx, count in enumerate([4, 1, 1, 1]):
        check("Usable capacity distribution", idx, value(count))
    check("Capacity sample coverage", 0, value(87.5))
    check("Expired disk leases", 0, value(25))
    check("Weighted disk utilization", 0, value(100 * sum(u for _, u in disks) / sum(c for c, _ in disks)))
    check("Weighted disk utilization", 0, value(85), disk="4")
    check("Weighted disk utilization", 0, [], disk="7")
    check("Disk utilization distribution", 0, [], node="absent")
    check("Physical disk space", 1, value(0), disk="1")

    # Two active disks complete 15 and 135 calls per interval. All 15 on the first disk fail.
    for idx, step in enumerate((15, 135, 0)):
        labels = {"job": "kytestore", "kyte_role": "cs", "kyte_node": "n", "kyte_disk": str(idx)}
        series("kytestore_chunkserver_completed_total", dict(labels, operation="read"), f"0+{step}x4")
        errors = 15 if idx == 0 else 0
        series("kytestore_chunkserver_failed_total", dict(labels, operation="read"), f"0+{errors}x4")
        series("kytestore_chunkserver_errors_total", dict(labels, code="io_timeout"), f"0+{errors}x4")
    check("Read and append error rate", 0, [('{operation="read"}', 10)])
    check("Read and append error rate", 0, [], disk="2")
    check("Active disks returning I/O errors", 0, value(50))
    check("Highest per-disk I/O error rate", 0, [('{kyte_disk="0",kyte_node="n"}', 100)])
    admin = {"job": "kytestore-admin", "kyte_cluster": "7"}
    series("kytestore_admin_inventory_live", admin, "1+0x4")
    series("kytestore_admin_disk_observed_live_seconds_total", dict(admin, kyte_node="n", kyte_disk="0"), "0+15x4")
    series("kytestore_admin_disk_lease_losses_total", dict(admin, kyte_node="n", kyte_disk="0"), "0 0 0 1 1")
    check("Lease losses per 100 observed disk-hours", 0, value(6000))

    spec = work / "dashboard-values.json"
    spec.write_text(json.dumps({"tests": [{"interval": "15s", "input_series": fixtures, "promql_expr_test": checks}]}))
    subprocess.run([promtool, "test", "rules", spec], check=True)
