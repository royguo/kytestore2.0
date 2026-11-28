"""Exercise MS receipts and rollback against real MySQL. Daemon-wide faults require an owned instance."""
import argparse
from pathlib import Path
import select
import subprocess
import sys
import tempfile

from mysql_fixture import private_database, sql

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "chaos"))
from managed_mysql import ManagedMysql
from mysql_gate import MysqlGate


def exercise(binary, env, owned=None):
    def run(mode, environment=env):
        with tempfile.TemporaryDirectory(prefix="kyte-ms-host-") as host_dir:
            result = subprocess.run([binary, "--case", "mysql_ms_driver", mode], env=environment,
                                    cwd=host_dir, capture_output=True, text=True, timeout=90)
        if result.returncode:
            raise AssertionError(f"{mode} exited {result.returncode}\n{result.stdout}\n{result.stderr}")
        return result.stderr

    def paused(mode, stage, environment, inject):
        with subprocess.Popen([binary, "--case", "mysql_ms_driver", mode], env=environment, text=True,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
            try:
                assert select.select([proc.stdout], [], [], 60)[0], stage
                line = proc.stdout.readline().strip()
                assert line == stage, (stage, line, proc.stderr.read() if proc.poll() is not None else "")
                inject()
                stdout, stderr = proc.communicate("continue\n", timeout=60)
                assert proc.returncode == 0, (stage, proc.returncode, stdout, stderr)
                return stderr
            finally:
                if proc.poll() is None:
                    proc.kill()

    def receipt_rows():
        # The daemon's default isolation is deliberately weak in the managed test.
        return sql(env, "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED; "
                        "SELECT COUNT(*) FROM ms_records WHERE namespace_id=70 AND LEFT(record_key,1)=X'09' "
                        "AND SUBSTRING(record_key,10,8)=UNHEX(LPAD(HEX(940),16,'0'))")

    run("schema")
    run("schema")  # Provisioning is idempotent.
    run("allocator_domains")
    run("contracts")
    run("gc")
    current = int(sql(env, "SELECT version FROM kyte_schema_versions WHERE component='metaserver'"))
    sql(env, f"UPDATE kyte_schema_versions SET version={current - 1} WHERE component='metaserver'")
    try:
        run("schema_reject")
        assert sql(env, "SELECT version FROM kyte_schema_versions WHERE component='metaserver'") == str(current - 1)
    finally:
        sql(env, f"UPDATE kyte_schema_versions SET version={current} WHERE component='metaserver'")
    # Installing into a populated catalog with a missing version marker must preserve outstanding grants.
    sql(env, "DELETE FROM kyte_schema_versions WHERE component='metaserver'")
    try:
        run("schema_reject")
        assert not sql(env, "SELECT version FROM kyte_schema_versions WHERE component='metaserver'")
    finally:
        sql(env, f"INSERT INTO kyte_schema_versions(component,version) VALUES('metaserver',{current})")
    run("discovery")
    assert receipt_rows() == "0"
    with MysqlGate(env) as gate:
        gate.set_online(True)
        relay = dict(env, KYTE_MYSQL_HOST="127.0.0.1", KYTE_MYSQL_PORT=str(gate.server_address[1]))

        for mode in ("reserve_blob_commit", "reserve_chunk_commit"):
            paused(mode, "COMMIT", relay, gate.drop_reply.set)
            assert gate.dropped.is_set()
            gate.dropped.clear()

        def lose_reply():
            assert receipt_rows() == "0"
            gate.drop_reply.set()

        log = paused("commit", "COMMIT", relay, lose_reply)
        assert gate.dropped.is_set() and "stage=commit" in log and "outcome_unknown" in log, log
        assert receipt_rows() == "1"
        run("verify")
        gate.dropped.clear()
        log = paused("uaw_commit", "COMMIT", relay, gate.drop_reply.set)
        assert gate.dropped.is_set() and "outcome_unknown" in log, log
        paused("partial", "PARTIAL", relay, lambda: gate.set_online(False))
        log = paused("outage", "RESTORE", relay, lambda: gate.set_online(True))
        # 160 failures on one pool should produce at most a few diagnostic lines per interval.
        assert "stage=connect" in log and "mysql_errno=" in log, log
        assert "event=success_after_failure stage=connect" in log, log
        outage_lines = len(log.splitlines())
        assert 1 <= outage_lines <= 5, log
        run("verify", relay)
    if owned:
        sql(env, "SET GLOBAL sql_mode=''")
        subprocess.run([binary, "--case", "mysql_metastore_driver"], env=env, check=True, timeout=30)
        sql(env, "SET GLOBAL innodb_lock_wait_timeout=1")
        run("lockwait")
        sql(env, "SET GLOBAL super_read_only=ON")
        try:
            log = run("readonly")
            assert "stage=authority" in log and len(log.splitlines()) <= 5, log
        finally:
            sql(env, "SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF")
        sql(env, "SET GLOBAL innodb_flush_log_at_trx_commit=2")
        try:
            run("unsafe")
        finally:
            sql(env, "SET GLOBAL innodb_flush_log_at_trx_commit=1")
        sql(env, "SET GLOBAL sync_binlog=0")
        try:
            run("unsafe")
        finally:
            sql(env, "SET GLOBAL sync_binlog=1")
        paused("partial", "PARTIAL", env, owned.crash)
        owned.start()
        run("verify")
    # The existing successful receipt and the business record survive both service and daemon restarts.
    # The verified second range must survive reconnection and, in the managed case, a mysqld crash.
    assert sql(env, "SELECT id_kind,reserved_through FROM ms_id_allocator WHERE namespace_id=110 "
                    "ORDER BY id_kind").split() == ["0", "34", "1", "34"]
    assert receipt_rows() == "1"
    assert sql(env, "SELECT COUNT(*) FROM ms_records WHERE namespace_id=70 AND "
                    "LEFT(record_key,1)=X'03' AND SUBSTRING(record_key,18)='unavailable'") == "0"
    sql(env, "RENAME TABLE ms_records TO ms_records_held")
    try:
        assert "reason=sql_table_missing" in run("missing")
    finally:
        sql(env, "RENAME TABLE ms_records_held TO ms_records")
    active_version = int(sql(env, "SELECT version FROM kyte_schema_versions WHERE component='metaserver'"))
    sql(env, f"UPDATE kyte_schema_versions SET version={active_version + 1} WHERE component='metaserver'")
    try:
        run("missing")
    finally:
        sql(env, f"UPDATE kyte_schema_versions SET version={active_version} WHERE component='metaserver'")
    run("verify")
    sql(env, "DELETE FROM ms_records WHERE namespace_id=70 AND LEFT(record_key,1)=X'04' "
             "AND SUBSTRING(record_key,18)='owned'")
    run("missing_alias")
    # Transplanting an otherwise valid row for a different name must fail its identity-bound checksum.
    sql(env, "UPDATE ms_records a JOIN ms_records b ON b.namespace_id=a.namespace_id "
             "AND LEFT(b.record_key,1)=X'03' AND SUBSTRING(b.record_key,18)='owned' SET a.body=b.body "
             "WHERE a.namespace_id=70 AND LEFT(a.record_key,1)=X'03' AND SUBSTRING(a.record_key,18)='receipt'")
    run("corrupt")
    print("MySQL MS passed contracts, concurrent claims, lost COMMIT reply, partial rollback, outage, "
          "rate-limited logging, schema loss and record corruption"
          + (", lock timeout, read-only primary, unsafe durability and mysqld crash recovery" if owned else "")
          + f". 160 rejected requests and recovery produced {outage_lines} log lines.", flush=True)


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("ut", type=Path)
    args.add_argument("--managed-mysqld", type=Path)
    config = args.parse_args()
    binary = str(config.ut.resolve(strict=True))
    if config.managed_mysqld:
        with tempfile.TemporaryDirectory(prefix="kyte-ms-test-") as directory:
            with ManagedMysql(config.managed_mysqld, Path(directory) / "mysqld.log") as owned:
                with private_database(owned.env) as env:
                    exercise(binary, env, owned)
    else:
        with private_database() as env:
            exercise(binary, env)


if __name__ == "__main__":
    main()
