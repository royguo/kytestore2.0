"""Run schema-11 access plans and a candidate receipt PK in a disposable private MySQL schema."""
import argparse
import csv
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests/ut"))
from mysql_fixture import private_database, sql


def word(expr):
    return f"UNHEX(LPAD(HEX({expr}),16,'0'))"


def key(family, owner=0, index=0, suffix="''"):
    return f"CONCAT(UNHEX('{family:02x}'),{word(owner)},{word(index)},{suffix})"


def run(env, ut, out):
    subprocess.run([ut, "--case", "mysql_ms_driver", "schema"], env=env, check=True)
    sql(env, "CREATE TABLE nums (n BIGINT UNSIGNED PRIMARY KEY); "
             "INSERT INTO nums WITH RECURSIVE r(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM r WHERE n<999) "
             "SELECT n FROM r")
    sql(env, "CREATE TABLE receipt_current LIKE ms_records")
    sql(env, "CREATE TABLE receipt_split (namespace_id BIGINT UNSIGNED NOT NULL,scope BIGINT UNSIGNED NOT NULL,"
             "op_id BINARY(16) NOT NULL,body MEDIUMBLOB NOT NULL,PRIMARY KEY(namespace_id,scope,op_id)) ENGINE=InnoDB")
    version, page = sql(env, "SELECT VERSION(),@@innodb_page_size").split()
    writer = csv.writer(out)
    writer.writerow(["mysql", "page_bytes", "unrelated_group_rows", "case", "measurement", "value", "access"])
    for scale in (65536, 1048576):
        start = 0 if scale == 65536 else 65536
        # Group bodies are synthetic. The queries exercise the physical B-tree; no service opens these fixtures.
        for base in range(start, scale, 16384):
            numbers = f"(SELECT {base}+a.n*1000+b.n i FROM nums a JOIN nums b WHERE a.n*1000+b.n<{min(scale-base,16384)} AND a.n<17) q"
            sql(env, f"INSERT INTO ms_records SELECT 70,{key(6,'i+1')},REPEAT('g',128) FROM {numbers}")
        if not start:
            for family, owner, idx, suffix in [(7, 3000, "n*67108864", "''"), (3, 0, 0, "CONCAT('path/',n)"),
                                               (16, 1000, "n+1", "X'02'"), (17, 3000, 4500, word("n+1")),
                                               (11, 1000, "n+1", "''")]:
                sql(env, f"INSERT INTO ms_records SELECT 70,{key(family,owner,idx,suffix)},REPEAT('a',14) FROM nums")
        sql(env, "ANALYZE TABLE ms_records")
        name_key = key(3, suffix="'path/512'")
        queries = {
            "group_point": ("body", f"record_key={key(6,60000)}", "", 1),
            "name_point": ("body", f"record_key={name_key}", "", 1),
            "mapping_predecessor": ("body", f"record_key BETWEEN {key(7,3000)} AND {key(7,3000,123*67108864)}",
                                    "ORDER BY record_key DESC LIMIT 1", 1),
            "mapping_page": ("body", f"record_key BETWEEN {key(7,3000)} AND {key(7,3000,999*67108864)}",
                             "ORDER BY record_key LIMIT 64", 64),
            "gc_due": ("record_key", f"record_key BETWEEN {key(16)} AND {key(16,1001)}", "ORDER BY record_key LIMIT 32", 32),
            "ready": ("body", f"record_key BETWEEN {key(11)} AND {key(11,1001)}", "ORDER BY record_key LIMIT 16", 16),
            "member_page": ("body", f"record_key BETWEEN {key(17,3000,4500,word(1))} AND {key(17,3000,4500,word(900))}",
                            "ORDER BY record_key LIMIT 8", 8),
        }
        for name, (projection, predicate, order, expected) in queries.items():
            text = sql(env, f"EXPLAIN ANALYZE SELECT {projection} FROM ms_records WHERE namespace_id=70 AND {predicate} {order}")
            actual = re.findall(r"actual time=[^)]*?rows=(\d+) loops=(\d+)\)", text)
            if not actual or int(actual[0][0]) != expected or (not re.search(r"PRIMARY|before execution|constant row", text, re.I)):
                raise AssertionError(text)
            access = "range" if "range scan" in text else "point"
            if "covering" in text.lower():
                access += "_covering"
            writer.writerow([version, page, scale, name, "iterator_rows", actual[-1][0], access])
        out.flush()

    # Same random 128-bit IDs, scopes, payloads and insertion order in both physical layouts.
    for base in range(0, 131072, 8192):
        sample = (f"(SELECT a.n*1000+b.n+{base} i,UNHEX(MD5(a.n*1000+b.n+{base})) id FROM nums a JOIN nums b "
                  "WHERE a.n<9 AND a.n*1000+b.n<8192) q")
        scope = "IF(MOD(i,3)=0,0,MOD(i,1024)+1)"
        packed = f"CONCAT(X'09',{word(scope)},LEFT(id,8),CAST(CONV(HEX(RIGHT(id,8)),16,10) AS BINARY))"
        sql(env, f"INSERT INTO receipt_current SELECT 70,{packed},REPEAT('r',160) FROM {sample}")
        sql(env, f"INSERT INTO receipt_split SELECT 70,{scope},id,REPEAT('r',160) FROM {sample}")
    for table, width in [("receipt_current", "8+AVG(OCTET_LENGTH(record_key))"), ("receipt_split", "32")]:
        sql(env, f"ANALYZE TABLE {table}")
        n, pk = sql(env, f"SELECT COUNT(*),{width} FROM {table}").split()
        assert int(n) == 131072
        pages = sql(env, f"SELECT stat_value FROM mysql.innodb_index_stats WHERE database_name=DATABASE() "
                         f"AND table_name='{table}' AND index_name='PRIMARY' AND stat_name='size'")
        writer.writerow([version, page, 1048576, table, "pk_bytes_per_row", pk, "clustered"])
        writer.writerow([version, page, 1048576, table, "allocated_primary_pages", pages, "clustered"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ut", type=Path)
    args = parser.parse_args()
    with private_database() as environment:
        run(environment, args.ut.resolve(strict=True), sys.stdout)
