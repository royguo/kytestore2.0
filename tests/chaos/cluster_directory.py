"""Exercise the production RS directory and MS placement reader over target-scale metadata."""
from contextlib import ExitStack
import json
import select
import subprocess

from run_rootserver import TEST_SCOPE, wait_ready


def check_directory(build, output, database, backend):
    with database.private_database() as env, ExitStack() as resources:
        server = build / "kytestore_rootserver"
        log = resources.enter_context((output / "scale-directory.log").open("w"))
        subprocess.run([server, "schema", "apply", f"--cluster-id={TEST_SCOPE}"], env=env, stdout=log, stderr=log,
                       check=True, timeout=20)
        # Generate membership rows inside this private database. Endpoints represent
        # logical nodes; only the RS, its database, and the MS reader are real here.
        if backend == "postgres":
            sources = "generate_series(0,131071) numbers(i)"
            node = "decode(lpad(to_hex(1+i/16),32,'0'),'hex')"
            disk = "decode(lpad(to_hex(1+i),32,'0'),'hex')"
            statements = [f"INSERT INTO rs_nodes SELECT DISTINCT {TEST_SCOPE},{node} FROM {sources}",
                          "INSERT INTO rs_disks(cluster_id,disk_id,node_id,ip,port,session,renewals,heartbeat_sn,"
                          "period_s,expires_us,accepts_new_groups) "
                          f"SELECT {TEST_SCOPE},{disk},{node},convert_to(host(inet '10.0.0.1'+i/16),'UTF8'),"
                          "5000+i%16,1+i,1,1,60,EXTRACT(EPOCH FROM statement_timestamp())*1000000+120000000,1 "
                          f"FROM {sources}"]
        else:
            statements = ["CREATE TABLE numbers(i INT UNSIGNED PRIMARY KEY)", "INSERT INTO numbers VALUES (0)"]
            statements.extend(f"INSERT INTO numbers SELECT i+{1 << bit} FROM numbers" for bit in range(17))
            node = "UNHEX(LPAD(HEX(1+(i DIV 16)),32,'0'))"
            disk = "UNHEX(LPAD(HEX(1+i),32,'0'))"
            statements.append(f"INSERT INTO rs_nodes SELECT DISTINCT {TEST_SCOPE},{node} FROM numbers")
            statements.append("INSERT INTO rs_disks(cluster_id,disk_id,node_id,ip,port,session,renewals,heartbeat_sn,"
                              "period_s,expires_us,accepts_new_groups) "
                              f"SELECT {TEST_SCOPE},{disk},{node},INET_NTOA(167772161+(i DIV 16)),5000+MOD(i,16),1+i,1,1,"
                              "60,CAST(UNIX_TIMESTAMP(NOW(6))*1000000 AS UNSIGNED)+120000000,1 FROM numbers")
        database.sql(env, ";".join(statements))
        rs = subprocess.Popen([server, "serve", "--port=0", f"--cluster-id={TEST_SCOPE}"], env=env,
                              stdout=subprocess.PIPE, stderr=log, text=True)
        try:
            if not select.select([rs.stdout], [], [], 15)[0]:
                raise TimeoutError("target-scale RS did not start")
            port = int(rs.stdout.readline().split()[-1])
            wait_ready(port)
            runs = []
            for mode in ("--scale-directory", "--scale-directory", "--interrupted-directory"):
                result = subprocess.run([build / "root_client_probe", mode, f"127.0.0.1:{port}"],
                                        env=env, text=True, capture_output=True, timeout=55)
                if result.returncode:
                    raise RuntimeError(f"target-scale directory: {result.stderr[-1200:]}")
                runs.append(json.loads(result.stdout))
            return runs
        finally:
            rs.terminate()
            rs.wait(timeout=8)
            rs.stdout.close()
