"""Exercise the production RS directory and MS placement reader over target-scale metadata."""
from contextlib import ExitStack
import json
import select
import subprocess

from rs_directory_fixture import disk_directory_sql
from run_rootserver import TEST_CLUSTER_ID, wait_ready


def check_directory(build, output, database, backend):
    with database.private_database() as env, ExitStack() as resources:
        server = build / "kytestore_rootserver"
        log = resources.enter_context((output / "scale-directory.log").open("w"))
        subprocess.run([server, "schema", "apply", f"--cluster-id={TEST_CLUSTER_ID}"], env=env, stdout=log, stderr=log,
                       check=True, timeout=20)
        # Generate membership rows inside this private database. Endpoints represent
        # logical nodes; only the RS, its database, and the MS reader are real here.
        database.sql(env, disk_directory_sql(backend, TEST_CLUSTER_ID, 131072))
        rs = subprocess.Popen([server, "serve", "--port=0", f"--cluster-id={TEST_CLUSTER_ID}"], env=env,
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
