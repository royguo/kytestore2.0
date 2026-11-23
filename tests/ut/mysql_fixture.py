"""Run a case in a private database on the explicitly selected test MySQL server."""
import os
import subprocess
import sys
import uuid


def main(command):
    env = os.environ.copy()
    for field in ("HOST", "PORT", "USER", "PASSWORD", "TLS_CA"):
        env.pop("KYTE_MYSQL_" + field, None)
        if "KYTE_TEST_MYSQL_" + field in env:
            env["KYTE_MYSQL_" + field] = env["KYTE_TEST_MYSQL_" + field]
    user = env["KYTE_MYSQL_USER"]
    db = "kyte_ut_" + uuid.uuid4().hex
    env.update(KYTE_MYSQL_DATABASE=db, KYTE_METASTORE_BACKEND="mysql")
    sqlenv = dict(env, MYSQL_PWD=env.get("KYTE_MYSQL_PASSWORD", ""))
    mysql = ["mysql", "--no-defaults", "--protocol=TCP", "-h", env.get("KYTE_MYSQL_HOST", "127.0.0.1"),
             "-P", env.get("KYTE_MYSQL_PORT", "3306"), "-u", user]
    subprocess.run([*mysql, "-e", "CREATE DATABASE " + db], env=sqlenv, check=True)
    try:
        subprocess.run(command, env=env, check=True)
    finally:
        subprocess.run([*mysql, "-e", "DROP DATABASE " + db], env=sqlenv, check=True)


if __name__ == "__main__":
    main(sys.argv[1:])
