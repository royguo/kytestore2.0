"""Run a case in a private database on the explicitly selected test MySQL server."""
from contextlib import contextmanager
import os
import subprocess
import sys
import uuid


def mysql_command(env, database=True):
    command = ["mysql", "--no-defaults", "--protocol=TCP", "-NB", "-h", env.get("KYTE_MYSQL_HOST", "127.0.0.1"),
               "-P", env.get("KYTE_MYSQL_PORT", "3306"), "-u", env["KYTE_MYSQL_USER"]]
    if database:
        command.append(env["KYTE_MYSQL_DATABASE"])
    return command


def sql(env, statement, database=True):
    return subprocess.check_output([*mysql_command(env, database), "-e", statement], text=True, timeout=12,
                                   env=dict(env, MYSQL_PWD=env.get("KYTE_MYSQL_PASSWORD", ""))).strip()


@contextmanager
def private_database(test_env=None):
    env = dict(os.environ if test_env is None else test_env)
    for field in ("HOST", "PORT", "USER", "PASSWORD", "TLS_CA"):
        env.pop("KYTE_MYSQL_" + field, None)
        if "KYTE_TEST_MYSQL_" + field in env:
            env["KYTE_MYSQL_" + field] = env["KYTE_TEST_MYSQL_" + field]
    if not env.get("KYTE_MYSQL_USER"):
        raise ValueError("set KYTE_TEST_MYSQL_USER for a disposable MySQL test instance")
    db = "kyte_ut_" + uuid.uuid4().hex
    env.update(KYTE_MYSQL_DATABASE=db, KYTE_METASTORE_BACKEND="mysql")
    sql(env, "CREATE DATABASE " + db, database=False)
    try:
        yield env
    finally:
        sql(env, "DROP DATABASE " + db, database=False)


if __name__ == "__main__":
    with private_database() as environment:
        subprocess.run(sys.argv[1:], env=environment, check=True)
