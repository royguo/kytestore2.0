"""Run against a fresh database on an explicitly supplied PostgreSQL test server, using the PostgreSQL provider."""
from contextlib import contextmanager
import os
import subprocess
import sys
import uuid


def psql_command(env, database=True):
    return ["psql", "-X", "-w", "-qAt", "-v", "ON_ERROR_STOP=1", "-h", env.get("KYTE_PG_HOST", "127.0.0.1"),
            "-p", env.get("KYTE_PG_PORT", "5432"), "-U", env["KYTE_PG_USER"], "-d",
            env["KYTE_PG_DATABASE"] if database else "postgres"]


def psql_environment(env):
    client = dict(env, PGPASSWORD=env.get("KYTE_PG_PASSWORD", ""), PGCONNECT_TIMEOUT="5")
    if env.get("KYTE_PG_TLS_CA"):
        client.update(PGSSLMODE="verify-full", PGSSLROOTCERT=env["KYTE_PG_TLS_CA"])
    return client


def sql(env, statement, database=True):
    return subprocess.check_output([*psql_command(env, database), "-c", statement],
                                   env=psql_environment(env), text=True, timeout=30).strip()


@contextmanager
def private_database(test_env=None):
    env = dict(os.environ if test_env is None else test_env)
    env["KYTE_METASTORE_BACKEND"] = "postgres"
    for key in list(env):
        if key.startswith("KYTE_PG_"):
            del env[key]
    for field in ("HOST", "PORT", "USER", "PASSWORD", "TLS_CA"):
        value = env.get("KYTE_TEST_PG_" + field)
        if value is not None:
            env["KYTE_PG_" + field] = value
    if not env.get("KYTE_PG_USER"):
        raise ValueError("set KYTE_TEST_PG_USER for a disposable PostgreSQL test server")
    database = "kyte_ut_" + uuid.uuid4().hex
    env["KYTE_PG_DATABASE"] = database
    sql(env, "CREATE DATABASE " + database, database=False)
    try:
        yield env
    finally:
        sql(env, "DROP DATABASE " + database, database=False)


if __name__ == "__main__":
    with private_database() as environment:
        subprocess.run(sys.argv[1:], env=environment, check=True)
