"""Run a command with a private native PostgreSQL primary."""
import signal
import subprocess
import sys

from integration.temporary_postgres import TemporaryPostgres


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("Usage: with_postgres.py COMMAND [ARG ...]")
    def interrupted(signum, _frame):
        sys.exit(128 + signum)

    signal.signal(signal.SIGTERM, interrupted)
    with TemporaryPostgres() as pg:
        result = subprocess.run(sys.argv[1:], env=pg.env)
        if result.returncode:
            sys.exit(result.returncode if result.returncode > 0 else 128 - result.returncode)
