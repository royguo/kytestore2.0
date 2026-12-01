"""Run a command with its own native, memory-backed PostgreSQL primary on Linux."""
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile


class TemporaryPostgres:
    DEFAULT_SHARED_BUFFERS_MIB = 32
    DEFAULT_MAX_WAL_MIB = 128

    def __init__(self, *, shared_buffers_mib=DEFAULT_SHARED_BUFFERS_MIB, max_wal_mib=DEFAULT_MAX_WAL_MIB,
                 max_connections=None):
        self.shared_buffers_mib = shared_buffers_mib
        self.max_wal_mib = max_wal_mib
        self.max_connections = max_connections
        bindir = os.environ.get("KYTE_TEST_PG_BINDIR")
        if not bindir:
            initdb = shutil.which("initdb")
            bindir = (Path(initdb).parent if initdb else
                      subprocess.check_output(["pg_config", "--bindir"], text=True).strip())
        self.bin = Path(bindir).resolve(strict=True)
        self.env = dict(os.environ, PATH=str(self.bin) + os.pathsep + os.environ["PATH"])
        self.live = False

    def __enter__(self):
        # Only PGDATA belongs on tmpfs. The caller's AIO disks and test outputs retain their own scratch directory.
        self.temp = tempfile.TemporaryDirectory(prefix="kyte-pg-",
                                                dir=os.environ.get("KYTE_TEST_PG_DATA_ROOT", "/dev/shm"))
        self.root = Path(self.temp.name)
        self.data, self.log = self.root / "data", self.root / "postgres.log"
        try:
            secret = secrets.token_urlsafe(32)
            password = self.root / "password"
            password.touch(mode=0o600)
            password.write_text(secret + "\n")
            command = [self.bin / "initdb", "-D", self.data, "-U", "kyte", "-A", "scram-sha-256",
                       "--pwfile", password, "--no-locale", "-E", "UTF8"]
            if share := os.environ.get("KYTE_TEST_PG_SHAREDIR"):
                command.extend(["-L", share])
            subprocess.run(command, env=self.env, check=True, stdout=subprocess.DEVNULL)
            password.unlink()
            self.env = {k: v for k, v in self.env.items() if not k.startswith("KYTE_TEST_PG_") or
                        k in ("KYTE_TEST_PG_BINDIR", "KYTE_TEST_PG_DATA_ROOT", "KYTE_TEST_PG_SHAREDIR")}
            self.env.update(KYTE_TEST_PG_HOST="127.0.0.1", KYTE_TEST_PG_USER="kyte", KYTE_TEST_PG_PASSWORD=secret)
            with (self.data / "postgresql.conf").open("a") as config:
                if self.max_connections is not None:
                    config.write(f"\nmax_connections={self.max_connections:d}\n")
                config.write("\nlisten_addresses='127.0.0.1'\nunix_socket_directories=''\n"
                             f"shared_buffers='{self.shared_buffers_mib:d}MB'\nmax_wal_size='{self.max_wal_mib:d}MB'\n"
                             "fsync=on\nsynchronous_commit=on\nfull_page_writes=on\n")
            # PostgreSQL binds its own socket. Retry only a port race with another local test.
            for attempt in range(3):
                with socket.socket() as sock:
                    sock.bind(("127.0.0.1", 0))
                    self.env["KYTE_TEST_PG_PORT"] = str(sock.getsockname()[1])
                offset = self.log.stat().st_size if self.log.exists() else 0
                try:
                    self.start()
                    break
                except subprocess.CalledProcessError:
                    with self.log.open("rb") as log:
                        log.seek(offset)
                        if attempt == 2 or b"address already in use" not in log.read().lower():
                            raise
            return self
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise

    def start(self):
        subprocess.run([self.bin / "pg_ctl", "-D", self.data, "-l", self.log,
                        "-o", "-p " + self.env["KYTE_TEST_PG_PORT"], "-w", "start"],
                       env=self.env, check=True, stdout=subprocess.DEVNULL)
        self.live = True

    def stop(self, mode):
        subprocess.run([self.bin / "pg_ctl", "-D", self.data, "-m", mode, "-w", "stop"],
                       env=self.env, check=True, stdout=subprocess.DEVNULL)
        self.live = False

    def __exit__(self, kind, value, traceback):
        if self.live or (self.data / "postmaster.pid").exists():
            self.stop("fast")
        if kind and self.log.exists():
            print(self.log.read_text(errors="replace")[-2000:], file=sys.stderr)
        self.temp.cleanup()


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
