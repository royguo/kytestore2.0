"""Build the console independently and exercise the two packaged deployment paths."""

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile


def verify(source):
    version = (source / "adminserver/VERSION").read_text().strip()
    assert re.search(r"project\(KyteStore2 VERSION " + re.escape(version) + r" ", (source / "CMakeLists.txt").read_text())
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        shutil.copytree(source / "adminserver", root / "adminserver")
        shutil.copy2(source / "build_admin_server.sh", root)
        # Build in a directory with no C++ tree and no parent Git checkout.
        subprocess.run([root / "build_admin_server.sh", "--output", root / "packages"], cwd=root, check=True)
        archive, = (root / "packages").glob("*.tar.gz")
        checksum = Path(str(archive) + ".sha256").read_text().split()
        assert checksum == [hashlib.sha256(archive.read_bytes()).hexdigest(), archive.name]
        destination = root / "installed"
        destination.mkdir()
        subprocess.run(["tar", "-xzf", archive, "-C", destination], check=True)
        home, = destination.iterdir()
        binary = home / "bin/kytestore-admin"
        assert subprocess.check_output([binary, "version"], text=True).strip() == version
        assert all((home / name).is_file() for name in ("licenses/lib-pq.txt", "licenses/Go.txt", "LICENSE"))
        cfg = home / "admin.json"
        uri = "postgres://test@127.0.0.1:5432/expected"
        env = os.environ.copy()
        env.pop("KYTE_ADMIN_PG", None)
        subprocess.run([home / "deploy.sh", "--configure-only"], text=True,
                       input="127.0.0.1:9700\n" + uri + "\n\nno\n", env=env, check=True)
        assert json.loads(cfg.read_text())["postgres"] == uri
        env["KYTE_ADMIN_PG"] = uri
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            listen = f"127.0.0.1:{probe.getsockname()[1]}"
        subprocess.run([home / "deploy.sh", "--rs", "rs-a:9700,rs-b:9700", "--listen", listen,
                        "--configure-only", "--monitoring"],
                       env=env, check=True)
        value = json.loads(cfg.read_text())
        assert value["monitoring"] and value["rootservers"] == ["rs-a:9700", "rs-b:9700"]
        assert cfg.stat().st_mode & 0o777 == 0o600
        result = subprocess.run([binary, "serve", "--config", cfg, "--state", root / "state"], text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=5)
        assert result.returncode and "--with-monitoring" in result.stdout and uri not in result.stdout


if __name__ == "__main__":
    verify(Path(sys.argv[1]).resolve())
