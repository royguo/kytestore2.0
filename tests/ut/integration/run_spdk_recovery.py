#!/usr/bin/env python3
import subprocess
import sys
import tempfile
from pathlib import Path
binary, root = sys.argv[1:3]
case_mode = sys.argv[3] if len(sys.argv) > 3 else "--case"
path = Path(tempfile.mkdtemp(prefix="spdk-recovery.", dir=root))
image = path / "device.img"
with image.open("xb") as f:
    f.truncate(128 << 20)
meta = path / "meta"
meta.mkdir()
for phase in [0, 4, 3, 1, 2]:
    with (path / f"phase-{phase}.log").open("w") as log:
        result = subprocess.run([binary, case_mode, "spdk_recovery", str(image), str(meta), str(phase)], stdout=log, stderr=subprocess.STDOUT, timeout=40)
    if result.returncode:
        print((path / f"phase-{phase}.log").read_text())
        raise RuntimeError(f"phase {phase} failed: {result.returncode}; evidence={path}")
image.unlink()
print(f"PASS authoritative list, rollback/resume/restart, footer damage, pending seal/delete, orphan, prefix CRC; evidence={path}")
