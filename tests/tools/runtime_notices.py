"""Exercise both Debian LLVM runtime package layouts used by the release packager."""
import os
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest.mock import patch

notices = runpy.run_path(str(Path(__file__).resolve().parents[2] / "scripts/package-release.py"))["notices"]


class RuntimeNotices(unittest.TestCase):
    def test_legacy_and_time64_packages(self):
        packages = {"libc++.so.1": "libc++1-16", "libc++abi.so.1": "libc++abi1-16", "libunwind.so.1": "libunwind-16"}
        for suffix in ("", "t64"):
            with self.subTest(suffix=suffix), tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, KYTE_LICENSE_DIR=""):
                root = Path(tmp)
                (root / "LICENSE").write_text("Photon")
                cache = dict(PHOTON_ROOT=tmp, KYTE_YAML_LIBRARY="libyaml.so", LIBAIO_LIBRARY="libaio.so")
                libraries = {soname: root / "usr/lib/llvm-16/lib" / soname for soname in packages}
                stage = root / "stage"
                (stage / "share/licenses").mkdir(parents=True)
                with self.assertRaisesRegex(RuntimeError, "libc[+][+]1-16"):
                    notices(stage, cache, libraries, "sdk")
                for name in packages.values():
                    upstream = root / "usr/share/doc" / (name + suffix) / "copyright"
                    upstream.parent.mkdir(parents=True)
                    upstream.write_text(name + suffix)
                inventory = notices(stage, cache, libraries, "sdk")
                for soname, base in packages.items():
                    self.assertEqual(inventory[soname], base + suffix)
                    self.assertEqual((stage / "share/licenses" / (base + suffix) / "copyright").read_text(), base + suffix)


if __name__ == "__main__":
    unittest.main()
