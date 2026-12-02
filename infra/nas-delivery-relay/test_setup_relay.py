"""Runs setup-relay.sh for real under a scratch root: pinned download, create-only files, and frps accepting its config."""
import hashlib
import os
import platform
import re
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().with_name("setup-relay.sh")
TOKEN = re.compile(r"[A-Za-z0-9._~+/=-]{16,256}")  # the API's and the NAS client's relay token rule
ARCH = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(platform.machine())


def snapshot(root):
    return sorted((str(p.relative_to(root)), stat.S_IMODE(p.lstat().st_mode),
                   hashlib.sha256(p.read_bytes()).hexdigest() if p.is_file() else None) for p in Path(root).rglob("*"))


@unittest.skipUnless(os.environ.get("STOARAMA_FRPC_LIVE_TEST") == "1", "downloads the pinned frp release")
class SetupRelayTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.calls = self.root.parent / (self.root.name + ".systemctl")
        self.addCleanup(lambda: self.calls.exists() and self.calls.unlink())
        fake = self.root.parent / (self.root.name + ".fake-systemctl")
        fake.write_text('#!/bin/sh\necho "$@" >> "%s"\n' % self.calls)
        fake.chmod(0o755)
        self.addCleanup(fake.unlink)
        self.env = dict(os.environ, RELAY_ROOT=str(self.root), RELAY_SYSTEMCTL=str(fake), RELAY_ARCH=ARCH)

    def run_script(self):
        return subprocess.run(["bash", str(SCRIPT)], env=self.env, capture_output=True, text=True, timeout=300)

    def test_installs_create_only_and_frps_accepts_its_config(self):
        first = self.run_script()
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        name = "frp_0.71.1_linux_%s" % ARCH
        config = self.root / "etc/frp/frps.toml"
        self.assertEqual(stat.S_IMODE(config.stat().st_mode), 0o600)
        token = re.search(r'auth\.token = "([^"]*)"', config.read_text())[1]
        self.assertTrue(TOKEN.fullmatch(token), token)
        self.assertIn("relay key: %s" % token, first.stdout)
        unit = (self.root / "etc/systemd/system/frps.service").read_text()
        self.assertIn("ExecStart=/opt/frp/%s/frps -c %%d/frps.toml\n" % name, unit)
        self.assertIn("DynamicUser=yes\n", unit)
        self.assertEqual(self.calls.read_text(), "daemon-reload\nenable --now frps.service\n")
        if sys.platform.startswith("linux") and ARCH in ("amd64", "arm64"):
            verify = subprocess.run([str(self.root / "opt/frp" / name / "frps"), "verify", "-c", str(config)],
                                    capture_output=True, text=True, timeout=60)
            self.assertEqual(verify.returncode, 0, verify.stdout + verify.stderr)
            self.assertIn("syntax is ok", verify.stdout + verify.stderr)

        before = snapshot(self.root)
        again = self.run_script()  # a rerun keeps everything and prints no new key
        self.assertEqual(again.returncode, 0, again.stdout + again.stderr)
        self.assertNotIn("relay key:", again.stdout)
        self.assertEqual(snapshot(self.root), before)

        unit_path = self.root / "etc/systemd/system/frps.service"
        unit_path.chmod(0o644)
        with open(unit_path, "a") as edited:
            edited.write("# changed by hand\n")
        edited_snapshot = snapshot(self.root)
        refused = self.run_script()  # a file that differs is refused, never replaced
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("differs", refused.stderr)
        self.assertEqual(snapshot(self.root), edited_snapshot)


if __name__ == "__main__":
    unittest.main()
