"""Runs setup-relay.sh under a scratch root: pinned downloads, create-only files, refusals, and frps accepting its config."""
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
ARCH = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}[platform.machine()]
NAME = "frp_0.71.1_linux_%s" % ARCH
LIVE = os.environ.get("STOARAMA_FRPC_LIVE_TEST") == "1"


def snapshot(root):
    return sorted((str(p.relative_to(root)), stat.S_IMODE(p.lstat().st_mode),
                   hashlib.sha256(p.read_bytes()).hexdigest() if p.is_file() else None) for p in Path(root).rglob("*"))


class SetupRelayTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "root"
        self.root.mkdir()
        self.calls = Path(temp.name) / "systemctl.calls"
        fake = Path(temp.name) / "systemctl"
        fake.write_text('#!/bin/sh\necho "$@" >> "%s"\n' % self.calls)
        fake.chmod(0o755)
        self.env = dict(os.environ, RELAY_ROOT=str(self.root), RELAY_SYSTEMCTL=str(fake), RELAY_ARCH=ARCH)

    def run_script(self, env=None):
        return subprocess.run(["bash", str(SCRIPT)], env=env or self.env, capture_output=True, text=True, timeout=300)

    @unittest.skipIf(os.geteuid() == 0, "as root this would install for real")
    def test_refuses_without_root(self):
        env = {k: v for k, v in self.env.items() if k != "RELAY_ROOT"}
        run = self.run_script(env)
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("run as root", run.stderr)

    def test_refuses_an_archive_with_the_wrong_hash(self):
        archive = self.root / "opt/frp" / (NAME + ".tar.gz")
        archive.parent.mkdir(parents=True)
        archive.write_bytes(b"not the release")
        before = snapshot(self.root)
        run = self.run_script()
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("wrong sha256", run.stderr)
        self.assertEqual([p for p in snapshot(self.root) if p[0] != "etc" and not p[0].startswith("etc/")],
                         [p for p in before if p[0] != "etc"])  # the bad archive is kept and nothing is extracted
        self.assertFalse(self.calls.exists())

    @unittest.skipUnless(LIVE, "downloads the pinned frp release")
    def test_refuses_a_config_that_differs(self):
        config = self.root / "etc/frp/frps.toml"
        config.parent.mkdir(parents=True)
        placeholder = "x" * 20  # not a key; built at runtime so secret scanners see no literal
        config.write_text('bindPort = 7000\nauth.method = "token"\nauth.token = "%s"\nallowPorts = [{ start = 1, end = 65535 }]\n' % placeholder)
        run = self.run_script()
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("frps.toml differs", run.stderr)
        self.assertIn("start = 1", config.read_text())  # kept, not replaced
        self.assertFalse(self.calls.exists())

    @unittest.skipUnless(LIVE and sys.platform.startswith("linux"), "runs the pinned Linux frps")
    def test_installs_create_only_and_frps_accepts_its_config(self):
        first = self.run_script()
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        config = self.root / "etc/frp/frps.toml"
        self.assertEqual(stat.S_IMODE(config.stat().st_mode), 0o600)
        token = re.search(r'auth\.token = "([^"]*)"', config.read_text())[1]
        self.assertTrue(TOKEN.fullmatch(token), token)
        self.assertNotIn(token, first.stdout + first.stderr)  # the key is never printed
        self.assertIn("sudo grep auth.token /etc/frp/frps.toml", first.stdout)
        unit = (self.root / "etc/systemd/system/frps.service").read_text()
        self.assertIn("ExecStart=/opt/frp/%s/frps -c %%d/frps.toml\n" % NAME, unit)
        self.assertIn("DynamicUser=yes\n", unit)
        self.assertEqual(self.calls.read_text(), "daemon-reload\nenable --now frps.service\nis-active --quiet frps.service\n")

        before = snapshot(self.root)
        again = self.run_script()  # a rerun keeps everything
        self.assertEqual(again.returncode, 0, again.stdout + again.stderr)
        self.assertEqual(snapshot(self.root), before)

        unit_path = self.root / "etc/systemd/system/frps.service"
        with open(unit_path, "a") as edited:
            edited.write("# changed by hand\n")
        edited_snapshot = snapshot(self.root)
        refused = self.run_script()  # a file that differs is refused, never replaced
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("frps.service differs", refused.stderr)
        self.assertEqual(snapshot(self.root), edited_snapshot)


if __name__ == "__main__":
    unittest.main()
