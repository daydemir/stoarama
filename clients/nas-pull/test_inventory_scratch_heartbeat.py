"""End-to-end heartbeat integration for the actual stamped release.

These tests run the real Runtime constructor, the real Runtime.heartbeat_payload
and the real send_heartbeat through a fake transport, against a stamped artifact
read from disk, so a NameError or a missing/garbled field in the serialized
heartbeat fails here and not on the NAS. Helper-only checks are not sufficient
and are not used.

Scope note: this release only adds the digest report to the heartbeat. It does
not change joined-sidecar handling, so the installed behavior — a pending
joined-sidecar retry preserves prior bytes but may quarantine an alias and
replace the canonical inode — is preserved and is not claimed to be a no-mutation
path.

Reverse promotion: a stable heartbeat that fails here would leave the client
reporting nothing rather than a wrong digest; the bootstrap's healthy-state path
does not auto-rollback, so a healthy release that starts failing sends exactly
one heartbeat, then the operator verifies and, if needed, promotes the previous
artifact through the same promote-nas-pull.sh path. That reverse promotion is
documented, not executed by this code.
"""
import hashlib
import json
import re
import tempfile
from pathlib import Path
import unittest
from unittest import mock

import test_stoarama_pull as base

pull = base.pull
SCRATCH = pull.NAS_INVENTORY_SCRATCH_VERSION


def stamped_module():
    """Import this client source stamped with the scratch label, from bytes."""
    import importlib.util
    import sys
    source = Path(pull.__file__).read_text()
    stamped = source.replace('CLIENT_VERSION = "development"',
                             'CLIENT_VERSION = "%s"' % SCRATCH, 1)
    directory = Path(tempfile.mkdtemp())
    path = directory / ("stoarama-pull-%s.py" % SCRATCH)
    path.write_text(stamped)
    spec = importlib.util.spec_from_file_location("stamped_scratch_heartbeat", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules["stamped_scratch_heartbeat"] = module
    spec.loader.exec_module(module)
    return module, path, hashlib.sha256(stamped.encode()).hexdigest()


def runtime_for(module, cfg, *, stable, candidate):
    """A real Runtime, constructed through its own __init__, then set to the
    release state the scenario describes. No attribute is hand-faked."""
    runtime = module.Runtime(cfg)
    # Exactly what run() does before the heartbeat thread starts.
    runtime.host_facts = module.HostFacts(cfg.state_dir)
    runtime.release_candidate_at_start = candidate
    runtime.stable_marked = stable
    return runtime


class StampedHeartbeatIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module, cls.path, cls.digest = stamped_module()

    def cfg(self, *, candidate=False):
        # The repository's own test config carries every field Runtime reads.
        root = Path(tempfile.mkdtemp())
        cfg = base.NASPullTests().config(root)
        cfg.api_base = "https://stoarama.test/api/v1"
        cfg.api_key = "sir_test"
        cfg.current_file = self.path
        cfg.is_candidate = candidate
        return cfg

    def payload(self, cfg, *, stable, candidate):
        runtime = runtime_for(self.module, cfg, stable=stable, candidate=candidate)
        # executing_release_sha256 is the approved digest for this artifact; the
        # installed read must match it exactly.
        with mock.patch.object(self.module, "executing_release_sha256", return_value=self.digest):
            return runtime.heartbeat_payload(None)

    def test_stable_heartbeat_serializes_the_installed_digest(self):
        cfg = self.cfg()
        payload = self.payload(cfg, stable=True, candidate=False)
        body = json.dumps(payload)  # the exact bytes the transport will send
        self.assertIn("artifact_sha256", body)
        release = payload["host"]["release"]
        self.assertTrue(release["stable"])
        self.assertFalse(release["candidate"])
        self.assertEqual(release["artifact_sha256"], self.digest)
        self.assertRegex(release["artifact_sha256"], r"^[a-f0-9]{64}$")

    def test_candidate_heartbeat_serializes_no_digest(self):
        cfg = self.cfg(candidate=True)
        payload = self.payload(cfg, stable=False, candidate=True)
        release = payload["host"]["release"]
        self.assertTrue(release["candidate"])
        self.assertNotIn("artifact_sha256", release)
        self.assertNotIn("artifact_sha256", json.dumps(payload))

    def test_mismatched_installed_bytes_are_withheld(self):
        cfg = self.cfg()
        runtime = runtime_for(self.module, cfg, stable=True, candidate=False)
        with mock.patch.object(self.module, "executing_release_sha256", return_value="b" * 64):
            payload = runtime.heartbeat_payload(None)
        self.assertNotIn("artifact_sha256", payload["host"]["release"])

    def test_scratch_keeps_stitching_off_like_the_installed_inventory(self):
        switches = self.module.StitchSwitches()
        self.assertFalse(switches.local_enabled,
                         "scratch release enabled local stitching; the installed inventory keeps it off")

    def test_real_send_heartbeat_makes_exactly_one_transport_call(self):
        cfg = self.cfg()
        runtime = runtime_for(self.module, cfg, stable=True, candidate=False)
        calls = []

        def transport(_cfg, payload, _challenge):
            calls.append(payload)
            return {"ok": True}

        with mock.patch.object(self.module, "executing_release_sha256", return_value=self.digest), \
                mock.patch.object(self.module, "heartbeat_request_json", side_effect=transport):
            self.module.send_heartbeat(cfg, runtime, None)
        self.assertEqual(len(calls), 1, "stable heartbeat must make exactly one transport call")
        sent = calls[0]["host"]["release"]
        self.assertEqual(sent["artifact_sha256"], self.digest)
        self.assertTrue(sent["stable"])


if __name__ == "__main__":
    unittest.main()


class HeartbeatFailSoftTests(StampedHeartbeatIntegrationTests):
    """A digest attestation problem must never cost the heartbeat.

    Empty cache plus an unreachable or malformed manifest on a stable boot sends
    exactly one ORDINARY heartbeat with no digest field; authentication and the
    rest of the payload are untouched.
    """

    def send_with_manifest(self, manifest_behavior):
        cfg = self.cfg()
        cfg.update_manifest_url = "https://stoarama.test/nas/download/latest.json"
        # Empty cache: no executing_release_sha256 is pre-populated.
        runtime = self.module.Runtime(cfg)
        runtime.host_facts = self.module.HostFacts(cfg.state_dir)
        runtime.stable_marked = True
        runtime.release_candidate_at_start = False
        calls = []

        def transport(_cfg, payload, _challenge):
            calls.append(payload)
            return {"ok": True}

        with mock.patch.object(self.module, "installed_client_sha256", return_value=self.digest), \
                mock.patch.object(self.module, "request_json", side_effect=manifest_behavior), \
                mock.patch.object(self.module, "heartbeat_request_json", side_effect=transport):
            self.module.send_heartbeat(cfg, runtime, None)
        self.assertEqual(len(calls), 1, "heartbeat must still be sent exactly once")
        return calls[0]

    def test_unreachable_manifest_sends_ordinary_heartbeat(self):
        payload = self.send_with_manifest(OSError("manifest unreachable"))
        self.assertNotIn("artifact_sha256", payload["host"]["release"])
        self.assertEqual(payload["client_version"], SCRATCH)

    def test_malformed_manifest_sends_ordinary_heartbeat(self):
        payload = self.send_with_manifest(lambda *a, **k: {"version": 1, "artifact": None})
        self.assertNotIn("artifact_sha256", payload["host"]["release"])

    def test_wrong_manifest_identity_sends_ordinary_heartbeat(self):
        payload = self.send_with_manifest(lambda *a, **k: {
            "version": "some-other-release", "artifact": "x.py", "sha256": "c" * 64})
        self.assertNotIn("artifact_sha256", payload["host"]["release"])

    def test_authentication_failure_still_propagates(self):
        import urllib.error
        cfg = self.cfg()
        runtime = self.module.Runtime(cfg)
        runtime.host_facts = self.module.HostFacts(cfg.state_dir)
        runtime.stable_marked = True
        with mock.patch.object(self.module, "installed_client_sha256", return_value=self.digest), \
                mock.patch.object(self.module, "heartbeat_request_json",
                                  side_effect=urllib.error.HTTPError("u", 401, "unauthorized", {}, None)):
            with self.assertRaises(urllib.error.HTTPError):
                self.module.send_heartbeat(cfg, runtime, None)
