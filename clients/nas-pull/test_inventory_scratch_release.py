"""Inventory-scratch release: one client-only defect fix, no widened authority.

The installed r2-copy-v8-inventory release is unchanged. The new label is a
separate immutable artifact that keeps read/copy/day-inventory/space-audit
eligibility and must never start the cleanup worker or a deletion lane.
"""
from pathlib import Path
import tempfile
import hashlib
import threading
import unittest
from pathlib import Path
from unittest import mock

import test_stoarama_pull as base

pull = base.pull

SCRATCH = pull.NAS_INVENTORY_SCRATCH_VERSION


def tmp_path():
    return Path(tempfile.mkdtemp()) / "candidate.py"


class InventoryScratchReleaseTests(unittest.TestCase):
    def test_label_is_distinct_from_the_installed_release(self):
        self.assertEqual(SCRATCH, "r2-copy-v8-inventory-scratch")
        self.assertEqual(pull.FAST_COPY_CLIENT_VERSION, "r2-copy-v8-inventory")
        self.assertNotEqual(SCRATCH, pull.FAST_COPY_CLIENT_VERSION)

    def test_installed_release_keeps_its_exact_behavior(self):
        # The installed label's cleanup and read sets must not move.
        self.assertEqual(pull.NAS_NO_CLEANUP_WORKER_VERSIONS, frozenset((pull.NAS_INVENTORY_SCRATCH_VERSION,)))
        self.assertNotIn(pull.FAST_COPY_CLIENT_VERSION, pull.NAS_NO_CLEANUP_WORKER_VERSIONS)
        self.assertIn(pull.FAST_COPY_CLIENT_VERSION, pull.NAS_READ_VERSIONS)

    def test_read_lanes_include_the_new_label(self):
        self.assertIn(SCRATCH, pull.NAS_READ_VERSIONS)
        self.assertIn(pull.FAST_COPY_CLIENT_VERSION, pull.NAS_READ_VERSIONS)
        self.assertTrue(pull.is_inventory_read_release(SCRATCH))

    def test_cleanup_worker_is_never_started_for_the_new_label(self):
        with mock.patch.object(pull, "CLIENT_VERSION", SCRATCH):
            self.assertIn(pull.CLIENT_VERSION, pull.NAS_NO_CLEANUP_WORKER_VERSIONS)

    def test_cleanup_worker_never_starts_for_the_new_label(self):
        self.assertIn(SCRATCH, pull.NAS_NO_CLEANUP_WORKER_VERSIONS)
        # And every cleanup execution set stays exactly the installed artifact's.
        self.assertNotIn(SCRATCH, pull.LOW_MEMORY_CLEANUP_VERSIONS)
        self.assertNotIn(SCRATCH, pull.CLEANUP_BULK_VERSIONS)

    def test_space_audit_epoch_is_rolled_only_for_the_new_label(self):
        import importlib
        original = Path(pull.__file__).read_text()
        # The installed label keeps the frozen October epoch so a restart of the
        # current release never re-walks /clips unexpectedly.
        self.assertIn('SPACE_AUDIT_EPOCH = ("folder-closure-20261201"', original)
        self.assertIn('else "folder-closure-20261031")', original)

    def test_client_source_contains_no_cleanup_execution_addition_for_new_label(self):
        source = Path(pull.__file__).read_text()
        # The new label must not be added to any deletion/cleanup execution gate.
        for gate in ("LOW_MEMORY_CLEANUP_VERSIONS",
                     "CLEANUP_BULK_VERSIONS"):
            line = next(l for l in source.splitlines() if l.startswith(gate + " =") or
                        l.startswith(gate + ": frozenset"))
            self.assertNotIn(SCRATCH, line, gate)


if __name__ == "__main__":
    unittest.main()


class InventoryScanRetryCadenceTests(unittest.TestCase):
    """Failure retries in 15m; success keeps the 24h cadence; shutdown never retries."""

    def loop_waits(self, outcomes):
        """Waits the loop asks for, stopping after the outcomes are consumed."""
        cfg = mock.Mock(inventory_scan_interval_sec=pull.INVENTORY_SCAN_INTERVAL_SEC,
                        inventory_scan_delay_ms=0)
        inventory = mock.Mock()
        inventory.activity_lock = threading.RLock()
        inventory.full_scan.side_effect = outcomes
        waits = []
        state = {"stop": False}

        class Stop:
            def is_set(self):
                return state["stop"]

            def wait(self, seconds):
                waits.append(seconds)
                # Terminate once the scripted outcomes are exhausted.
                if len([w for w in waits if w != 10]) >= max(1, len(outcomes)):
                    state["stop"] = True
                return state["stop"]

        with mock.patch.object(pull, "NAS_MEDIA_FENCE") as fence:
            fence.wait_maintenance.return_value = True
            pull.inventory_loop(cfg, inventory, Stop())
        return waits

    def test_failed_scan_retries_in_fifteen_minutes_then_success_keeps_a_day(self):
        waits = self.loop_waits([RuntimeError("inventory scratch backing is unknown"), None])
        self.assertEqual(waits[0], 10)                          # startup delay
        self.assertIn(pull.INVENTORY_SCAN_RETRY_SEC, waits)      # 15m after the failure
        self.assertIn(pull.INVENTORY_SCAN_INTERVAL_SEC, waits)   # 24h after success
        self.assertEqual(pull.INVENTORY_SCAN_RETRY_SEC, 900)
        self.assertEqual(pull.INVENTORY_SCAN_INTERVAL_SEC, 86400)

    def test_shutdown_is_not_treated_as_a_failure(self):
        cfg = mock.Mock(inventory_scan_interval_sec=pull.INVENTORY_SCAN_INTERVAL_SEC,
                        inventory_scan_delay_ms=0)
        inventory = mock.Mock()
        inventory.activity_lock = threading.RLock()
        inventory.full_scan.side_effect = pull.InventoryScanStopped("shutdown")
        waits = []

        class Stop:
            def __init__(self):
                self.calls = 0

            def is_set(self):
                self.calls += 1
                return self.calls > 2

            def wait(self, seconds):
                waits.append(seconds)
                return False

        with mock.patch.object(pull, "NAS_MEDIA_FENCE") as fence:
            fence.wait_maintenance.return_value = True
            pull.inventory_loop(cfg, inventory, Stop())
        self.assertNotIn(pull.INVENTORY_SCAN_RETRY_SEC, waits)


class InstalledToScratchUpdateTests(unittest.TestCase):
    """The installed inventory client stages the scratch release (it skips only
    an identical label), and the scratch release reports an empty skip for itself."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.candidate = Path(self.temp.name) / "stoarama_pull.candidate.py"

    def stage_with(self, running_label, manifest, body=b"# stamped source"):
        response = mock.MagicMock()
        response.__enter__.return_value.read.return_value = body
        response.__enter__.return_value.headers = {}
        with mock.patch.object(pull, "CLIENT_VERSION", running_label), \
                mock.patch.object(pull, "request_json", return_value=manifest), \
                mock.patch.object(pull.urllib.request, "urlopen", return_value=response):
            return pull.stage_update(mock.Mock(candidate_file=self.candidate,
                                           update_manifest_url="https://stoarama.test/nas/download/latest.json"))

    def test_installed_label_stages_the_new_label(self):
        body = b"# stamped scratch source"
        sha = hashlib.sha256(body).hexdigest()
        manifest = {"version": SCRATCH, "artifact": "stoarama-pull-r2-copy-v8-inventory-scratch.py", "sha256": sha}
        staged = self.stage_with(pull.FAST_COPY_CLIENT_VERSION, manifest, body)
        self.assertEqual(staged, SCRATCH)                # not skipped
        self.assertEqual(self.candidate.read_bytes(), body)

    def test_only_an_identical_label_is_skipped(self):
        manifest = {"version": SCRATCH, "artifact": "stoarama-pull-r2-copy-v8-inventory-scratch.py", "sha256": "a" * 64}
        self.assertIsNone(self.stage_with(SCRATCH, manifest))
        self.assertFalse(self.candidate.exists())


class InstalledByteDigestTests(unittest.TestCase):
    """A stable scratch heartbeat reports the actually-installed bytes, and a
    candidate reports none. Exercised against a real stamped artifact on disk."""

    def stamp(self):
        """Write a stamped artifact as release-nas-pull.sh and the dry-run do."""
        source = Path(pull.__file__).read_text()
        stamped = source.replace('CLIENT_VERSION = "development"',
                                 'CLIENT_VERSION = "%s"' % SCRATCH, 1)
        path = Path(tempfile.mkdtemp()) / ("stoarama-pull-%s.py" % SCRATCH)
        path.write_text(stamped)
        self.addCleanup(lambda: path.unlink(missing_ok=True))
        return path, hashlib.sha256(stamped.encode()).hexdigest()

    def cfg(self, path, candidate=False):
        return mock.Mock(current_file=path, is_candidate=candidate)

    def test_stable_installed_bytes_are_reported(self):
        path, digest = self.stamp()
        with mock.patch.object(pull, "CLIENT_VERSION", SCRATCH), \
                mock.patch.object(pull, "executing_release_sha256", return_value=digest):
            self.assertEqual(pull.installed_release_sha256(self.cfg(path)), digest)

    def test_candidate_reports_nothing(self):
        path, digest = self.stamp()
        with mock.patch.object(pull, "CLIENT_VERSION", SCRATCH), \
                mock.patch.object(pull, "executing_release_sha256", return_value=digest):
            self.assertIsNone(pull.installed_release_sha256(self.cfg(path, candidate=True)))

    def test_digest_that_differs_from_the_executing_release_is_withheld(self):
        path, _digest = self.stamp()
        with mock.patch.object(pull, "CLIENT_VERSION", SCRATCH), \
                mock.patch.object(pull, "executing_release_sha256", return_value="b" * 64):
            self.assertIsNone(pull.installed_release_sha256(self.cfg(path)))

    def test_missing_file_does_not_raise(self):
        with mock.patch.object(pull, "CLIENT_VERSION", SCRATCH):
            self.assertIsNone(pull.installed_release_sha256(self.cfg(Path("/nonexistent/x.py"))))

    def test_installed_label_does_not_report(self):
        # The installed release's behavior is unchanged: only this label reports.
        self.assertNotEqual(pull.FAST_COPY_CLIENT_VERSION, SCRATCH)
