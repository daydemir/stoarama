"""Inventory-scratch release: one client-only defect fix, no widened authority.

The installed r2-copy-v8-inventory release is unchanged. The new label is a
separate immutable artifact that keeps read/copy/day-inventory/space-audit
eligibility and must never start the cleanup worker or a deletion lane.
"""
from pathlib import Path
import tempfile
import threading
import unittest
from unittest import mock

import test_stoarama_pull as base

pull = base.pull

SCRATCH = pull.NAS_INVENTORY_SCRATCH_VERSION


class InventoryScratchReleaseTests(unittest.TestCase):
    def test_label_is_distinct_from_the_installed_release(self):
        self.assertEqual(SCRATCH, "r2-copy-v8-inventory-scratch")
        self.assertEqual(pull.FAST_COPY_CLIENT_VERSION, "r2-copy-v8-inventory")
        self.assertNotEqual(SCRATCH, pull.FAST_COPY_CLIENT_VERSION)

    def test_installed_release_keeps_its_exact_behavior(self):
        # The installed label's constants must not move with this change.
        self.assertEqual(pull.NAS_RECEIPT_ONLY_VERSIONS,
                         frozenset(("r2-copy-v8-inventory-receipt", "r2-copy-v8-inventory-verify-only")))
        self.assertEqual(pull.NAS_NO_CLEANUP_WORKER_VERSIONS, pull.NAS_RECEIPT_ONLY_VERSIONS |
                         {pull.NAS_INVENTORY_SCRATCH_VERSION})
        self.assertNotIn(pull.FAST_COPY_CLIENT_VERSION, pull.NAS_NO_CLEANUP_WORKER_VERSIONS)

    def test_read_lanes_include_the_new_label(self):
        self.assertIn(SCRATCH, pull.FAST_COPY_READ_VERSIONS)
        # Day inventory and the fast-copy read lane are the two readers gated by
        # FAST_COPY_READ_VERSIONS in run().
        self.assertIn(pull.FAST_COPY_CLIENT_VERSION, pull.FAST_COPY_READ_VERSIONS)

    def test_cleanup_worker_is_never_started_for_the_new_label(self):
        with mock.patch.object(pull, "CLIENT_VERSION", SCRATCH):
            self.assertIn(pull.CLIENT_VERSION, pull.NAS_NO_CLEANUP_WORKER_VERSIONS)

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
