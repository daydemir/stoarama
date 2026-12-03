"""Synthetic resume/cursor and copy-pacing regression tests (no NAS or API writes)."""
import hashlib
import os
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

import test_stoarama_pull as base

pull = base.pull


class InventoryScanResumeTests(unittest.TestCase):
    def setUp(self):
        self.harness = base.NASPullTests()
        self.harness.setUp()
        self.addCleanup(self.harness.doCleanups)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.cfg = self.harness.config(Path(self.temp.name))
        self.inventory = pull.Inventory(self.cfg)
        self.addCleanup(self.close)
        self.pages = []
        request = mock.patch.object(pull, "request_json", side_effect=lambda *a, **kw: self.pages.append(kw["body"]) or {})
        request.start()
        self.addCleanup(request.stop)

    def close(self):
        self.inventory.close()

    def reboot(self):
        self.inventory.close()
        self.inventory = pull.Inventory(self.cfg)

    def clip(self, ident, relative, data=b"x"):
        path = self.cfg.output_dir / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        pull.write_stitch_sidecar(path, dict(clip_id=ident, recording_id=1, relative_path=relative,
                                             size_bytes=len(data), sha256=hashlib.sha256(data).hexdigest()))
        return path

    def stop_at_checkpoint(self, relative=None):
        stop = threading.Event()
        original = self.inventory._commit_scan_batch

        def checkpoint(progress=None, pending=None):
            dirs = [params[-1] for sql, params in pending or () if "SET visit=?,observed_at=?" in sql]
            original(progress, pending)
            if dirs and (relative is None or relative in dirs):
                stop.set()

        with mock.patch.object(self.inventory, "_commit_scan_batch", side_effect=checkpoint):
            self.inventory.full_scan(self.cfg, stop)

    def completed(self):
        return [page for page in self.pages if page.get("complete")]

    def states(self):
        return dict(self.inventory.db.execute("SELECT clip_id,state FROM files"))

    def test_restarts_advance_directory_cursor_and_do_not_reread_saved_sidecars(self):
        for ident, directory in enumerate(("a", "b", "c", "d"), 1):
            self.clip(ident, directory + "/clip.mp4")
        self.stop_at_checkpoint("a")
        generation = self.inventory.summary()["generation"]
        self.assertEqual(self.inventory.db.execute("SELECT count(*) FROM inventory_scan_dirs WHERE visit<>''").fetchone()[0], 2)
        self.assertFalse(self.completed())
        self.reboot()
        original = pull.stable_regular_file_bytes
        read = []

        def sidecar(path, *args, **kwargs):
            read.append(str(path.relative_to(self.cfg.output_dir)))
            return original(path, *args, **kwargs)

        with mock.patch.object(pull, "stable_regular_file_bytes", side_effect=sidecar):
            # Even a boot after every completed directory cannot restart the walk.
            for _ in range(5):
                self.stop_at_checkpoint()
                if self.completed():
                    break
                self.reboot()
        self.assertEqual(len(self.completed()), 1)
        self.assertEqual(self.completed()[0]["generation"], generation)
        self.assertEqual(set(read), {"b/clip.mp4.stoarama.json", "c/clip.mp4.stoarama.json", "d/clip.mp4.stoarama.json"})
        self.assertEqual(len(read), 3)
        self.assertEqual(self.states(), {i: "present" for i in range(1, 5)})

    def test_changed_checkpoint_reconciles_in_place_edit_removal_and_new_subtree(self):
        changed = self.clip(1, "a/changed.mp4")
        removed = self.clip(2, "a/removed.mp4")
        self.clip(3, "b/clip.mp4")
        self.stop_at_checkpoint("a")
        self.reboot()
        stamp = changed.stat()
        changed.write_bytes(b"y")
        os.utime(changed, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
        removed.unlink()
        pull.stitch_sidecar_path(removed).unlink()
        self.clip(4, "a/earlier/clip.mp4")
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "mismatch", 2: "missing", 3: "present", 4: "present"})
        self.assertEqual(len(self.completed()), 1)

    def test_corrupt_sidecar_never_promotes_missing_and_later_directories_advance(self):
        bad = self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        self.inventory.full_scan(self.cfg, threading.Event())
        self.pages.clear()
        sidecar = pull.stitch_sidecar_path(bad)
        saved = sidecar.read_bytes()
        sidecar.write_bytes(b"{broken")
        with self.assertRaisesRegex(RuntimeError, "inventory scan incomplete"):
            self.inventory.full_scan(self.cfg, threading.Event())
        self.assertFalse(self.completed())
        self.assertEqual(self.states()[1], "present")
        self.assertNotEqual(self.inventory.db.execute("SELECT visit FROM inventory_scan_dirs WHERE path='b'").fetchone()[0], "")
        self.reboot()
        sidecar.write_bytes(saved)
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(len(self.completed()), 1)
        self.assertEqual(self.states(), {1: "present", 2: "present"})

    def test_failed_directory_listing_is_not_absence_and_does_not_block_later_dirs(self):
        self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        self.inventory.full_scan(self.cfg, threading.Event())
        self.pages.clear()
        original = pull.inventory_scan_directory

        def directory(root, relative):
            if relative == "a":
                raise FileNotFoundError("entry disappeared during listing")
            return original(root, relative)

        with mock.patch.object(pull, "inventory_scan_directory", side_effect=directory):
            with self.assertRaisesRegex(RuntimeError, "inventory scan incomplete"):
                self.inventory.full_scan(self.cfg, threading.Event())
        self.assertFalse(self.completed())
        self.assertEqual(self.states(), {1: "present", 2: "present"})
        self.assertNotEqual(self.inventory.db.execute("SELECT visit FROM inventory_scan_dirs WHERE path='b'").fetchone()[0], "")
        self.reboot()
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(len(self.completed()), 1)
        self.assertEqual(self.states(), {1: "present", 2: "present"})

    def test_directory_checkpoint_rolls_back_with_uncommitted_rows(self):
        self.clip(1, "a/clip.mp4")
        # Failure after observation INSERT, before cursor UPDATE commits.
        self.inventory.db.executescript("""
            CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF visit ON inventory_scan_dirs
            WHEN NEW.path='a' BEGIN SELECT RAISE(ABORT,'synthetic cursor failure'); END;
        """)
        with self.assertRaises(sqlite3.Error):
            self.inventory.full_scan(self.cfg, threading.Event())
        self.assertFalse(self.completed())
        self.assertEqual(self.states(), {})
        self.assertEqual(self.inventory.db.execute("SELECT visit FROM inventory_scan_dirs WHERE path='a'").fetchone()[0], "")
        self.inventory.db.execute("DROP TRIGGER fail_checkpoint")
        self.inventory.db.commit()
        self.reboot()
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "present"})

    def test_mount_change_before_commit_cannot_promote_missing(self):
        path = self.clip(1, "a/clip.mp4")
        self.inventory.full_scan(self.cfg, threading.Event())
        self.pages.clear()
        path.unlink()
        pull.stitch_sidecar_path(path).unlink()
        root = pull.inventory_scan_root(self.cfg.output_dir)
        original = pull.inventory_scan_directory
        remounted = False

        def directory(*args):
            nonlocal remounted
            result = original(*args)
            remounted = True
            return result

        with mock.patch.object(pull, "inventory_scan_directory", side_effect=directory), mock.patch.object(
                pull, "inventory_scan_root", side_effect=lambda _: (root[0]+1, root[1], root[2]) if remounted else root):
            with self.assertRaisesRegex(pull.InventoryProgressError, "mount changed"):
                self.inventory.full_scan(self.cfg, threading.Event())
        self.assertFalse(self.completed())
        self.assertEqual(self.states(), {1: "present"})


class InventoryCopyPacingTests(unittest.TestCase):
    def test_copy_pacing_is_bounded_and_ends_when_copy_is_idle(self):
        stop = threading.Event()
        clock = [0.0]
        def read():
            clock[0] += 0.1
            return 42
        def wait(delay):
            clock[0] += delay
            return False
        with mock.patch.object(pull.time, "monotonic", side_effect=lambda: clock[0]), mock.patch.object(stop, "wait", side_effect=wait):
            with pull.R2_COPY_TELEMETRY.copy_activity():
                self.assertEqual(pull.inventory_paced_read(stop, read), 42)
            self.assertAlmostEqual(clock[0], 1.0)
            self.assertEqual(pull.inventory_paced_read(stop, read), 42)
            self.assertAlmostEqual(clock[0], 1.1)
        self.assertFalse(pull.R2_COPY_TELEMETRY.copy_active())

    def test_stop_interrupts_copy_pacing_and_activity_counter_unwinds(self):
        stop = threading.Event()
        stop.set()
        with mock.patch.object(pull.time, "monotonic", side_effect=(0, 0.1, 0.1)):
            with self.assertRaises(pull.InventoryScanStopped), pull.R2_COPY_TELEMETRY.copy_activity():
                pull.inventory_paced_read(stop, lambda: 1)
        self.assertFalse(pull.R2_COPY_TELEMETRY.copy_active())
