"""Synthetic resume/cursor and copy-pacing regression tests (no NAS or API writes)."""
import hashlib
import json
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
        original = pull.inventory_sidecar_bytes
        read = []

        def sidecar(path, *args, **kwargs):
            read.append(str(path.relative_to(self.cfg.output_dir)))
            return original(path, *args, **kwargs)

        with mock.patch.object(pull, "inventory_sidecar_bytes", side_effect=sidecar):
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

        def directory(root, relative, descriptor):
            if relative == "a":
                raise FileNotFoundError("entry disappeared during listing")
            return original(root, relative, descriptor)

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

    def test_reboot_during_validation_rechecks_previously_checked_prefix(self):
        path = self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        stop = threading.Event()
        original = self.inventory._commit_scan_batch

        def checkpoint(progress=None, pending=None):
            checked = [params[0] for sql, params in pending or () if "SET checked=1" in sql and "WHERE path=" in sql]
            original(progress, pending)
            if "a" in checked:
                stop.set()

        with mock.patch.object(self.inventory, "_commit_scan_batch", side_effect=checkpoint):
            self.inventory.full_scan(self.cfg, stop)
        generation = self.inventory.summary()["generation"]
        self.assertEqual(self.inventory.db.execute("SELECT checked FROM inventory_scan_dirs WHERE path='a'").fetchone()[0], 1)
        self.assertFalse(self.completed())
        self.reboot()
        path.unlink()
        pull.stitch_sidecar_path(path).unlink()
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "missing", 2: "present"})
        self.assertEqual(self.completed()[0]["generation"], generation)

    def test_legacy_rollback_pass_invalidates_checkpoint_even_in_same_generation(self):
        for changed_generation in (False, True):
            with self.subTest(changed_generation=changed_generation):
                # Each subtest uses a newly completed prior generation then
                # an interrupted checkpointed generation.
                self.clip(1, "a/clip.mp4")
                self.clip(2, "b/clip.mp4")
                self.stop_at_checkpoint("a")
                old_generation = self.inventory.summary()["generation"]
                generation = "scan-legacy-new-generation" if changed_generation else old_generation
                # Legacy scanner rewrites scan_pass and pass timestamp but does
                # not know inventory_scan_dirs or its checkpoint binding.
                self.inventory.db.execute("UPDATE files SET scan_pass='legacy-pass',client_updated_at='2000-01-01T00:00:00Z' WHERE clip_id=1")
                self.inventory.db.commit()
                meta = {"generation": generation, "scan_pass_started_at": pull.utc_now_precise(), "scan_completed_at": ""}
                if changed_generation:
                    meta["scan_started_at"] = pull.utc_now_precise()
                self.inventory._meta_set(meta)
                self.reboot()
                self.inventory.full_scan(self.cfg, threading.Event())
                self.assertEqual(self.states(), {1: "present", 2: "present"})
                fresh = self.completed()[-1]["generation"]
                self.assertNotEqual(fresh, generation)
                self.assertEqual(dict(self.inventory.db.execute("SELECT clip_id,seen_generation FROM files")), {1: fresh, 2: fresh})
                self.pages.clear()

    def live(self, ident, relative):
        path = self.clip(ident, relative)
        self.inventory.record_verified(dict(clip_id=ident, recording_id=1, relative_path=relative,
                                            size_bytes=1, sha256=hashlib.sha256(b"x").hexdigest()))
        return path

    def test_live_delivery_then_removal_invalidates_even_identical_fingerprint(self):
        (self.cfg.output_dir / "a").mkdir()
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("a")
        before = self.inventory.db.execute("SELECT fingerprint FROM inventory_scan_dirs WHERE path='a'").fetchone()[0]
        self.reboot()
        path = self.live(1, "a/clip.mp4")
        path.unlink()
        pull.stitch_sidecar_path(path).unlink()
        original = pull.inventory_scan_directory
        def same_tick(root, relative, descriptor):
            dirs, paths, fingerprint = original(root, relative, descriptor)
            return dirs, paths, before if relative == "a" else fingerprint
        with mock.patch.object(pull, "inventory_scan_directory", side_effect=same_tick):
            self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "missing", 2: "present"})
        self.assertEqual(len(self.completed()), 1)

    def test_legacy_live_write_without_scan_pass_or_revision_is_reconciled(self):
        (self.cfg.output_dir / "a").mkdir()
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("a")
        before = self.inventory.db.execute("SELECT fingerprint FROM inventory_scan_dirs WHERE path='a'").fetchone()[0]
        self.reboot()
        path = self.live(1, "a/clip.mp4")
        # Model a legacy client that wrote the live row but knows nothing of
        # checkpoint revisions and shut down before its first inventory pass.
        self.inventory.db.execute("UPDATE inventory_scan_dirs SET live_revision=observed_revision WHERE path='a'")
        self.inventory.db.commit()
        path.unlink()
        pull.stitch_sidecar_path(path).unlink()
        original = pull.inventory_scan_directory
        def same_tick(root, relative, descriptor):
            dirs, paths, fingerprint = original(root, relative, descriptor)
            return dirs, paths, before if relative == "a" else fingerprint
        with mock.patch.object(pull, "inventory_scan_directory", side_effect=same_tick):
            self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "missing", 2: "present"})

    def test_live_reverification_of_unchanged_present_path_is_not_marked_missing(self):
        self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("a")
        generation = self.inventory.summary()["generation"]
        self.reboot()
        # The live proof changes the DB but not the filesystem.
        self.inventory.record_verified(dict(clip_id=1, recording_id=1, relative_path="a/clip.mp4",
                                            size_bytes=1, sha256=hashlib.sha256(b"x").hexdigest()))
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "present", 2: "present"})
        self.assertEqual(self.inventory.db.execute("SELECT seen_generation FROM files WHERE clip_id=1").fetchone()[0], generation)

    def test_live_new_directory_removed_before_walk_is_reconciled(self):
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("")
        self.reboot()
        path = self.live(1, "new/clip.mp4")
        path.unlink()
        pull.stitch_sidecar_path(path).unlink()
        path.parent.rmdir()
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "missing", 2: "present"})
        self.assertEqual(len(self.completed()), 1)

    def test_changed_scratch_backing_during_metadata_only_validation_refuses_completion(self):
        self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("b")
        self.reboot()
        original = pull.inventory_scan_directory
        backing = pull.inventory_scratch_backing_fd
        switched = False
        def directory(*args):
            nonlocal switched
            result = original(*args)
            switched = True
            return result
        def verify(*args, **kwargs):
            if switched:
                raise pull.InventoryProgressError("synthetic scratch backing changed")
            return backing(*args, **kwargs)
        with mock.patch.object(pull, "inventory_scan_directory", side_effect=directory), mock.patch.object(
                pull, "inventory_scratch_backing_fd", side_effect=verify):
            with self.assertRaisesRegex(pull.InventoryProgressError, "scratch backing changed"):
                self.inventory.full_scan(self.cfg, threading.Event())
        self.assertFalse(self.completed())
        self.assertEqual(self.states(), {1: "present", 2: "present"})

    def test_queued_directory_replaced_by_regular_file_does_not_wedge_scan(self):
        path = self.live(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("")
        self.reboot()
        path.unlink()
        pull.stitch_sidecar_path(path).unlink()
        path.parent.rmdir()
        path.parent.write_bytes(b"ordinary file")
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "missing", 2: "present"})
        self.assertEqual(self.inventory.db.execute("SELECT state FROM unmatched_files WHERE relative_path='a'").fetchone()[0], "present")
        self.assertEqual(len(self.completed()), 1)

    def test_unmatched_symlinks_are_ignored_and_linked_media_is_mismatch(self):
        self.clip(1, "a/clip.mp4")
        linked = self.clip(2, "b/clip.mp4")
        self.clip(3, "c/clip.mp4")
        external = Path(self.temp.name) / "outside.mp4"
        external.write_bytes(b"x")
        linked.unlink()
        linked.symlink_to(external)
        (self.cfg.output_dir / "b/bad.mp4").symlink_to(external)
        (self.cfg.output_dir / "b/dangling").symlink_to(external.with_name("absent"))
        (self.cfg.output_dir / "a/alias.mp4").symlink_to(self.cfg.output_dir / "a/clip.mp4")
        original = pull.sha256_file_throttled_stable
        def hash_regular(path, *args, **kwargs):
            self.assertFalse(path.is_symlink(), "inventory must never hash a symlink target")
            return original(path, *args, **kwargs)
        with mock.patch.object(pull, "sha256_file_throttled_stable", side_effect=hash_regular):
            self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "present", 2: "mismatch", 3: "present"})
        self.assertEqual(self.inventory.db.execute("SELECT count(*) FROM unmatched_files WHERE state='present'").fetchone()[0], 0)
        self.assertEqual(len(self.completed()), 1)

    def test_queued_real_directory_replaced_by_symlink_is_not_traversed(self):
        path = self.live(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("")
        self.reboot()
        external = Path(self.temp.name) / "external"
        path.parent.rename(external)
        path.parent.symlink_to(external, target_is_directory=True)
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "missing", 2: "present"})
        self.assertTrue((external / "clip.mp4").is_file())
        self.assertEqual(len(self.completed()), 1)

    def test_concurrent_live_restoration_cannot_be_overwritten_by_stale_missing(self):
        path = self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("b")
        self.reboot()
        path.unlink()  # Keep sidecar, so the scan observes exact media absence.
        original = self.inventory._upsert
        injected = False
        def upsert(clip, state, *args, **kwargs):
            nonlocal injected
            if clip["clip_id"] == 1 and state == "missing" and not injected:
                injected = True
                self.live(1, "a/clip.mp4")  # Newer valid live observation.
            return original(clip, state, *args, **kwargs)
        with mock.patch.object(self.inventory, "_upsert", side_effect=upsert):
            self.inventory.full_scan(self.cfg, threading.Event())
        self.assertTrue(injected)
        self.assertTrue(path.is_file())
        self.assertEqual(self.states()[1], "present")
        self.assertEqual(self.inventory.db.execute("SELECT seen_generation FROM files WHERE clip_id=1").fetchone()[0], "live")
        self.assertEqual(len(self.completed()), 1)
        self.assertFalse(any(row["clip_id"] == 1 and row["state"] == "missing"
                             for page in self.pages for row in page.get("files", ())))
        self.assertTrue(any(page.get("generation") == "live" and any(row["clip_id"] == 1 for row in page.get("files", ()))
                            for page in self.pages[:self.pages.index(self.completed()[0])]))
        self.pages.clear()
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "present", 2: "present"})
        self.assertEqual(len(self.completed()), 1)

    def test_live_delivery_then_removal_during_rescan_is_not_scan_generation_proof(self):
        self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("b")
        self.reboot()
        (self.cfg.output_dir / "a/extra.mp4").write_bytes(b"extra")
        original = self.inventory._scan_directory_files
        injected = False
        def scan(*args, **kwargs):
            nonlocal injected
            result = original(*args, **kwargs)
            paths = args[5]
            if not injected and any(path.parent.name == "a" for path in paths):
                injected = True
                path = self.live(3, "a/new.mp4")
                path.unlink()
                pull.stitch_sidecar_path(path).unlink()
            return result
        with mock.patch.object(self.inventory, "_scan_directory_files", side_effect=scan):
            self.inventory.full_scan(self.cfg, threading.Event())
        self.assertTrue(injected)
        self.assertEqual(len(self.completed()), 1)
        self.assertEqual(self.inventory.db.execute("SELECT seen_generation FROM files WHERE clip_id=3").fetchone()[0], "live")
        self.assertFalse(any(row["clip_id"] == 3 for page in self.pages if page.get("generation", "").startswith("scan-")
                             for row in page.get("files", ())))
        self.pages.clear()
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "present", 2: "present", 3: "missing"})

    def test_final_sync_live_new_directory_stays_outside_completed_generation(self):
        self.clip(1, "a/clip.mp4")
        original = self.inventory.sync_dirty
        calls = 0
        def sync(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                path = self.live(2, "new/clip.mp4")
                path.unlink()
                pull.stitch_sidecar_path(path).unlink()
                path.parent.rmdir()
            return original(*args, **kwargs)
        with mock.patch.object(self.inventory, "sync_dirty", side_effect=sync):
            self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(len(self.completed()), 1)
        self.assertEqual(self.inventory.summary()["clips"], 1)
        self.assertEqual(self.inventory.db.execute("SELECT seen_generation FROM files WHERE clip_id=2").fetchone()[0], "live")
        self.assertFalse(any(row["clip_id"] == 2 for page in self.pages if page.get("generation", "").startswith("scan-")
                             for row in page.get("files", ())))
        self.pages.clear()
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "present", 2: "missing"})

    def test_continuous_copy_does_not_prevent_timestamped_generation_completion(self):
        self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        original = self.inventory.sync_dirty
        delivered = []
        def sync(*args, **kwargs):
            ident = 100 + len(delivered)
            delivered.append(ident)
            self.live(ident, "a/live-%d.mp4" % ident)
            return original(*args, **kwargs)
        with mock.patch.object(self.inventory, "sync_dirty", side_effect=sync):
            self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(len(self.completed()), 1)
        self.assertGreaterEqual(len(delivered), 2)
        self.assertEqual(self.inventory.summary()["clips"], 2)
        for ident in delivered:
            self.assertEqual(self.inventory.db.execute("SELECT seen_generation FROM files WHERE clip_id=?", (ident,)).fetchone()[0], "live")
        self.assertFalse(any(row["clip_id"] in delivered for page in self.pages if page.get("generation", "").startswith("scan-")
                             for row in page.get("files", ())))

    def test_live_upload_boundary_is_finite_under_concurrent_deliveries(self):
        self.live(1, "a/one.mp4")
        self.live(2, "a/two.mp4")
        delivered = []
        def publish(*args, **kwargs):
            body = kwargs["body"]
            self.pages.append(body)
            ident = 10 + len(delivered)
            if len(delivered) > 4:
                self.fail("live sync chased new copy receipts beyond its initial boundary")
            self.live(ident, "a/new-%d.mp4" % ident)
            delivered.append(ident)
            return {}
        with mock.patch.object(pull, "INVENTORY_SYNC_BATCH", 1), mock.patch.object(pull, "request_json", side_effect=publish):
            self.inventory.sync_dirty(self.cfg)
        self.assertEqual([row["clip_id"] for page in self.pages for row in page["files"]], [1, 2])
        self.assertEqual([row[0] for row in self.inventory.db.execute("SELECT clip_id FROM files WHERE dirty=1 ORDER BY clip_id")], delivered)

    def test_media_replaced_by_symlink_before_open_is_not_hashed(self):
        path = self.clip(1, "a/clip.mp4")
        outside = Path(self.temp.name) / "outside.mp4"
        outside.write_bytes(b"x")
        descriptor = pull.inventory_scan_directory_fd(self.cfg.output_dir, "a")
        self.addCleanup(os.close, descriptor)
        opened = os.open
        def replace_before_open(name, flags, *args, **kwargs):
            if name == path.name and kwargs.get("dir_fd") == descriptor:
                path.unlink()
                path.symlink_to(outside)
            return opened(name, flags, *args, **kwargs)
        with mock.patch.object(pull.os, "open", side_effect=replace_before_open):
            with self.assertRaises((OSError, pull.FileChangedDuringHash)):
                pull.sha256_file_throttled_stable(path, 0, threading.Event(), directory_fd=descriptor)
        self.assertEqual(outside.read_bytes(), b"x")

    def test_startup_live_sync_never_consumes_dirty_saved_scan_rows(self):
        self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("a")
        generation = self.inventory.summary()["generation"]
        self.assertEqual(self.inventory.db.execute("SELECT dirty FROM files WHERE clip_id=1").fetchone()[0], 1)
        self.reboot()
        self.inventory.sync_dirty(self.cfg)  # Actual inventory-loop startup.
        self.assertEqual(self.inventory.db.execute("SELECT dirty FROM files WHERE clip_id=1").fetchone()[0], 1)
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(len(self.completed()), 1)
        reported = [(page["generation"], row["clip_id"]) for page in self.pages for row in page.get("files", ())]
        self.assertIn((generation, 1), reported)
        self.assertIn((generation, 2), reported)
        self.assertNotIn(("live", 1), reported)

    def test_empty_legacy_generation_without_interval_must_rehash_on_fresh_scan(self):
        self.clip(1, "a/clip.mp4")
        self.inventory.full_scan(self.cfg, threading.Event())
        self.inventory.db.execute("UPDATE files SET seen_generation='' WHERE clip_id=1")
        self.inventory.db.commit()
        with mock.patch.object(pull, "sha256_file_throttled", wraps=pull.sha256_file_throttled) as hashed:
            self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(hashed.call_count, 1)
        self.assertEqual(self.states(), {1: "present"})

    def test_legacy_startup_consumed_dirty_scan_token_is_republished(self):
        self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("a")
        generation = self.inventory.summary()["generation"]
        # Legacy startup publishes this G row under a live envelope, then
        # clears dirty without changing the checkpoint marker.
        self.inventory.db.execute("UPDATE files SET dirty=0 WHERE clip_id=1")
        self.inventory.db.commit()
        self.reboot()
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.completed()[-1]["generation"], generation)
        self.assertTrue(any(page["generation"] == generation and any(row["clip_id"] == 1 for row in page.get("files", ()))
                            for page in self.pages))
        self.assertEqual(self.inventory.db.execute("SELECT dirty,scan_ack=seen_generation||':'||client_updated_at FROM files WHERE clip_id=1").fetchone(), (0, 1))

    def test_copy_proof_snapshot_never_consumes_later_scan_generation_token(self):
        path = self.clip(1, "a/clip.mp4")
        clip = json.loads(pull.stitch_sidecar_path(path).read_text())
        proof = self.inventory.record_copy_proof(clip, path.stat(), pull.stitch_sidecar_path(path).read_bytes())
        self.assertEqual(proof[15], "live")
        self.stop_at_checkpoint("a")
        generation = self.inventory.summary()["generation"]
        self.assertEqual(self.inventory.db.execute("SELECT dirty,seen_generation FROM files WHERE clip_id=1").fetchone(), (1, generation))
        self.inventory._mark_clean([proof])
        self.assertEqual(self.inventory.db.execute("SELECT dirty,seen_generation FROM files WHERE clip_id=1").fetchone(), (1, generation))
        self.reboot()
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertTrue(any(page["generation"] == generation and any(row["clip_id"] == 1 for row in page.get("files", ()))
                            for page in self.pages))

    def test_copy_temporary_names_and_vanishing_unmatched_do_not_wedge_scan(self):
        path = self.clip(1, "a/clip.mp4")
        files = [path.parent / ".new.mp4.r2-copy-17.part",
                 path.parent / ".new.mp4.r2-copy-sidecar-17.part",
                 path.parent / "notes.txt"]
        for f in files:
            f.write_bytes(b"scratch")
        original = pull.inventory_scan_directory
        removed = False
        def listing(root, relative, descriptor):
            nonlocal removed
            result = original(root, relative, descriptor)
            if relative == "a" and not removed:
                files[1].unlink()
                files[2].unlink()
                files[0].write_bytes(b"still growing, retained copy scratch")
                removed = True
            return result
        with mock.patch.object(pull, "inventory_scan_directory", side_effect=listing):
            self.inventory.full_scan(self.cfg, threading.Event())
        self.assertTrue(removed)
        self.assertEqual(len(self.completed()), 1)
        self.assertEqual(self.inventory.db.execute("SELECT count(*) FROM unmatched_files").fetchone()[0], 0)
        self.assertTrue(files[0].exists())

    def test_copy_scratch_removed_between_scandir_and_entry_stat_does_not_wedge(self):
        path = self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        scratch = path.parent / ".new.mp4.r2-copy-17.part"
        notes = path.parent / "notes.txt"
        scratch.write_bytes(b"partial")
        notes.write_bytes(b"notes")
        real_scandir = os.scandir
        class Snapshot:
            def __init__(self, value):
                self.value = value
            def __enter__(self):
                with real_scandir(self.value) as entries:
                    result = list(entries)
                if isinstance(self.value, int) and os.fstat(self.value).st_ino == path.parent.stat().st_ino and scratch.exists():
                    scratch.unlink()
                    notes.unlink()
                return result
            def __exit__(self, *exc):
                pass
        with mock.patch.object(pull.os, "scandir", side_effect=Snapshot):
            self.inventory.full_scan(self.cfg, threading.Event())
        self.assertFalse(scratch.exists() or notes.exists())
        self.assertEqual(len(self.completed()), 1)
        self.assertEqual(self.states(), {1: "present", 2: "present"})
        self.assertEqual(self.inventory.db.execute("SELECT count(*) FROM unmatched_files").fetchone()[0], 0)

    def test_replaced_sidecar_cannot_override_newer_live_receipt(self):
        path = self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("b")
        self.reboot()
        (path.parent / "extra").write_bytes(b"force changed visit")
        read = pull.inventory_sidecar_bytes
        changed = False
        def replace(sidecar, descriptor):
            nonlocal changed
            result = read(sidecar, descriptor)
            if sidecar == pull.stitch_sidecar_path(path) and not changed:
                changed = True
                replacement = dict(clip_id=1, recording_id=1, relative_path="a/clip.mp4",
                                   size_bytes=1, sha256=hashlib.sha256(b"y").hexdigest())
                path.write_bytes(b"y")
                pull.stitch_sidecar_path(path).unlink()
                pull.write_stitch_sidecar(path, replacement)
                self.inventory.record_verified(replacement)
            return result
        with mock.patch.object(pull, "inventory_sidecar_bytes", side_effect=replace):
            with self.assertRaisesRegex(RuntimeError, "inventory scan incomplete"):
                self.inventory.full_scan(self.cfg, threading.Event())
        self.assertTrue(changed)
        self.assertFalse(self.completed())
        self.assertEqual(self.inventory.db.execute("SELECT state,sha256,seen_generation FROM files WHERE clip_id=1").fetchone(),
                         ("present", hashlib.sha256(b"y").hexdigest(), "live"))
        self.reboot()
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "present", 2: "present"})

    def test_ancestor_symlink_after_listing_cannot_publish_wrong_path(self):
        path = self.clip(1, "a/clip.mp4")
        self.clip(2, "b/clip.mp4")
        self.stop_at_checkpoint("b")
        self.reboot()
        (path.parent / "extra.mp4").write_bytes(b"force changed visit")
        original = pull.inventory_scan_directory
        external = Path(self.temp.name) / "outside"
        moved = False
        def directory(root, relative, descriptor):
            nonlocal moved
            result = original(root, relative, descriptor)
            if relative == "a" and not moved:
                path.parent.rename(external)
                path.parent.symlink_to(external, target_is_directory=True)
                moved = True
            return result
        with mock.patch.object(pull, "inventory_scan_directory", side_effect=directory):
            with self.assertRaisesRegex(RuntimeError, "inventory scan incomplete"):
                self.inventory.full_scan(self.cfg, threading.Event())
        self.assertTrue(moved)
        self.assertFalse(self.completed())
        self.assertEqual(self.states()[1], "present") # Last valid old observation, not a completed new proof.
        self.reboot()
        self.inventory.full_scan(self.cfg, threading.Event())
        self.assertEqual(self.states(), {1: "missing", 2: "present"})
        self.assertTrue((external / "clip.mp4").is_file())
        self.assertEqual(len(self.completed()), 1)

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
