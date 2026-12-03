"""Real local locks/SQLite, synthetic media only; never production surfaces."""
import datetime
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest import mock

import test_stoarama_pull as base

pull = base.pull


def test_backing(root):
    return pull.InventoryScratchBacking(Path(root).stat().st_dev, pull.InventoryScratchFilesystem.EXT4, "56")


def _raise_oserror():
    raise OSError("synthetic cleanup failure")


def test_backing_fd(root, descriptor, device, mount_id):
    return pull.InventoryScratchBacking(device, pull.InventoryScratchFilesystem.EXT4, mount_id)


class InventoryPathIndexTests(unittest.TestCase):
    def setUp(self):
        mounted = mock.patch.object(pull, "inventory_scan_root",
            side_effect=lambda root: (root.stat().st_dev, root.stat().st_ino, "test-mount"))
        mounted.start()
        self.addCleanup(mounted.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.cfg = base.NASPullTests().config(Path(self.temp.name))

    def open_state(self, mount_id, device=None):
        """A fresh descriptor per call; the subject closes what it opens."""
        def open_identity(_root):
            descriptor = os.open(str(self.cfg.state_dir), os.O_RDONLY)
            return descriptor, (os.fstat(descriptor).st_dev if device is None else device), mount_id
        return mock.patch.object(pull, "open_directory_identity", side_effect=open_identity)

    def pinned(self, mount_id="56", device=None):
        """Patch open_directory_identity while leaving the real mount-id logic to
        the wrapped function only where it is not being overridden."""
        return self.open_state(mount_id, device)

    def rows(self, mount_id, filesystem, mount=None):
        return [(mount_id, str(mount or self.cfg.state_dir.resolve()), filesystem)]

    def test_btrfs_subvolume_qualifies_by_mount_id_not_device_number(self):
        # The production defect: a btrfs subvolume reports st_dev that no
        # mountinfo row carries. The descriptor's mount id still names the
        # disk-backed mount, so the scan must qualify instead of dying.
        with mock.patch.object(pull, "open_directory_identity", side_effect=lambda _root: (
                os.open(str(self.cfg.state_dir), os.O_RDONLY), 0x7FFF, "56")), \
                mock.patch.object(pull, "inventory_mount_rows", return_value=self.rows("56", "btrfs")):
            backing = pull.inventory_scratch_backing(self.cfg.state_dir)
        self.assertEqual(backing, pull.InventoryScratchBacking(0x7FFF, pull.InventoryScratchFilesystem.BTRFS, "56"))

    def test_backing_requires_positive_disk_filesystem_and_capacity(self):
        for fs in ("btrfs", "ext4", "xfs", "tmpfs", "ramfs", "overlay", "unknown"):
            with self.subTest(fs=fs), self.open_state("56"), \
                    mock.patch.object(pull, "inventory_mount_rows", return_value=self.rows("56", fs)):
                if fs in ("btrfs", "ext4", "xfs"):
                    self.assertEqual(pull.inventory_scratch_backing(self.cfg.state_dir).filesystem.value, fs)
                else:
                    with self.assertRaisesRegex(pull.InventoryProgressError, "disk-backed storage"):
                        pull.inventory_scratch_backing(self.cfg.state_dir)
        with mock.patch.object(pull, "open_directory_identity", return_value=(
                os.open(str(self.cfg.state_dir), os.O_RDONLY), 0x7FFF, "56")), \
                mock.patch.object(pull, "inventory_mount_rows", return_value=self.rows("56", "ext4")), \
                mock.patch.object(pull.os, "fstatvfs", return_value=SimpleNamespace(f_bavail=0, f_frsize=4096)):
            with self.assertRaisesRegex(pull.InventoryProgressError, "reserve"):
                pull.inventory_scratch_backing(self.cfg.state_dir)

    def test_unidentified_mount_refusals_name_bounded_non_secret_facts(self):
        with self.open_state("56"), mock.patch.object(pull, "inventory_mount_rows", return_value=[]):
            with self.assertRaisesRegex(pull.InventoryProgressError, 'mount id is absent') as absent:
                pull.inventory_scratch_backing(self.cfg.state_dir)
        self.assertIn('"mount_id": "56"', str(absent.exception))
        outside = Path(self.temp.name) / "elsewhere"
        outside.mkdir()
        with self.open_state("56"), \
                mock.patch.object(pull, "inventory_mount_rows", return_value=self.rows("56", "btrfs", mount=outside)):
            with self.assertRaisesRegex(pull.InventoryProgressError, "does not contain its directory"):
                pull.inventory_scratch_backing(self.cfg.state_dir)
        with mock.patch.object(pull, "open_directory_identity",
                               side_effect=pull.InventoryProgressError("inventory scratch mount identity is unavailable")):
            with self.assertRaisesRegex(pull.InventoryProgressError, "identity is unavailable"):
                pull.inventory_scratch_backing(self.cfg.state_dir)

    def test_mountinfo_reader_is_bounded_and_rejects_short_rows(self):
        with mock.patch.object(pull, "INVENTORY_MOUNTINFO_MAX_BYTES", 8), \
                mock.patch("builtins.open", mock.mock_open(read_data=b"1 0 0:1 / / rw - btrfs x rw\n")):
            with self.assertRaisesRegex(pull.InventoryProgressError, "exceeds its bound"):
                pull.inventory_mount_rows()
        with mock.patch("builtins.open", mock.mock_open(read_data=b"1 0 0:1 / / rw\n")):
            with self.assertRaisesRegex(pull.InventoryProgressError, "metadata invalid"):
                pull.inventory_mount_rows()

    def test_index_pins_the_validated_descriptor_through_creation_and_use(self):
        # The tempdir and SQLite file must be created through the SAME validated
        # fd, so a remount of the state path between validation and creation
        # cannot redirect work; closing it only happens at exit.
        opened = {}
        real_open = pull.open_directory_identity

        def record(root):
            descriptor = os.open(str(self.cfg.state_dir), os.O_RDONLY)
            opened["fd"] = descriptor
            return descriptor, os.fstat(descriptor).st_dev, "56"

        with mock.patch.object(pull, "open_directory_identity", side_effect=record), \
                mock.patch.object(pull, "inventory_scratch_path_now", side_effect=lambda root, backing: backing), \
                mock.patch.object(pull, "inventory_mount_rows", return_value=self.rows("56", "ext4")):
            with pull.InventoryPathIndex(self.cfg) as index:
                os.fstat(opened["fd"])  # still open mid-pass
                index.add("a")
                index.checkpoint()
        # After exit the pinned descriptor is closed and the scratch is gone.
        self.assertRaises(OSError, os.fstat, opened["fd"])
        self.assertEqual(list(self.cfg.state_dir.glob("inventory-paths-*")), [])

    def test_overmount_at_same_path_refuses_before_commit(self):
        """Model the old and new mount at one path.

        The pinned descriptor still resolves the ORIGINAL mount, so the
        descriptor-only check passes; the configured path now resolves the NEW
        mount. Writes must not be committed against the old mount, so the
        checkpoint refuses before commit.
        """
        device, filesystem = Path(self.cfg.state_dir).stat().st_dev, pull.InventoryScratchFilesystem.EXT4
        old = pull.InventoryScratchBacking(device, filesystem, "56")
        new = pull.InventoryScratchBacking(device, filesystem, "57")
        # fd check (pinned) always sees the old mount; path check sees old then new.
        fd_side = [old, old]
        state = {"seen": 0}
        def path_side(root, backing):
            state["seen"] += 1
            return old if state["seen"] == 1 else new
        committed = []
        with mock.patch.object(pull, "inventory_scratch_backing_fd", side_effect=fd_side), \
                mock.patch.object(pull, "inventory_scratch_path_now", side_effect=path_side), \
                self.open_state("56"), \
                mock.patch.object(pull, "inventory_mount_rows", return_value=self.rows("56", "ext4")):
            with pull.InventoryPathIndex(self.cfg) as index:
                class CountingDB:
                    def __init__(self, db):
                        self.db = db

                    def __getattr__(self, name):
                        return getattr(self.db, name)

                    def commit(self):
                        committed.append(True)
                        self.db.commit()

                index.db = CountingDB(index.db)
                # The configured path is re-verified before a write, so the
                # overmount is refused there, before any commit.
                with self.assertRaisesRegex(pull.InventoryProgressError, "different mount"):
                    index.add("a")
        self.assertEqual(committed, [], "checkpoint committed after an overmount")

    def test_replaced_mount_id_on_the_pinned_descriptor_refuses_checkpoint(self):
        device, filesystem = Path(self.cfg.state_dir).stat().st_dev, pull.InventoryScratchFilesystem.EXT4
        old = pull.InventoryScratchBacking(device, filesystem, "56")
        new = pull.InventoryScratchBacking(device, filesystem, "57")
        # enter: fd=old, path=old; add: require_path_mount fd=new -> refused.
        with mock.patch.object(pull, "inventory_scratch_backing_fd", side_effect=[old, new]), \
                mock.patch.object(pull, "inventory_scratch_path_now", side_effect=lambda root, backing: backing), \
                self.open_state("56"), \
                mock.patch.object(pull, "inventory_mount_rows", return_value=self.rows("56", "ext4")):
            with pull.InventoryPathIndex(self.cfg) as index:
                # The pinned descriptor itself now reports a different mount.
                with self.assertRaisesRegex(pull.InventoryProgressError, "backing changed"):
                    index.checkpoint()

    def test_descriptor_is_closed_even_when_a_cleanup_callback_raises(self):
        """The pinned fd is owned by the stack before later cleanups, so an
        injected cleanup OSError still closes it (ExitStack runs all callbacks)."""
        held = {}
        real_open = pull.open_directory_identity

        def record(root):
            fd, device, mount_id = real_open(root)
            held["fd"] = fd
            return fd, device, mount_id

        backing = test_backing(self.cfg.state_dir)
        with mock.patch.object(pull, "open_directory_identity", side_effect=record), \
                mock.patch.object(pull, "inventory_scratch_backing_fd", return_value=backing), \
                mock.patch.object(pull, "inventory_scratch_path_now", side_effect=lambda root, b: b), \
                mock.patch.object(pull, "inventory_scratch_backing", return_value=backing):
            with self.assertRaises(OSError):
                with pull.InventoryPathIndex(self.cfg) as index:
                    # A later cleanup callback fails: the descriptor callback must
                    # still run because ExitStack executes every callback.
                    index.resources.callback(_raise_oserror)
        self.assertRaises(OSError, os.fstat, held["fd"])

    def test_overmount_is_refused_before_a_write(self):
        """The configured path is verified before every write, not just at checkpoint."""
        device, filesystem = Path(self.cfg.state_dir).stat().st_dev, pull.InventoryScratchFilesystem.EXT4
        old = pull.InventoryScratchBacking(device, filesystem, "56")
        new = pull.InventoryScratchBacking(device, filesystem, "57")
        state = {"seen": 0}
        def path_side(root, backing):
            state["seen"] += 1
            return old if state["seen"] == 1 else new
        with mock.patch.object(pull, "inventory_scratch_backing_fd", side_effect=[old, old]), \
                mock.patch.object(pull, "inventory_scratch_path_now", side_effect=path_side), \
                self.open_state("56"), \
                mock.patch.object(pull, "inventory_mount_rows", return_value=self.rows("56", "ext4")):
            with pull.InventoryPathIndex(self.cfg) as index:
                with self.assertRaisesRegex(pull.InventoryProgressError, "before a write"):
                    index.add("a")
                self.assertEqual(index.db.execute("SELECT count(*) FROM paths").fetchone()[0], 0)

    def test_index_matches_set_for_duplicates_unicode_and_uncommitted_tail(self):
        paths = ["a.mp4", "a.mp4", "A.mp4", "Česká/clip.mp4", "long/" + "x"*400,
            "surrogate/\udcff.mp4", "surrogate/\ud800.mp4", "nul/\0.mp4"] * 47
        with mock.patch.object(pull, "inventory_scratch_backing_fd", side_effect=test_backing_fd), \
                mock.patch.object(pull, "inventory_scratch_path_now", side_effect=lambda root, backing: backing), \
                mock.patch.object(pull, "open_directory_identity", side_effect=lambda r: (os.open(str(r), os.O_RDONLY), Path(r).stat().st_dev, "56")):
            with pull.InventoryPathIndex(self.cfg) as index:
                expected = set()
                for path in paths:
                    expected.add(path);index.add(path)
                for path in expected | {"missing.mp4", "česká/clip.mp4"}:
                    self.assertEqual(path in index, path in expected)
                self.assertEqual(index.db.execute("SELECT count(*) FROM paths").fetchone()[0], len(expected))
                self.assertEqual(index.db.execute("PRAGMA cache_size").fetchone()[0], -2048)
                index.checkpoint()
        self.assertEqual(list(self.cfg.state_dir.glob("inventory-paths-*")), [])

    def test_backing_change_and_database_errors_do_not_complete_a_scan(self):
        body = b"synthetic"
        clip = dict(clip_id=1, recording_id=1, relative_path="recordings/clip.mp4", size_bytes=len(body),
            sha256=hashlib.sha256(body).hexdigest())
        path = self.cfg.output_dir / clip["relative_path"]
        path.parent.mkdir();path.write_bytes(body);pull.write_stitch_sidecar(path, clip)
        original_connect = sqlite3.connect
        for operation in ("insert", "commit", "lookup"):
            with self.subTest(operation=operation):
                inventory = pull.Inventory(self.cfg)
                self.addCleanup(inventory.close)
                pages = []
                def connect(filename, *args, **kwargs):
                    db = original_connect(filename, *args, **kwargs)
                    if Path(filename).name != "paths.sqlite3": return db
                    proxy = mock.Mock(wraps=db)
                    def execute(sql, params=()):
                        if (operation == "insert" and sql.startswith("INSERT")) or (operation == "lookup" and sql.startswith("SELECT 1")):
                            raise sqlite3.OperationalError("synthetic storage failure")
                        return db.execute(sql, params)
                    proxy.execute.side_effect = execute
                    if operation == "commit": proxy.commit.side_effect = sqlite3.OperationalError("synthetic commit failure")
                    return proxy
                with mock.patch.object(pull, "inventory_scratch_backing_fd", side_effect=test_backing_fd), \
                mock.patch.object(pull, "inventory_scratch_path_now", side_effect=lambda root, backing: backing), \
                mock.patch.object(pull, "open_directory_identity", side_effect=lambda r: (os.open(str(r), os.O_RDONLY), Path(r).stat().st_dev, "56")), \
                        mock.patch.object(pull.sqlite3, "connect", side_effect=connect), \
                        mock.patch.object(pull, "request_json", side_effect=lambda *a, **k: pages.append(k["body"]) or {}):
                    with self.assertRaises((sqlite3.Error, pull.InventoryProgressError)):
                        inventory.full_scan(self.cfg, threading.Event())
                self.assertFalse(any(page.get("complete") is True for page in pages))
                self.assertIsNone(inventory.summary()["scan_completed_at"])
                self.assertEqual(list(self.cfg.state_dir.glob("inventory-paths-*")), [])

    def test_accepted_sidecar_path_stays_linked_after_later_hash_failure(self):
        body = b"synthetic"
        clip = dict(clip_id=1, recording_id=1, relative_path="recordings/clip.mp4", size_bytes=len(body),
            sha256=hashlib.sha256(body).hexdigest())
        path = self.cfg.output_dir / clip["relative_path"]
        path.parent.mkdir();path.write_bytes(body);pull.write_stitch_sidecar(path, clip)
        inventory = pull.Inventory(self.cfg)
        self.addCleanup(inventory.close)
        with mock.patch.object(pull,"inventory_scratch_backing_fd",side_effect=test_backing_fd), \
                mock.patch.object(pull,"inventory_scratch_path_now",side_effect=lambda root, backing: backing), \
                mock.patch.object(pull,"open_directory_identity",side_effect=lambda r: (os.open(str(r), os.O_RDONLY), Path(r).stat().st_dev, "56")), \
                mock.patch.object(pull,"sha256_file_throttled_stable",side_effect=OSError("synthetic I/O")), \
                mock.patch.object(pull,"request_json",return_value={}):
            with self.assertRaisesRegex(RuntimeError,"inventory scan incomplete"):
                inventory.full_scan(self.cfg,threading.Event())
        self.assertEqual(inventory.db.execute("SELECT count(*) FROM unmatched_files").fetchone()[0],0)
        self.assertIsNone(inventory.summary()["scan_completed_at"])


class ProofInventoryAdmissionTests(unittest.TestCase):
    def cfg(self):
        return SimpleNamespace(stitch_proof_enabled=True)

    def stop(self, lifetime=60):
        task = dict(expires_at=(datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=lifetime)).isoformat())
        return pull.StitchStop(self.cfg(), threading.Event(), task, pull.StitchRunKind.PROOF)

    def test_original_deadline_is_not_extended_by_checkpoint_refresh(self):
        stop = self.stop()
        deadline = stop.deadline_ns
        with mock.patch.object(pull, "stitch_resources"), mock.patch.object(pull, "stitch_proof_space"), \
                mock.patch.object(pull, "stitch_proof_checkpoint"):
            stop.task["expires_at"] = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=2)).isoformat()
            stop.refresh()
        self.assertEqual(stop.deadline_ns, deadline)
        with mock.patch.object(pull.time, "monotonic_ns", return_value=deadline):
            self.assertTrue(stop.is_set())
        self.assertEqual(stop.reason, "proof deadline reached")

    def test_inventory_and_native_sections_cannot_overlap(self):
        lock = threading.RLock()
        scan_entered, release_scan, native_entered, release_native, scan_again = [threading.Event() for _ in range(5)]
        errors = []
        def scan():
            with lock:
                scan_entered.set()
                if not release_scan.wait(3): errors.append("scan barrier timed out")
        def proof():
            try:
                with pull.stitch_proof_activity(SimpleNamespace(activity_lock=lock), self.stop(90)):
                    native_entered.set()
                    if not release_native.wait(3): errors.append("native barrier timed out")
            except Exception as exc: errors.append(type(exc).__name__)
        def later_scan():
            with lock: scan_again.set()
        first, native, later = threading.Thread(target=scan), threading.Thread(target=proof), threading.Thread(target=later_scan)
        first.start()
        try:
            self.assertTrue(scan_entered.wait(1));native.start()
            self.assertFalse(native_entered.is_set())
            release_scan.set();self.assertTrue(native_entered.wait(1))
            later.start();self.assertFalse(scan_again.is_set())
            release_native.set();self.assertTrue(scan_again.wait(1))
        finally:
            release_scan.set();release_native.set()
            for thread in (first,native,later):
                if thread.ident is not None: thread.join(3)
        self.assertEqual(errors, [])

    def test_near_expiry_acquisition_releases_without_entering_native(self):
        stop = self.stop()
        clock = [stop.deadline_ns - 1]
        lock = mock.Mock()
        def acquired(**kwargs): clock[0] = stop.deadline_ns;return True
        lock.acquire.side_effect = acquired
        with mock.patch.object(pull.time, "monotonic_ns", side_effect=lambda:clock[0]):
            with self.assertRaisesRegex(pull.StitchHold, "deadline"):
                with pull.stitch_proof_activity(SimpleNamespace(activity_lock=lock), stop): self.fail("native entered")
        lock.release.assert_called_once()

    def test_cancellation_while_waiting_does_not_release_another_owner(self):
        stop = self.stop()
        lock = mock.Mock()
        def refused(**kwargs): stop.stop.set();return False
        lock.acquire.side_effect = refused
        with self.assertRaises(pull.StitchHold):
            with pull.stitch_proof_activity(SimpleNamespace(activity_lock=lock), stop): self.fail("native entered")
        lock.release.assert_not_called()

    def test_cold_tool_cache_cannot_start_with_expired_original_budget(self):
        stop = self.stop()
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.sys, "platform", "linux"), \
                mock.patch("platform.machine", return_value="x86_64"), \
                mock.patch.object(pull.time, "monotonic_ns", return_value=stop.deadline_ns), \
                mock.patch.object(pull.time, "monotonic", return_value=stop.deadline), \
                mock.patch.object(pull, "stitch_proof_request") as request:
            with self.assertRaises(pull.BenchmarkError):
                pull.stitch_v85r_tools(SimpleNamespace(state_dir=Path(tmp)), stop.deadline, stop)
        request.assert_not_called()

    def test_cold_capability_response_cannot_refresh_expired_budget(self):
        stop = self.stop()
        clock = [stop.deadline_ns - 10_000_000]
        def capability(*args, **kwargs):
            self.assertLessEqual(kwargs["timeout"], .1)
            clock[0] = stop.deadline_ns
            return {}
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.sys, "platform", "linux"), \
                mock.patch("platform.machine", return_value="x86_64"), \
                mock.patch.object(pull.time, "monotonic_ns", side_effect=lambda:clock[0]), \
                mock.patch.object(pull.time, "monotonic", side_effect=lambda:clock[0]/10**9), \
                mock.patch.object(pull, "stitch_proof_request", side_effect=capability), \
                mock.patch.object(pull.urllib.request, "urlopen") as download:
            with self.assertRaises(pull.BenchmarkError):
                pull.stitch_v85r_tools(SimpleNamespace(state_dir=Path(tmp)), stop.deadline, stop)
        download.assert_not_called()

    def test_setup_uses_original_deadline_and_releases_lock_after_expiry(self):
        stop = self.stop(90)
        stop.task.update(plan_sha256="a"*64, plan=dict(output_folder="proof"))
        clock = [stop.deadline_ns - 10**9]
        lock = threading.RLock()
        with tempfile.TemporaryDirectory() as tmp:
            cfg = SimpleNamespace(output_dir=Path(tmp))
            def tools(cfg, deadline, actual_stop):
                self.assertIs(actual_stop, stop)
                self.assertEqual(deadline, stop.deadline)
                self.assertTrue(lock._is_owned())
                clock[0] = stop.deadline_ns
                return {}
            with mock.patch.object(pull.time,"monotonic_ns",side_effect=lambda:clock[0]), \
                    mock.patch.object(pull.time,"monotonic",side_effect=lambda:clock[0]/10**9), \
                    mock.patch.object(pull,"stitch_resources"), \
                    mock.patch.object(pull.NAS_MEDIA_FENCE,"wait_maintenance",return_value=True), \
                    mock.patch.object(pull,"request_json",return_value=stop.task), \
                    mock.patch.object(pull,"stitch_proof_check"), mock.patch.object(pull,"StitchStop",return_value=stop), \
                    mock.patch.object(pull,"stitch_proof_client"), mock.patch.object(pull,"stitch_proof_space"), \
                    mock.patch.object(pull,"StitchProofDirectory"), mock.patch.object(stop,"refresh"), \
                    mock.patch.object(pull,"stitch_corpus"), mock.patch.object(pull,"stitch_v85r_tools",side_effect=tools), \
                    mock.patch.object(pull,"stitch_build") as build, mock.patch.object(pull,"log"):
                with self.assertRaisesRegex(pull.StitchHold,"deadline"):
                    pull.stitch_proof_once(cfg,SimpleNamespace(activity_lock=lock),threading.Event())
            self.assertFalse(lock._is_owned())
            build.assert_not_called()

    def test_preserved_receipt_transport_does_not_hold_scan_lock(self):
        stop = self.stop(90)
        stop.task.update(plan_sha256="a"*64, plan=dict(output_folder="proof",clips=[]))
        output = dict(relative_path="proof/proof.mp4",size_bytes=1,sha256="b"*64)
        receipt = dict(plan_sha256="a"*64,run=dict(id="synthetic"),client_artifact_sha256="c"*64,
            result=dict(outputs=[output]))
        lock = threading.RLock()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp);(root/"proof").mkdir()
            path = root/"proof/receipt.json.gz";path.write_bytes(b"synthetic")
            cfg = SimpleNamespace(output_dir=root,runtime_file=root/"runtime.json")
            def emit(*args): self.assertFalse(lock._is_owned())
            with mock.patch.object(pull,"stitch_resources"), \
                    mock.patch.object(pull.NAS_MEDIA_FENCE,"wait_maintenance",return_value=True), \
                    mock.patch.object(pull,"request_json",return_value=stop.task), \
                    mock.patch.object(pull,"stitch_proof_check"), mock.patch.object(pull,"StitchStop",return_value=stop), \
                    mock.patch.object(pull,"stitch_proof_client"), mock.patch.object(pull,"stitch_proof_space"), \
                    mock.patch.object(pull,"StitchProofDirectory"), \
                    mock.patch.object(pull,"confined_regular_file",return_value=(path,path.stat())), \
                    mock.patch.object(pull,"stitch_proof_unpack",return_value=receipt), \
                    mock.patch.object(pull,"stitch_proof_pipeline"), mock.patch.object(pull,"stitch_hash"), \
                    mock.patch.object(pull,"read_json",return_value=dict(boot_id="synthetic")), \
                    mock.patch.object(pull,"stitch_proof_emit",side_effect=emit):
                self.assertEqual(pull.stitch_proof_once(cfg,SimpleNamespace(activity_lock=lock),threading.Event()),60)


if __name__ == "__main__": unittest.main()
