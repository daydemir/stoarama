import importlib.util
import contextlib
import gzip
import hashlib
import io
import json
import fcntl
import os
import resource
import socket
import sqlite3
import tempfile
import threading
import datetime
import signal
import shutil
import subprocess
import sys
import time
import unittest
import urllib.error
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

MODULE_PATH = Path(__file__).with_name("stoarama_pull.py")
SPEC = importlib.util.spec_from_file_location("stoarama_pull", MODULE_PATH)
pull = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pull)


class NASPullTests(unittest.TestCase):
    def setUp(self):
        mounted = mock.patch.object(pull, "inventory_scan_root",
            side_effect=lambda root: (root.stat().st_dev, root.stat().st_ino, "test-mount"))
        mounted.start()
        self.addCleanup(mounted.stop)
        disk = mock.patch.object(pull, "inventory_scratch_backing_fd",
            side_effect=lambda root, fd, device, mount_id: pull.InventoryScratchBacking(device, pull.InventoryScratchFilesystem.EXT4, mount_id))
        disk.start()
        self.addCleanup(disk.stop)
        def open_identity(root):
            descriptor = os.open(str(root), os.O_RDONLY)
            return descriptor, os.fstat(descriptor).st_dev, "56"
        identity = mock.patch.object(pull, "open_directory_identity", side_effect=open_identity)
        identity.start()
        self.addCleanup(identity.stop)
        pathnow = mock.patch.object(pull, "inventory_scratch_path_now",
                                    side_effect=lambda root, backing: backing)
        pathnow.start()
        self.addCleanup(pathnow.stop)

    def config(self, root, dry_run=False):
        state = root / "state"
        clips = root / "clips"
        state.mkdir()
        clips.mkdir()
        (state / "client.lock").touch()
        return SimpleNamespace(
            api_base="https://stoarama.test/api/v1",
            api_key="sir_test",
            origin="https://stoarama.test",
            output_dir=clips,
            state_dir=state,
            progress_file=state / "progress.json",
            legacy_progress_file=state / "cursor.json",
            runtime_file=state / "runtime.json",
            outage_file=state / "outage.json",
            capacity_file=state / "capacity.json",
            inventory_file=state / "inventory.sqlite3",
            listing_enabled=threading.Event(),
            current_file=state / "stoarama_pull.py",
            candidate_file=state / "stoarama_pull.candidate.py",
            previous_file=state / "stoarama_pull.previous.py",
            lock_file=state / "client.lock",
            update_manifest_url="https://stoarama.test/nas/download/latest.json",
            download_workers=12,
            poll_interval_sec=10,
            inventory_scan_interval_sec=86400,
            inventory_scan_delay_ms=0,
            inventory_hash_mbps=1000,
            min_free_bytes=100,
            dry_run=dry_run,
            stitch_switches=pull.StitchSwitches(),
            stitch_enabled=False,
            stitch_proof_enabled=False,
            stitch_delete_enabled=False,
            is_candidate=False,
        )

    def certify_media_canary(self, *args, **kwargs):
        with mock.patch.object(pull.os.path, "ismount", return_value=True):
            return pull.certify_media_canary(*args, **kwargs)

    def run_mocked_v1_stitch(self, cfg, generations, validate_run=None, validate_clip=None):
        """Run the complete worker path for current v1 timestamp provenance."""
        start = datetime.datetime(2026, 8, 10, 8, tzinfo=datetime.timezone.utc)
        attempt = "123e4567-e89b-12d3-a456-426614174099"
        contract = {
            "version": 1, "mode": "muxed_source_copy", "audio_selection": "first_optional",
            "tracks": [{"stream_index": 0, "media_type": "video", "time_base_num": 1,
                        "time_base_den": 30, "first_timestamp": 0, "last_timestamp": 29,
                        "last_duration": 1, "unit_count": 30,
                        "codec_signature_sha256": "c" * 64}],
        }
        timeline = {"frame_count": 30, "first_timestamp": 0, "last_timestamp": 29,
                    "last_duration_timestamp": 1, "time_base_numerator": 1,
                    "time_base_denominator": 30, "duplicate_timestamp_count": 0,
                    "non_monotonic_step_count": 0, "discontinuous_step_count": 0}
        frozen, local, paths = [], [], []
        for index, generation in enumerate(generations):
            content = ("v1-clip-%d" % index).encode()
            path = cfg.output_dir / ("recordings/v1-%d.mp4" % index)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
            clip_start = start + datetime.timedelta(seconds=index)
            clip_end = clip_start + datetime.timedelta(seconds=1)
            item = {
                "ordinal": index + 1, "clip_id": index + 1, "recording_id": 7,
                "recording_job_id": 9, "relative_path": "recordings/v1-%d.mp4" % index,
                "size_bytes": len(content), "sha256": hashlib.sha256(content).hexdigest(),
                "clip_start_at": clip_start.isoformat().replace("+00:00", "Z"),
                "clip_end_at": clip_end.isoformat().replace("+00:00", "Z"),
                "capture_generation": generation, "capture_sequence": index + 1,
                "capture_attempt_id": attempt, "timestamp_contract_version": "continuous-source-pts-v1",
                "timestamp_contract_status": "per_clip_probe_complete", "timestamp_contract_reason": "",
                "timestamp_contract_sha256": pull.timestamp_contract_hash(contract),
            }
            frozen.append(item)
            local.append({**item, "clip_start_at": clip_start, "clip_end_at": clip_end,
                          "sidecar_sha256": "b" * 64, "timestamp_contract": contract})
            paths.append(path)
        task = {
            "task_id": 90, "claim_token": "claim", "recording_id": 7, "recording_job_id": 9,
            "policy_version": "native-window-v1", "window_start_at": frozen[0]["clip_start_at"],
            "window_end_at": frozen[-1]["clip_end_at"],
            "clip_manifest_sha256": pull.native_stitch_manifest_hash(frozen), "clips": frozen,
            "inventory_generation": "generation", "inventory_digest": "d" * 64,
            "inventory_completed_at": "2026-08-10T21:00:00Z",
        }
        completed = []
        def request(_cfg, _method, endpoint, body=None, **_kwargs):
            if endpoint.endswith("/complete"):
                completed.append(body["report"])
            return {"ok": True}
        probe = {"stable_signature_v1": {"schema_version": 1, "format_name": "mov,mp4",
                                         "streams": [{"codec_type": "video", "codec_name": "h264"}]}}
        if validate_run is None:
            validate_run = lambda *_args: "lossless_concat_decode_passed"
        if validate_clip is None:
            validate_clip = lambda *_args: None
        summary = {"generation": "generation", "digest": "d" * 64,
                   "scan_completed_at": "2026-08-10T21:00:00Z"}
        with mock.patch.object(pull, "open_certification_inventory", return_value=(SimpleNamespace(close=lambda: None), summary)), \
             mock.patch.object(pull, "collect_certification_candidates", return_value=local), \
             mock.patch.object(pull, "check_native_stitch_delivery", return_value=False), \
             mock.patch.object(pull, "recompute_timestamp_contract", return_value=(contract, {"video": timeline, "_video_frames": []})), \
             mock.patch.object(pull, "native_stitch_video_edge_frames", return_value={"first": [], "last": []}), \
             mock.patch.object(pull, "probe_native_media_cancellable", return_value=probe), \
             mock.patch.object(pull, "strict_decode_media_cancellable", side_effect=lambda *args, **_kwargs: validate_clip(*args)), \
             mock.patch.object(pull, "validate_native_run_cancellable", side_effect=lambda _tool_paths, *args, **_kwargs: validate_run(paths, *args)), \
             mock.patch.object(pull, "media_tool_version_cancellable", return_value="tool test"), \
             mock.patch.object(pull, "request_json", side_effect=request):
            self.assertTrue(pull._run_native_stitch_task(
                cfg, None, None, threading.Event(), threading.Event(), task,
                datetime.datetime.now(datetime.timezone.utc), time.monotonic() + 60, "ffmpeg", "ffprobe"))
        return completed[-1], paths

    def media_tools(self, root):
        log_path = root / "ffmpeg.log"
        ffprobe = root / "ffprobe"
        ffmpeg = root / "ffmpeg"
        ffprobe.write_text(
            """#!/usr/bin/env python3
import json,sys
if '-version' in sys.argv:
    print('ffprobe test-1')
else:
    print(json.dumps({'format':{'format_name':'mov,mp4','duration':'60.0','start_time':'0.0'},'streams':[{'index':0,'codec_type':'video','codec_name':'h264','codec_tag_string':'avc1','profile':'High','level':40,'pix_fmt':'yuv420p','width':1920,'height':1080,'sample_aspect_ratio':'1:1','time_base':'1/90000','avg_frame_rate':'30/1','r_frame_rate':'30/1','extradata_hash':'SHA256:video','disposition':{'default':1}},{'index':1,'codec_type':'audio','codec_name':'aac','codec_tag_string':'mp4a','sample_rate':'48000','channels':2,'channel_layout':'stereo','time_base':'1/48000','extradata_hash':'SHA256:audio','disposition':{'default':1}}]}))
""",
            encoding="utf-8",
        )
        ffmpeg.write_text(
            """#!/usr/bin/env python3
import os,sys
if '-version' in sys.argv:
    print('ffmpeg test-1')
    raise SystemExit(0)
with open(%r,'a',encoding='utf-8') as out:
    out.write('\\0'.join(sys.argv[1:])+'\\n')
if '-c' in sys.argv and sys.argv[sys.argv.index('-c')+1] == 'copy':
    with open(sys.argv[-1],'wb') as out:
        out.write(b'stitched')
""" % str(log_path),
            encoding="utf-8",
        )
        ffprobe.chmod(0o755)
        ffmpeg.chmod(0o755)
        return ffmpeg, ffprobe, log_path

    def seed_certification_window(self, cfg, count=2):
        inventory = pull.Inventory(cfg)
        inventory._meta_set({
            "generation": "completed-generation",
            "scan_started_at": "2026-08-10T00:00:00Z",
            "scan_completed_at": "2026-08-10T01:00:00Z",
            "scan_pass_started_at": "2026-08-10T00:00:00Z",
            "scan_rows_visited": str(count), "scan_rows_skipped": "0",
            "scan_skip_reasons": "{}", "digest": "d" * 64,
        })
        paths = []
        for index in range(count):
            content = ("native-%d" % index).encode("utf-8")
            clip = {
                "clip_id": index + 1, "recording_id": 77, "recording_job_id": 900,
                "relative_path": "recordings/%d.mp4" % (index + 1),
                "size_bytes": len(content), "sha256": hashlib.sha256(content).hexdigest(),
                "capture_generation": "gen-1", "capture_sequence": index,
                "clip_start_at": "2026-08-10T%02d:00:00Z" % index,
                "clip_end_at": "2026-08-10T%02d:01:00Z" % index,
            }
            path = cfg.output_dir / clip["relative_path"]
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
            pull.write_stitch_sidecar(path, clip)
            file_stat = path.stat()
            inventory._upsert(
                clip, "present", "2026-08-10T01:00:00Z", file_stat.st_mtime_ns,
                "completed-generation", file_identity=(file_stat.st_ctime_ns, file_stat.st_ino, file_stat.st_dev),
            )
            paths.append(path)
        inventory.close()
        return paths

    def test_relative_path_is_required_and_confined(self):
        self.assertEqual(pull.valid_relative_path({"clip_id": 1, "relative_path": "a/b.mp4"}), Path("a/b.mp4"))
        for value in ("", "../x", "a/../x", "a\\b", "joined", "joined/x.mp4"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                pull.valid_relative_path({"clip_id": 1, "relative_path": value})
        for value in ("joined-other/x.mp4", "Joined/x.mp4", "raw/joined/x.mp4"):
            with self.subTest(value=value):
                self.assertEqual(str(pull.valid_relative_path({"clip_id": 1, "relative_path": value})), value)

    def test_raw_tree_prunes_only_top_level_joined_and_fails_walk_errors(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            for relative in (
                "joined/hidden.mp4", "joined/hidden.mp4.stoarama.json",
                "#recycle/retained.mp4", "#recycle/retained.mp4.stoarama.json",
                "joined-other/visible.mp4", "raw/joined/visible.mp4",
            ):
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"x")
            self.assertEqual(
                sorted(str(path.relative_to(root)) for path in pull.walk_raw_files(root)),
                ["joined-other/visible.mp4", "raw/joined/visible.mp4"],
            )
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            visible = root / "Joined" / "visible.mp4"
            visible.parent.mkdir()
            visible.write_bytes(b"x")
            self.assertEqual(
                [str(path.relative_to(root)) for path in pull.walk_raw_files(root)],
                ["Joined/visible.mp4"],
            )

        def denied_walk(*_args, **kwargs):
            kwargs["onerror"](PermissionError("denied"))
            return iter(())

        with mock.patch.object(pull.os, "walk", side_effect=denied_walk), self.assertRaises(PermissionError):
            list(pull.walk_raw_files(Path("/unused")))

    def test_full_inventory_scan_ignores_joined_and_keeps_similar_paths(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            hidden = cfg.output_dir / "joined" / "hidden.mp4"
            hidden.parent.mkdir(parents=True)
            hidden.write_bytes(b"hidden")
            hidden.with_name(hidden.name + ".stoarama.json").write_text("{broken", encoding="utf-8")
            recycled = cfg.output_dir / "#recycle" / "retained.mp4"
            recycled.parent.mkdir(parents=True)
            recycled.write_bytes(b"retained")
            recycled.with_name(recycled.name + ".stoarama.json").write_text("{broken", encoding="utf-8")
            visible = [
                cfg.output_dir / "joined-other" / "one.mp4",
                cfg.output_dir / "raw" / "joined" / "three.mp4",
            ]
            for path in visible:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(path.name.encode("utf-8"))
            external = cfg.output_dir.parent / "external"
            external.mkdir()
            (external / "symlink-only.mp4").write_bytes(b"outside")
            (cfg.output_dir / "directory-link").symlink_to(external, target_is_directory=True)

            inventory = pull.Inventory(cfg)
            calls = []
            original_hash = pull.sha256_file_throttled_stable

            def checked_hash(path, *args, **kwargs):
                self.assertNotEqual(path.relative_to(cfg.output_dir).parts[0], pull.JOINED_ROOT)
                return original_hash(path, *args, **kwargs)

            with mock.patch.object(pull, "sha256_file_throttled_stable", side_effect=checked_hash), mock.patch.object(
                pull, "request_json", side_effect=lambda *_a, **kw: calls.append(kw["body"]) or {}
            ):
                inventory.full_scan(cfg, threading.Event())
            rows = inventory.db.execute(
                "SELECT relative_path FROM unmatched_files WHERE state='present' ORDER BY relative_path"
            ).fetchall()
            inventory.close()
            self.assertEqual([row[0] for row in rows], [
                "joined-other/one.mp4", "raw/joined/three.mp4",
            ])
            reported = [row["relative_path"] for call in calls for row in call.get("unmatched_files", [])]
            self.assertNotIn("joined/hidden.mp4", reported)
            self.assertNotIn("#recycle/retained.mp4", reported)
            self.assertNotIn("directory-link/symlink-only.mp4", reported)
            self.assertIn("joined-other/one.mp4", reported)
            self.assertIn("raw/joined/three.mp4", reported)
            self.assertTrue(all(call["dataset_schema"] == "raw-dataset-v2" and call["root_exclusions"] == ["#recycle"] for call in calls))

        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            visible = cfg.output_dir / "Joined" / "visible.mp4"
            visible.parent.mkdir()
            visible.write_bytes(b"visible")
            inventory = pull.Inventory(cfg)
            with mock.patch.object(pull, "request_json", return_value={}):
                inventory.full_scan(cfg, threading.Event())
            rows = inventory.db.execute(
                "SELECT relative_path FROM unmatched_files WHERE state='present'"
            ).fetchall()
            summary = inventory.summary()
            inventory.close()
            self.assertEqual(rows, [("Joined/visible.mp4",)])
            self.assertEqual(summary["unmatched"], 1)

    def test_atomic_write_is_durable_and_replaces(self):
        with tempfile.TemporaryDirectory() as raw:
            path = Path(raw) / "state" / "progress.json"
            pull.atomic_write(path, b"one")
            pull.atomic_write(path, b"two")
            self.assertEqual(path.read_bytes(), b"two")
            self.assertFalse(path.with_name("progress.json.tmp").exists())

    def test_inventory_is_durable_and_syncs_checksum_proof(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            clip = {
                "clip_id": 7, "recording_id": 13, "relative_path": "recordings/clip.mp4",
                "size_bytes": 3,
                "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            }
            path = cfg.output_dir / clip["relative_path"]
            path.parent.mkdir()
            path.write_bytes(b"abc")
            pull.write_stitch_sidecar(path, clip)
            inventory = pull.Inventory(cfg)
            inventory.record_verified(clip)
            calls = []
            with mock.patch.object(pull, "request_json", side_effect=lambda *_a, **kw: calls.append(kw["body"]) or {}):
                inventory.sync_clip_ids(cfg, [7])
            self.assertEqual(len(calls), 1)
            report = calls[0]["files"][0]
            self.assertEqual(report["clip_id"], 7)
            self.assertEqual(report["state"], "present")
            self.assertEqual(report["sha256"], clip["sha256"])
            self.assertIsNotNone(report["verified_at"])
            inventory.close()

            reopened = pull.Inventory(cfg)
            self.assertEqual(reopened._rows("clip_id=7")[0][2], clip["relative_path"])
            reopened.close()

    def test_sync_dirty_retires_excluded_legacy_rows_without_upload_or_delete(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            inventory = pull.Inventory(cfg)
            now = "2026-10-27T01:00:00Z"
            for clip_id, relative_path in ((1, "#recycle/retained.mp4"), (2, "joined/retained.mp4"), (3, "clips/visible.mp4"), (4, "Joined/visible.mp4")):
                inventory.db.execute(
                    """INSERT INTO files(clip_id,recording_id,relative_path,size_bytes,sha256,state,client_updated_at,dirty)
                       VALUES(?,1,?,3,?,'present',?,1)""",
                    (clip_id, relative_path, "a" * 64, now),
                )
            for relative_path in ("#recycle/unmatched.mp4", "joined/unmatched.mp4", "raw/visible.mp4", "#Recycle/visible.mp4"):
                inventory.db.execute(
                    """INSERT INTO unmatched_files(relative_path,size_bytes,sha256,state,client_updated_at,dirty)
                       VALUES(?,3,?,'present',?,1)""",
                    (relative_path, "b" * 64, now),
                )
            inventory.db.commit()
            calls = []
            with mock.patch.object(pull, "post_inventory_scan_page", side_effect=lambda _cfg, body, _stop: calls.append(body) or True):
                inventory.sync_dirty(cfg)
            uploaded = {
                row["relative_path"]
                for call in calls
                for key in ("files", "unmatched_files")
                for row in call.get(key, [])
            }
            self.assertEqual(uploaded, {"clips/visible.mp4", "Joined/visible.mp4", "raw/visible.mp4", "#Recycle/visible.mp4"})
            self.assertEqual(inventory.db.execute("SELECT count(*) FROM files").fetchone()[0], 4)
            self.assertEqual(inventory.db.execute("SELECT count(*) FROM unmatched_files").fetchone()[0], 4)
            self.assertEqual(inventory.db.execute("SELECT count(*) FROM files WHERE dirty=1").fetchone()[0], 0)
            self.assertEqual(inventory.db.execute("SELECT count(*) FROM unmatched_files WHERE dirty=1").fetchone()[0], 0)
            inventory.close()

    def test_inventory_adds_scan_pass_to_existing_sqlite_schema(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            legacy = sqlite3.connect(str(cfg.inventory_file))
            legacy.executescript(
                """
                CREATE TABLE files (
                    clip_id INTEGER PRIMARY KEY,recording_id INTEGER NOT NULL,relative_path TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,sha256 TEXT NOT NULL,state TEXT NOT NULL,verified_at TEXT,
                    file_mtime_ns INTEGER NOT NULL DEFAULT 0,seen_generation TEXT NOT NULL DEFAULT '',
                    client_updated_at TEXT NOT NULL,dirty INTEGER NOT NULL DEFAULT 1
                );
                CREATE TABLE unmatched_files (
                    relative_path TEXT PRIMARY KEY,size_bytes INTEGER NOT NULL,sha256 TEXT NOT NULL,state TEXT NOT NULL,
                    file_mtime_ns INTEGER NOT NULL DEFAULT 0,seen_generation TEXT NOT NULL DEFAULT '',
                    client_updated_at TEXT NOT NULL,dirty INTEGER NOT NULL DEFAULT 1
                );
                CREATE TABLE meta (key TEXT PRIMARY KEY,value TEXT NOT NULL);
                """
            )
            legacy.commit()
            legacy.close()
            inventory = pull.Inventory(cfg)
            for table in ("files", "unmatched_files"):
                columns = {row[1] for row in inventory.db.execute("PRAGMA table_info(%s)" % table)}
                for column in ("scan_pass", "file_ctime_ns", "file_inode", "file_device"):
                    self.assertIn(column, columns)
            inventory.close()

    def test_full_inventory_scan_reports_complete_digest_and_mismatch(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            clip = {
                "clip_id": 8, "recording_id": 13, "relative_path": "recordings/clip.mp4",
                "size_bytes": 3, "sha256": "a" * 64,
            }
            path = cfg.output_dir / clip["relative_path"]
            path.parent.mkdir()
            path.write_bytes(b"abc")
            pull.write_stitch_sidecar(path, clip)
            (cfg.output_dir / "orphan.mp4").write_bytes(b"orphan")
            (cfg.output_dir / "clip.mp4.part-8").write_bytes(b"partial")
            (cfg.output_dir / ".clip.mp4.invalid-8-123").write_bytes(b"quarantine")
            inventory = pull.Inventory(cfg)
            calls = []
            with mock.patch.object(pull, "request_json", side_effect=lambda *_a, **kw: calls.append(kw["body"]) or {}):
                inventory.full_scan(cfg, threading.Event())
            complete = [body for body in calls if body.get("complete")]
            pages = [body for body in calls if not body.get("complete")]
            self.assertEqual(len(complete), 1)
            self.assertTrue(pages)
            self.assertTrue(all(body.get("scan_started_at") == complete[0]["scan_started_at"] for body in pages))
            self.assertEqual(len(complete[0]["digest"]), 64)
            summary = inventory.summary()
            self.assertEqual(summary["mismatches"], 1)
            self.assertEqual(summary["unmatched"], 1)
            self.assertIsNotNone(summary["scan_pass_started_at"])
            self.assertEqual(summary["scan_rows_visited"], 2)
            self.assertEqual(summary["scan_rows_skipped"], 0)
            self.assertEqual(summary["scan_skip_reasons"], {})
            inventory.close()

    def test_full_inventory_scan_error_never_publishes_complete_or_marks_unseen_missing(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            inventory = pull.Inventory(cfg)
            prior = {
                "clip_id": 91, "recording_id": 13, "relative_path": "recordings/prior.mp4",
                "size_bytes": 3, "sha256": "b" * 64,
            }
            inventory._upsert(prior, "present", pull.utc_now_precise(), 1, "prior-generation")
            broken = cfg.output_dir / "recordings" / "broken.mp4.stoarama.json"
            broken.parent.mkdir(parents=True)
            broken.write_text("{not-json", encoding="utf-8")
            calls = []
            log_messages = []
            with mock.patch.object(pull, "request_json", side_effect=lambda *_a, **kw: calls.append(kw["body"]) or {}), self.assertRaisesRegex(
                RuntimeError, "inventory scan incomplete"
            ), mock.patch.object(pull, "log", side_effect=lambda level, message: log_messages.append((level, message))):
                inventory.full_scan(cfg, threading.Event())
            self.assertFalse(any(body.get("complete") for body in calls))
            self.assertEqual(inventory._rows("clip_id=91")[0][5], "present")
            summary = inventory.summary()
            self.assertIsNone(summary["scan_completed_at"])
            self.assertEqual(summary["scan_rows_skipped"], 1)
            self.assertEqual(summary["scan_skip_reasons"], {"invalid_sidecar": 1})
            self.assertIn(("WARN", "inventory skipped reason=invalid_sidecar count=1"), log_messages)
            self.assertFalse(any(str(broken) in message or "not-json" in message for _, message in log_messages))
            inventory.close()

    def test_inventory_skip_reasons_are_bounded_and_stable(self):
        cases = (
            (pull.FileChangedDuringHash("changed"), False, "changed_during_hash"),
            (FileNotFoundError("gone"), False, "vanished_during_scan"),
            (PermissionError("denied"), False, "permission_denied"),
            (OSError("read"), False, "io_error"),
            (ValueError("bad sidecar"), True, "invalid_sidecar"),
            (RuntimeError("unknown"), False, "unexpected"),
        )
        for exc, sidecar, expected in cases:
            with self.subTest(expected=expected):
                self.assertEqual(pull.inventory_skip_reason(exc, sidecar), expected)
                self.assertIn(expected, pull.INVENTORY_SKIP_REASONS)
        self.assertEqual(pull.INVENTORY_SKIP_REASONS, frozenset(expected for _, _, expected in cases))

    def test_legacy_or_corrupt_skip_reason_meta_is_omitted(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            inventory = pull.Inventory(cfg)
            inventory._meta_set({
                "generation": "legacy-scan", "scan_rows_skipped": "13",
                "scan_pass_started_at": "2026-08-09T00:00:00Z",
            })
            self.assertNotIn("scan_skip_reasons", inventory.summary())
            for malformed in ('{"io_error":"x"}', '{"io_error":true}', '{"io_error":12}', '[]', '{not-json'):
                with self.subTest(malformed=malformed):
                    inventory._meta_set({"scan_skip_reasons": malformed})
                    self.assertNotIn("scan_skip_reasons", inventory.summary())
            inventory.close()

    def test_media_certification_canary_hashes_decodes_and_losslessly_stitches(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            paths = self.seed_certification_window(cfg)
            before = [path.read_bytes() for path in paths]
            ffmpeg, ffprobe, log_path = self.media_tools(root)
            report = self.certify_media_canary(
                cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                2, str(ffmpeg), str(ffprobe),
            )
            self.assertEqual(report["certification_scope"], "bounded_clip_canary")
            self.assertFalse(report["window_complete"])
            self.assertFalse(report["reencoded"])
            self.assertFalse(report["source_media_modified"])
            self.assertEqual(report["selected_clip_count"], 2)
            self.assertEqual(report["native_runs"][0]["lossless_stitch_validation"], "lossless_concat_and_decode_passed")
            report_hash = report.pop("report_sha256")
            self.assertEqual(report_hash, pull.canonical_report_hash(report))
            self.assertEqual([path.read_bytes() for path in paths], before)
            calls = log_path.read_text(encoding="utf-8").splitlines()
            self.assertTrue(any("\0-c\0copy\0" in ("\0" + call + "\0") for call in calls))
            self.assertTrue(all("-protocol_whitelist\0file,pipe" in call for call in calls))
            self.assertFalse(any(protocol in call for call in calls for protocol in ("http:", "https:", "tcp:", "udp:")))
            self.assertFalse(any("libx264" in call or "libx265" in call or "-vf" in call for call in calls))
            self.assertFalse(any(cfg.state_dir.glob("stoarama-certify-*")))

    def test_media_certification_refuses_incomplete_inventory_and_symlinks(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            paths = self.seed_certification_window(cfg, count=1)
            inventory = pull.Inventory(cfg)
            inventory._meta_set({"scan_completed_at": ""})
            inventory.close()
            ffmpeg, ffprobe, _ = self.media_tools(root)
            with self.assertRaisesRegex(pull.MediaCertificationError, "completed NAS inventory"):
                self.certify_media_canary(
                    cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                    1, str(ffmpeg), str(ffprobe),
                )
            inventory = pull.Inventory(cfg)
            inventory._meta_set({"scan_completed_at": "2026-08-10T01:00:00Z"})
            inventory.close()
            real = paths[0]
            moved = real.with_suffix(".real")
            real.rename(moved)
            real.symlink_to(moved.name)
            with self.assertRaisesRegex(pull.MediaCertificationError, "symlink"):
                self.certify_media_canary(
                    cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                    1, str(ffmpeg), str(ffprobe),
                )

    def test_media_certification_partitions_native_layouts_without_cross_run_concat(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            self.seed_certification_window(cfg)
            ffmpeg, ffprobe, log_path = self.media_tools(root)
            original_probe = pull.probe_native_media
            probe_count = 0

            def different_audio(path, binary):
                nonlocal probe_count
                result = original_probe(path, binary)
                probe_count += 1
                if probe_count == 2:
                    result["signature"]["streams"][1]["extradata_hash"] = "SHA256:different-audio"
                return result

            with mock.patch.object(pull, "probe_native_media", side_effect=different_audio):
                report = self.certify_media_canary(
                    cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                    2, str(ffmpeg), str(ffprobe),
                )
            self.assertEqual(len(report["native_runs"]), 2)
            self.assertTrue(all(run["lossless_stitch_validation"] == "single_clip" for run in report["native_runs"]))
            calls = log_path.read_text(encoding="utf-8").splitlines()
            self.assertFalse(any("\0-c\0copy\0" in ("\0" + call + "\0") for call in calls))

    def test_media_certification_detects_change_during_decode(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            paths = self.seed_certification_window(cfg, count=1)
            ffmpeg, ffprobe, _ = self.media_tools(root)

            def mutate_after_decode(path, _binary):
                path.write_bytes(b"replacement")

            with mock.patch.object(pull, "strict_decode_media", side_effect=mutate_after_decode), self.assertRaisesRegex(
                pull.MediaCertificationError, "identity changed during decode"
            ):
                self.certify_media_canary(
                    cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                    1, str(ffmpeg), str(ffprobe),
                )
            self.assertEqual(paths[0].read_bytes(), b"replacement")

    def test_media_certification_cli_failure_is_bounded(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            stderr = io.StringIO()
            with mock.patch.object(pull, "Config", return_value=cfg), mock.patch("sys.stderr", stderr):
                status = pull.main([
                    "certify", "--recording-id", "77", "--window-start", "bad-secret-path",
                    "--window-end", "2026-08-10T02:00:00Z",
                ])
            self.assertEqual(status, 1)
            self.assertEqual(stderr.getvalue(), "certification failed: window_start must be an ISO-8601 timestamp\n")

    def test_media_tool_subprocess_is_noninteractive(self):
        completed = SimpleNamespace(returncode=0)
        with mock.patch.object(pull.subprocess, "run", return_value=completed) as run:
            self.assertEqual(pull.bounded_tool_output(["ffprobe", "-version"]), b"")
        self.assertIs(run.call_args.kwargs["stdin"], pull.subprocess.DEVNULL)

    def test_media_certification_closes_inventory_on_malformed_digest(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            self.seed_certification_window(cfg, count=1)
            writable = sqlite3.connect(str(cfg.inventory_file))
            writable.execute("UPDATE meta SET value='malformed' WHERE key='digest'")
            writable.commit()
            writable.close()
            real_connect = pull.sqlite3.connect
            opened = []

            def track_connect(*args, **kwargs):
                connection = real_connect(*args, **kwargs)
                opened.append(connection)
                return connection

            with mock.patch.object(pull.sqlite3, "connect", side_effect=track_connect), self.assertRaisesRegex(
                pull.MediaCertificationError, "completion proof is invalid"
            ):
                pull.open_certification_inventory(cfg)
            self.assertEqual(len(opened), 1)
            with self.assertRaises(sqlite3.ProgrammingError):
                opened[0].execute("SELECT 1")

    def test_media_certification_cli_bounds_malformed_sidecar_failure(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            paths = self.seed_certification_window(cfg, count=1)
            sidecar_path = pull.stitch_sidecar_path(paths[0])
            sidecar = json.loads(sidecar_path.read_text(encoding="utf-8"))
            sidecar["clip_id"] = "not-an-integer"
            sidecar_path.write_text(json.dumps(sidecar) + "\n", encoding="utf-8")
            ffmpeg, ffprobe, _ = self.media_tools(root)
            stderr = io.StringIO()
            with mock.patch.object(pull, "Config", return_value=cfg), mock.patch.object(
                pull.os.path, "ismount", return_value=True
            ), mock.patch("sys.stderr", stderr):
                status = pull.main([
                    "certify", "--recording-id", "77", "--window-start", "2026-08-10T00:00:00Z",
                    "--window-end", "2026-08-10T02:00:00Z", "--ffmpeg-bin", str(ffmpeg),
                    "--ffprobe-bin", str(ffprobe),
                ])
            self.assertEqual(status, 1)
            self.assertIn("stitch sidecar clip_id is invalid", stderr.getvalue())
            self.assertNotIn("Traceback", stderr.getvalue())
            self.assertNotIn(str(cfg.output_dir), stderr.getvalue())

    def test_media_certification_inventory_is_opened_read_only_and_generation_bound(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            paths = self.seed_certification_window(cfg, count=1)
            database, summary = pull.open_certification_inventory(cfg)
            try:
                self.assertEqual(summary["generation"], "completed-generation")
                with self.assertRaisesRegex(sqlite3.OperationalError, "readonly"):
                    database.execute("UPDATE meta SET value='changed' WHERE key='generation'")
            finally:
                database.close()

            writable = sqlite3.connect(str(cfg.inventory_file))
            writable.execute("UPDATE files SET seen_generation='older-generation'")
            writable.commit()
            writable.close()
            ffmpeg, ffprobe, _ = self.media_tools(root)
            with self.assertRaisesRegex(pull.MediaCertificationError, "completed inventory generation"):
                self.certify_media_canary(
                    cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                    1, str(ffmpeg), str(ffprobe),
                )

    def test_media_certification_refuses_mixed_recording_jobs(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            paths = self.seed_certification_window(cfg)
            sidecar_path = pull.stitch_sidecar_path(paths[1])
            sidecar = json.loads(sidecar_path.read_text(encoding="utf-8"))
            sidecar["recording_job_id"] = 901
            sidecar_path.write_text(json.dumps(sidecar, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
            ffmpeg, ffprobe, _ = self.media_tools(root)
            with self.assertRaisesRegex(pull.MediaCertificationError, "multiple recording jobs"):
                self.certify_media_canary(
                    cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                    2, str(ffmpeg), str(ffprobe),
                )

    def test_media_certification_refuses_known_nonpresent_window_media(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            self.seed_certification_window(cfg, count=1)
            inventory = pull.Inventory(cfg)
            inventory.db.execute("UPDATE files SET state='mismatch' WHERE clip_id=1")
            inventory.db.commit()
            inventory.close()
            ffmpeg, ffprobe, _ = self.media_tools(root)
            with self.assertRaisesRegex(pull.MediaCertificationError, "without exact NAS proof"):
                self.certify_media_canary(
                    cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                    1, str(ffmpeg), str(ffprobe),
                )

    def test_media_certification_ignores_newer_out_of_window_inventory_rows(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            self.seed_certification_window(cfg, count=1)
            content = b"later"
            clip = {
                "clip_id": 99, "recording_id": 77, "recording_job_id": 901,
                "relative_path": "recordings/99.mp4", "size_bytes": len(content),
                "sha256": hashlib.sha256(content).hexdigest(), "capture_generation": "gen-live",
                "capture_sequence": 0, "clip_start_at": "2026-08-11T00:00:00Z",
                "clip_end_at": "2026-08-11T00:01:00Z",
            }
            path = cfg.output_dir / clip["relative_path"]
            path.write_bytes(content)
            pull.write_stitch_sidecar(path, clip)
            file_stat = path.stat()
            inventory = pull.Inventory(cfg)
            inventory._upsert(
                clip, "present", "2026-08-11T00:02:00Z", file_stat.st_mtime_ns, "live",
                file_identity=(file_stat.st_ctime_ns, file_stat.st_ino, file_stat.st_dev),
            )
            inventory.close()
            ffmpeg, ffprobe, _ = self.media_tools(root)
            report = self.certify_media_canary(
                cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                1, str(ffmpeg), str(ffprobe),
            )
            self.assertEqual(report["selected_clip_count"], 1)

    def test_media_certification_capture_generation_is_a_hard_run_boundary(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            paths = self.seed_certification_window(cfg)
            sidecar_path = pull.stitch_sidecar_path(paths[1])
            sidecar = json.loads(sidecar_path.read_text(encoding="utf-8"))
            sidecar["capture_generation"] = "gen-2"
            sidecar["capture_sequence"] = 0
            sidecar_path.write_text(json.dumps(sidecar, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
            ffmpeg, ffprobe, log_path = self.media_tools(root)
            report = self.certify_media_canary(
                cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                2, str(ffmpeg), str(ffprobe),
            )
            self.assertEqual(len(report["native_runs"]), 2)
            self.assertFalse(any("\0-c\0copy\0" in ("\0" + call + "\0") for call in log_path.read_text().splitlines()))

    def test_media_certification_checks_generation_sequences_globally(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            paths = self.seed_certification_window(cfg, count=3)
            changes = ((paths[0], "gen-a", 0), (paths[1], "gen-b", 0), (paths[2], "gen-a", 2))
            for path, generation, sequence in changes:
                sidecar_path = pull.stitch_sidecar_path(path)
                sidecar = json.loads(sidecar_path.read_text(encoding="utf-8"))
                sidecar["capture_generation"] = generation
                sidecar["capture_sequence"] = sequence
                sidecar_path.write_text(json.dumps(sidecar, sort_keys=True, separators=(",", ":")) + "\n")
            ffmpeg, ffprobe, _ = self.media_tools(root)
            with self.assertRaisesRegex(pull.MediaCertificationError, "sequence is incomplete"):
                self.certify_media_canary(
                    cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T03:00:00Z",
                    3, str(ffmpeg), str(ffprobe),
                )

    def test_media_certification_rejects_duration_mismatch_and_invalid_timing(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            paths = self.seed_certification_window(cfg, count=1)
            ffmpeg, ffprobe, _ = self.media_tools(root)
            with mock.patch.object(pull, "probe_native_media", return_value={
                "duration_seconds": 5.0, "signature": {"streams": []},
                "format_name": "mov,mp4", "container_start_time_seconds": 0.0,
            }), self.assertRaisesRegex(pull.MediaCertificationError, "duration does not match"):
                self.certify_media_canary(
                    cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                    1, str(ffmpeg), str(ffprobe),
                )
            invalid = json.dumps({
                "format": {"format_name": "mov,mp4", "duration": "NaN", "start_time": "0"},
                "streams": [],
            }).encode()
            with mock.patch.object(pull, "bounded_tool_output", return_value=invalid), self.assertRaisesRegex(
                pull.MediaCertificationError, "timing metadata is invalid"
            ):
                pull.probe_native_media(paths[0], str(ffprobe))

    def test_media_certification_fails_closed_when_client_is_running_or_mounts_are_unverified(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cfg = self.config(root)
            self.seed_certification_window(cfg, count=1)
            ffmpeg, ffprobe, _ = self.media_tools(root)
            with self.assertRaisesRegex(pull.MediaCertificationError, "distinct mounted storage roots"):
                pull.certify_media_canary(
                    cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                    1, str(ffmpeg), str(ffprobe),
                )
            holder = open(cfg.lock_file, "r", encoding="utf-8")
            fcntl.flock(holder.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                with self.assertRaisesRegex(pull.MediaCertificationError, "must be stopped"):
                    self.certify_media_canary(
                        cfg, 77, "2026-08-10T00:00:00Z", "2026-08-10T02:00:00Z",
                        1, str(ffmpeg), str(ffprobe),
                    )
            finally:
                holder.close()

    def test_scan_upserts_use_bounded_durable_commits_at_100k_scale(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            inventory = pull.Inventory(cfg)
            commits = []
            inventory.db.set_trace_callback(lambda statement: commits.append(statement) if statement == "COMMIT" else None)
            for clip_id in range(1, 100001):
                clip = {
                    "clip_id": clip_id, "recording_id": 1,
                    "relative_path": "recordings/%06d.mp4" % clip_id,
                    "size_bytes": 1, "sha256": "c" * 64,
                }
                inventory._upsert(clip, "present", "2026-08-09T00:00:00Z", 1, "large-scan", commit=False)
                if clip_id % pull.INVENTORY_SYNC_BATCH == 0:
                    inventory._commit_scan_batch()
            self.assertEqual(inventory.db.execute("SELECT count(*) FROM files").fetchone()[0], 100000)
            self.assertEqual(len(commits), 100000 // pull.INVENTORY_SYNC_BATCH)
            inventory.close()

    def test_full_scan_commits_each_batch_before_server_sync(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            sha = hashlib.sha256(b"x").hexdigest()
            for clip_id in (1, 2):
                clip = {
                    "clip_id": clip_id, "recording_id": 1,
                    "relative_path": "recordings/%d.mp4" % clip_id,
                    "size_bytes": 1, "sha256": sha,
                }
                path = cfg.output_dir / clip["relative_path"]
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"x")
                pull.write_stitch_sidecar(path, clip)
            inventory = pull.Inventory(cfg)
            durable_counts = []

            def observe_sync(*_args, **kwargs):
                if kwargs["body"].get("files"):
                    other = sqlite3.connect(str(cfg.inventory_file))
                    try:
                        durable_counts.append(other.execute("SELECT count(*) FROM files").fetchone()[0])
                    finally:
                        other.close()
                return {}

            with mock.patch.object(pull, "INVENTORY_SYNC_BATCH", 2), mock.patch.object(pull, "request_json", side_effect=observe_sync):
                inventory.full_scan(cfg, threading.Event())
            self.assertTrue(durable_counts)
            self.assertGreaterEqual(durable_counts[0], 2)
            inventory.close()

    def test_full_scan_sync_failure_is_not_counted_as_a_skipped_path(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            clip = {
                "clip_id": 1, "recording_id": 1, "relative_path": "recordings/1.mp4",
                "size_bytes": 1, "sha256": hashlib.sha256(b"x").hexdigest(),
            }
            path = cfg.output_dir / clip["relative_path"]
            path.parent.mkdir(parents=True)
            path.write_bytes(b"x")
            pull.write_stitch_sidecar(path, clip)
            inventory = pull.Inventory(cfg)
            with mock.patch.object(pull, "INVENTORY_SYNC_BATCH", 1), mock.patch.object(
                inventory, "sync_dirty", side_effect=RuntimeError("server unavailable")
            ), self.assertRaisesRegex(pull.InventoryProgressError, "progress persistence failed"):
                inventory.full_scan(cfg, threading.Event())
            summary = inventory.summary()
            self.assertEqual(summary["scan_rows_skipped"], 0)
            self.assertEqual(summary["scan_skip_reasons"], {})
            inventory.close()

    def test_full_scan_sqlite_failure_is_not_counted_as_a_skipped_path(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            clip = {
                "clip_id": 1, "recording_id": 1, "relative_path": "recordings/1.mp4",
                "size_bytes": 1, "sha256": hashlib.sha256(b"x").hexdigest(),
            }
            path = cfg.output_dir / clip["relative_path"]
            path.parent.mkdir(parents=True)
            path.write_bytes(b"x")
            pull.write_stitch_sidecar(path, clip)
            inventory = pull.Inventory(cfg)
            with mock.patch.object(
                inventory, "_linked_scan_row_is_current", side_effect=sqlite3.OperationalError("database full")
            ), self.assertRaisesRegex(pull.InventoryProgressError, "state persistence failed"):
                inventory.full_scan(cfg, threading.Event())
            summary = inventory.summary()
            self.assertEqual(summary["scan_rows_skipped"], 0)
            self.assertEqual(summary["scan_skip_reasons"], {})
            inventory.close()

    def test_full_scan_resumes_generation_without_rehashing_committed_rows(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            for clip_id, content in ((1, b"a"), (2, b"b")):
                clip = {
                    "clip_id": clip_id, "recording_id": 1,
                    "relative_path": "recordings/%d.mp4" % clip_id,
                    "size_bytes": 1, "sha256": hashlib.sha256(content).hexdigest(),
                }
                path = cfg.output_dir / clip["relative_path"]
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
                pull.write_stitch_sidecar(path, clip)
            inventory = pull.Inventory(cfg)
            stop = threading.Event()
            original_hash = pull.sha256_file_throttled

            def stop_after_first(path, mbps, stop_event, **kwargs):
                result = original_hash(path, mbps, stop_event, **kwargs)
                stop.set()
                return result

            with mock.patch.object(pull, "sha256_file_throttled", side_effect=stop_after_first), mock.patch.object(pull, "request_json", return_value={}):
                inventory.full_scan(cfg, stop)
            first = inventory.db.execute("SELECT relative_path,seen_generation FROM files").fetchone()
            self.assertIsNotNone(first)
            generation = first[1]
            inventory.close()

            resumed = pull.Inventory(cfg)
            hashed = []

            def record_hash(path, mbps, stop_event, **kwargs):
                relative = str(path.relative_to(cfg.output_dir))
                hashed.append(relative)
                if relative == first[0]:
                    raise AssertionError("resumed scan rehashed its committed row")
                return original_hash(path, mbps, stop_event, **kwargs)

            calls = []
            with mock.patch.object(pull, "sha256_file_throttled", side_effect=record_hash), mock.patch.object(
                pull, "request_json", side_effect=lambda *_a, **kw: calls.append(kw["body"]) or {}
            ):
                resumed.full_scan(cfg, threading.Event())
            complete = [body for body in calls if body.get("complete")]
            self.assertEqual(len(complete), 1)
            self.assertEqual(complete[0]["generation"], generation)
            self.assertEqual(len(hashed), 1)
            resumed.close()

    def test_full_scan_does_not_resume_generation_with_unknown_or_changed_scope(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            inventory = pull.Inventory(cfg)
            for scope in (
                {},
                {"dataset_schema": "raw-dataset-v1", "root_exclusions": '["#recycle"]'},
                {"dataset_schema": "raw-dataset-v2", "root_exclusions": '["other"]'},
            ):
                inventory._meta_set({
                    "generation": "scan-old-scope",
                    "scan_started_at": "2026-10-25T00:00:00Z",
                    "scan_completed_at": "",
                    "dataset_schema": scope.get("dataset_schema", ""),
                    "root_exclusions": scope.get("root_exclusions", ""),
                })
                calls = []
                with mock.patch.object(
                    pull, "request_json", side_effect=lambda *_a, **kw: calls.append(kw["body"]) or {}
                ):
                    inventory.full_scan(cfg, threading.Event())
                complete = [body for body in calls if body.get("complete")]
                self.assertEqual(len(complete), 1)
                self.assertNotEqual(complete[0]["generation"], "scan-old-scope")
                self.assertEqual(complete[0]["dataset_schema"], pull.INVENTORY_DATASET_SCHEMA)
                self.assertEqual(complete[0]["root_exclusions"], list(pull.INVENTORY_ROOT_EXCLUSIONS))
            inventory.close()

    def test_resumed_scan_reconciles_sidecar_removal_and_repair(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            content = b"x"
            clip = {
                "clip_id": 7, "recording_id": 1, "relative_path": "recordings/7.mp4",
                "size_bytes": 1, "sha256": hashlib.sha256(content).hexdigest(),
            }
            path = cfg.output_dir / clip["relative_path"]
            path.parent.mkdir(parents=True)
            path.write_bytes(content)
            sidecar = pull.stitch_sidecar_path(path)
            pull.write_stitch_sidecar(path, clip)
            original_sidecar = sidecar.read_bytes()
            inventory = pull.Inventory(cfg)
            stop = threading.Event()
            original_hash = pull.sha256_file_throttled

            def interrupt(path_arg, mbps, stop_event, **kwargs):
                result = original_hash(path_arg, mbps, stop_event, **kwargs)
                stop.set()
                return result

            with mock.patch.object(pull, "sha256_file_throttled", side_effect=interrupt), mock.patch.object(pull, "request_json", return_value={}):
                inventory.full_scan(cfg, stop)
            sidecar.unlink()
            with mock.patch.object(pull, "request_json", return_value={}):
                inventory.full_scan(cfg, threading.Event())
            self.assertEqual(inventory.db.execute("SELECT state FROM files WHERE clip_id=7").fetchone()[0], "missing")
            self.assertEqual(inventory.db.execute("SELECT state FROM unmatched_files WHERE relative_path=?", (clip["relative_path"],)).fetchone()[0], "present")

            sidecar.write_text("{broken", encoding="utf-8")
            inventory._meta_set({"scan_completed_at": ""})
            with mock.patch.object(pull, "request_json", return_value={}), self.assertRaisesRegex(RuntimeError, "inventory scan incomplete"):
                inventory.full_scan(cfg, threading.Event())
            sidecar.write_bytes(original_sidecar)  # Model external repair of deliberately corrupted fixture.
            with mock.patch.object(pull, "request_json", return_value={}):
                inventory.full_scan(cfg, threading.Event())
            self.assertEqual(inventory.db.execute("SELECT state FROM files WHERE clip_id=7").fetchone()[0], "present")
            self.assertEqual(inventory.db.execute("SELECT state FROM unmatched_files WHERE relative_path=?", (clip["relative_path"],)).fetchone()[0], "missing")
            inventory.close()

    def test_resumed_scan_rehashes_same_size_file_when_mtime_is_restored(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            clip = {
                "clip_id": 1, "recording_id": 1, "relative_path": "recordings/1.mp4",
                "size_bytes": 1, "sha256": hashlib.sha256(b"a").hexdigest(),
            }
            path = cfg.output_dir / clip["relative_path"]
            path.parent.mkdir(parents=True)
            path.write_bytes(b"a")
            pull.write_stitch_sidecar(path, clip)
            inventory = pull.Inventory(cfg)
            stop = threading.Event()
            original_hash = pull.sha256_file_throttled

            def interrupt(path_arg, mbps, stop_event, **kwargs):
                result = original_hash(path_arg, mbps, stop_event, **kwargs)
                stop.set()
                return result

            with mock.patch.object(pull, "sha256_file_throttled", side_effect=interrupt), mock.patch.object(pull, "request_json", return_value={}):
                inventory.full_scan(cfg, stop)
            before = path.stat()
            path.write_bytes(b"z")
            # Linux ctime advances even when mtime is restored; this client runs on Linux/Synology.
            os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
            hashed = []

            def record_hash(path_arg, mbps, stop_event, **kwargs):
                hashed.append(str(path_arg.relative_to(cfg.output_dir)))
                return original_hash(path_arg, mbps, stop_event, **kwargs)

            with mock.patch.object(pull, "sha256_file_throttled", side_effect=record_hash), mock.patch.object(pull, "request_json", return_value={}):
                inventory.full_scan(cfg, threading.Event())
            self.assertIn(clip["relative_path"], hashed)
            self.assertEqual(inventory.db.execute("SELECT state FROM files WHERE clip_id=1").fetchone()[0], "mismatch")
            inventory.close()

    def test_full_scan_rejects_atomic_replacement_during_hash(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            clip = {
                "clip_id": 1, "recording_id": 1, "relative_path": "recordings/1.mp4",
                "size_bytes": 1, "sha256": hashlib.sha256(b"a").hexdigest(),
            }
            path = cfg.output_dir / clip["relative_path"]
            path.parent.mkdir(parents=True)
            path.write_bytes(b"a")
            pull.write_stitch_sidecar(path, clip)
            inventory = pull.Inventory(cfg)
            prior_stat = path.stat()
            inventory._upsert(
                clip, "present", pull.utc_now_precise(), prior_stat.st_mtime_ns,
                "prior-generation", file_identity=(prior_stat.st_ctime_ns, prior_stat.st_ino, prior_stat.st_dev),
            )
            original_hash = pull.sha256_file_throttled

            def replace_after_hash(path_arg, mbps, stop_event, **kwargs):
                result = original_hash(path_arg, mbps, stop_event, **kwargs)
                replacement = path_arg.with_suffix(".replacement")
                replacement.write_bytes(b"z")
                os.replace(replacement, path_arg)
                return result

            calls = []
            with mock.patch.object(pull, "sha256_file_throttled", side_effect=replace_after_hash), mock.patch.object(
                pull, "request_json", side_effect=lambda *_a, **kw: calls.append(kw["body"]) or {}
            ), self.assertRaisesRegex(RuntimeError, "inventory scan incomplete"):
                inventory.full_scan(cfg, threading.Event())
            self.assertFalse(any(body.get("complete") for body in calls))
            row = inventory.db.execute("SELECT state FROM files WHERE clip_id=1").fetchone()
            self.assertEqual(row[0], "mismatch")
            published = [row for body in calls for row in body.get("files", []) if row.get("clip_id") == 1]
            self.assertTrue(published)
            self.assertEqual(published[-1]["state"], "mismatch")
            inventory.close()

    def test_resumed_pass_marks_post_start_live_row_missing_if_removed(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            original = {
                "clip_id": 1, "recording_id": 1, "relative_path": "recordings/1.mp4",
                "size_bytes": 1, "sha256": hashlib.sha256(b"a").hexdigest(),
            }
            original_path = cfg.output_dir / original["relative_path"]
            original_path.parent.mkdir(parents=True)
            original_path.write_bytes(b"a")
            pull.write_stitch_sidecar(original_path, original)
            inventory = pull.Inventory(cfg)
            stop = threading.Event()
            original_hash = pull.sha256_file_throttled

            def interrupt(path_arg, mbps, stop_event, **kwargs):
                result = original_hash(path_arg, mbps, stop_event, **kwargs)
                stop.set()
                return result

            with mock.patch.object(pull, "sha256_file_throttled", side_effect=interrupt), mock.patch.object(pull, "request_json", return_value={}):
                inventory.full_scan(cfg, stop)
            live = {
                "clip_id": 2, "recording_id": 1, "relative_path": "recordings/2.mp4",
                "size_bytes": 1, "sha256": hashlib.sha256(b"b").hexdigest(),
            }
            live_path = cfg.output_dir / live["relative_path"]
            live_path.write_bytes(b"b")
            pull.write_stitch_sidecar(live_path, live)
            inventory.record_verified(live)
            live_path.unlink()
            pull.stitch_sidecar_path(live_path).unlink()
            with mock.patch.object(pull, "request_json", return_value={}):
                inventory.full_scan(cfg, threading.Event())
            self.assertEqual(inventory.db.execute("SELECT state FROM files WHERE clip_id=2").fetchone()[0], "missing")
            inventory.close()

    def test_large_cached_resume_commits_visit_markers_in_bounded_batches(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            generation = "scan-20260809-cached"
            started_at = "2026-08-09T00:00:00Z"
            inventory = pull.Inventory(cfg)
            inventory._meta_set({
                "generation": generation,
                "scan_started_at": started_at,
                "scan_completed_at": "",
                "digest": "",
                "dataset_schema": pull.INVENTORY_DATASET_SCHEMA,
                "root_exclusions": json.dumps(pull.INVENTORY_ROOT_EXCLUSIONS, separators=(",", ":")),
            })
            sha = hashlib.sha256(b"x").hexdigest()
            for clip_id in range(1, 1001):
                clip = {
                    "clip_id": clip_id, "recording_id": 1,
                    "relative_path": "recordings/%04d.mp4" % clip_id,
                    "size_bytes": 1, "sha256": sha,
                }
                path = cfg.output_dir / clip["relative_path"]
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"x")
                pull.write_stitch_sidecar(path, clip)
                sidecar = pull.stitch_sidecar_path(path)
                sidecar_bytes = sidecar.read_bytes()
                stat = path.stat()
                inventory._upsert(
                    clip, "present", started_at, stat.st_mtime_ns, generation,
                    commit=False, scan_pass="prior", file_identity=(stat.st_ctime_ns, stat.st_ino, stat.st_dev),
                    sidecar_evidence=(str(sidecar.relative_to(cfg.output_dir)), len(sidecar_bytes), hashlib.sha256(sidecar_bytes).hexdigest()),
                )
                if clip_id % pull.INVENTORY_SYNC_BATCH == 0:
                    inventory._commit_scan_batch()
            commits = []
            inventory.db.set_trace_callback(lambda statement: commits.append(statement) if statement == "COMMIT" else None)
            rehashed = []
            original_hash = pull.sha256_file_throttled

            def record_rehash(path_arg, mbps, stop_event, **kwargs):
                rehashed.append(str(path_arg))
                return original_hash(path_arg, mbps, stop_event, **kwargs)

            with mock.patch.object(pull, "sha256_file_throttled", side_effect=record_rehash), mock.patch.object(
                pull, "request_json", return_value={}
            ):
                inventory.full_scan(cfg, threading.Event())
            self.assertEqual(rehashed, [], "unchanged cached file was rehashed")
            self.assertGreaterEqual(len(commits), 1000 // pull.INVENTORY_SYNC_BATCH)
            # One durable visit and one metadata validation per directory (root + recordings).
            self.assertLessEqual(len(commits), 15 + 2 * 2)
            inventory.close()

    def test_drain_list_502_retries_with_backoff_before_delivering_page(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            clip = {"clip_id": 1, "recording_id": 3, "size_bytes": 10}
            error = urllib.error.HTTPError('https://example.test', 502, 'Bad Gateway', {}, None)
            with mock.patch.object(pull, "storage_status", return_value={"available": True, "total_bytes": 10**12, "free_bytes": 10**12}), \
                    mock.patch.object(pull, "request_json", side_effect=[error, error, {"clips": [clip]}]) as api, \
                    mock.patch.object(pull, "process_clip", return_value=(1, 10, 10, 0)), \
                    mock.patch.object(pull, "release_clips", return_value={}), mock.patch.object(pull.time, "sleep") as sleep:
                self.assertTrue(pull.drain_page(cfg, runtime))
            self.assertEqual(api.call_count, 3)
            self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2])
            self.assertEqual(runtime.cursor_id, 1)
            self.assertEqual(runtime.batch['retries'], 2)

    def test_inventory_is_synced_before_release_and_sync_failure_keeps_cursor(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            clip = {"clip_id": 1, "recording_id": 3, "size_bytes": 10}
            calls = []

            class Inventory:
                def record_verified(self, item):
                    calls.append(("record", item["clip_id"]))

                def sync_clip_ids(self, _cfg, clip_ids):
                    calls.append(("sync", list(clip_ids)))

            with mock.patch.object(pull, "storage_status", return_value={"available": True, "total_bytes": 10**12, "free_bytes": 10**12}), mock.patch.object(pull, "request_json", return_value={"clips": [clip]}), mock.patch.object(
                pull, "process_clip", return_value=(1, 10, 10, 0)
            ), mock.patch.object(pull, "release_clips", side_effect=lambda *_args: calls.append(("release", 1)) or {}):
                self.assertTrue(pull.drain_page(cfg, runtime, Inventory()))
            self.assertEqual(calls, [("record", 1), ("sync", [1]), ("release", 1)])
            self.assertEqual(runtime.cursor_id, 1)

            runtime = pull.Runtime(cfg)
            runtime.cursor_id = 0
            runtime.clips_pulled = 0
            calls.clear()

            class FailingInventory(Inventory):
                def sync_clip_ids(self, _cfg, clip_ids):
                    calls.append(("sync", list(clip_ids)))
                    raise RuntimeError("inventory sync failed")

            with mock.patch.object(pull, "storage_status", return_value={"available": True, "total_bytes": 10**12, "free_bytes": 10**12}), mock.patch.object(pull, "request_json", return_value={"clips": [clip]}), mock.patch.object(
                pull, "process_clip", return_value=(1, 10, 10, 0)
            ), mock.patch.object(pull, "release_clips") as release, self.assertRaisesRegex(RuntimeError, "inventory sync failed"):
                pull.drain_page(cfg, runtime, FailingInventory())
            release.assert_not_called()
            self.assertEqual(runtime.cursor_id, 0)

    def test_storage_must_be_real_mounts(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            with mock.patch.object(pull.os.path, "ismount", return_value=False):
                with self.assertRaisesRegex(RuntimeError, "not mounted"):
                    pull.check_storage(cfg)

    def test_storage_status_only_reports_real_mount(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            opened = SimpleNamespace(st_dev=1, st_ino=2)
            usage = SimpleNamespace(f_frsize=1, f_bsize=1, f_blocks=1000, f_bavail=250)
            with mock.patch.object(pull.os, "open", return_value=9), mock.patch.object(
                pull.os, "close"
            ), mock.patch.object(pull.os, "fstat", return_value=opened), mock.patch.object(
                pull.os.path, "ismount", return_value=True
            ), mock.patch.object(pull.os, "stat", return_value=opened), mock.patch.object(
                pull.os, "fstatvfs", return_value=usage
            ):
                status = {"available": True, "total_bytes": 1000, "free_bytes": 250}
                self.assertEqual(pull.storage_status(cfg), status)
                runtime.set_storage(status)
                self.assertEqual(runtime.heartbeat_payload(None)["storage"], status)
                outage = {"class": "timeout", "started_at": pull.utc_now(), "failure_count": 1}
                self.assertEqual(runtime.heartbeat_payload(outage)["storage"], status)

            with mock.patch.object(pull.os, "open", return_value=9), mock.patch.object(
                pull.os, "close"
            ), mock.patch.object(pull.os, "fstat", return_value=opened), mock.patch.object(
                pull.os.path, "ismount", return_value=False
            ):
                unavailable = {"available": False}
                self.assertEqual(pull.storage_status(cfg), unavailable)
                runtime.set_storage(unavailable)
                self.assertEqual(runtime.heartbeat_payload(None)["storage"], unavailable)
                runtime.set_storage(status)
                runtime.storage_observed_monotonic -= pull.STORAGE_TELEMETRY_MAX_AGE_SEC + 1
                self.assertEqual(runtime.heartbeat_payload(None)["storage"], unavailable)

    def test_storage_status_rejects_path_identity_change(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            with mock.patch.object(pull.os, "open", return_value=9), mock.patch.object(
                pull.os, "close"
            ), mock.patch.object(pull.os, "fstat", return_value=SimpleNamespace(st_dev=1, st_ino=2)), mock.patch.object(
                pull.os.path, "ismount", return_value=True
            ), mock.patch.object(pull.os, "stat", return_value=SimpleNamespace(st_dev=3, st_ino=4)), mock.patch.object(
                pull.os, "fstatvfs"
            ) as capacity:
                self.assertEqual(pull.storage_status(cfg), {"available": False})
                capacity.assert_not_called()

    def test_capacity_guard_fails_closed_and_uses_resume_hysteresis(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.min_free_bytes = 1_000
            runtime = pull.Runtime(cfg)

            with mock.patch.object(pull, "storage_status", return_value={
                "available": True, "total_bytes": 10**12, "free_bytes": cfg.min_free_bytes - 1,
            }):
                with self.assertRaisesRegex(RuntimeError, "reserve reached"):
                    pull.require_storage_capacity(cfg, runtime)
            self.assertTrue(runtime.heartbeat_payload(None)["capacity_blocked"])
            self.assertEqual(runtime.phase, pull.Phase.BLOCKED)

            with mock.patch.object(pull, "storage_status", return_value={"available": True, "total_bytes": 10**12, "free_bytes": 1_000 + pull.CAPACITY_RESUME_HYSTERESIS_BYTES}):
                pull.require_storage_capacity(cfg, runtime)
            self.assertFalse(runtime.heartbeat_payload(None)["capacity_blocked"])

            with mock.patch.object(pull, "storage_status", side_effect=OSError("stat failed")):
                with self.assertRaisesRegex(RuntimeError, "check unavailable"):
                    pull.require_storage_capacity(cfg, runtime)
            self.assertTrue(runtime.heartbeat_payload(None)["capacity_blocked"])

    def test_capacity_guard_prevents_list_download_release_and_cursor_advance(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.min_free_bytes = 1_000
            runtime = pull.Runtime(cfg)
            runtime.cursor_id = 41
            blocked = {"available": True, "total_bytes": 10_000, "free_bytes": 999}
            with mock.patch.object(pull, "storage_status", return_value=blocked), mock.patch.object(
                pull, "request_json"
            ) as request, mock.patch.object(pull, "process_clip") as process, mock.patch.object(
                pull, "release_clips"
            ) as release, self.assertRaisesRegex(RuntimeError, "reserve reached"):
                pull.drain_page(cfg, runtime)
            request.assert_not_called()
            process.assert_not_called()
            release.assert_not_called()
            self.assertEqual(runtime.cursor_id, 41)
            self.assertEqual(runtime.phase, pull.Phase.BLOCKED)

    def test_capacity_hysteresis_survives_restart(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.min_free_bytes = 1_000
            runtime = pull.Runtime(cfg)
            high = {
                "available": True, "total_bytes": 10**12,
                "free_bytes": cfg.min_free_bytes + pull.CAPACITY_RESUME_HYSTERESIS_BYTES,
            }
            self.assertTrue(runtime.reserve_storage(cfg, high))
            low = {"available": True, "total_bytes": 10**12, "free_bytes": cfg.min_free_bytes - 1}
            self.assertFalse(runtime.reserve_storage(cfg, low))
            restarted = pull.Runtime(cfg)
            self.assertTrue(restarted.capacity_blocked)
            self.assertFalse(restarted.reserve_storage(cfg, {
                "available": True, "total_bytes": 10**12,
                "free_bytes": cfg.min_free_bytes + pull.CAPACITY_RESUME_HYSTERESIS_BYTES - 1,
            }))
            self.assertTrue(restarted.reserve_storage(cfg, {
                "available": True, "total_bytes": 10**12,
                "free_bytes": cfg.min_free_bytes + pull.CAPACITY_RESUME_HYSTERESIS_BYTES + 200,
            }))
            # Restart conservatively re-enters blocked hysteresis even after a
            # clean unblock; only a fresh high-watermark stat reopens it.
            self.assertTrue(pull.Runtime(cfg).capacity_blocked)

    def test_capacity_state_write_failure_remains_blocked(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            high = {
                "available": True, "total_bytes": 10**13,
                "free_bytes": cfg.min_free_bytes + pull.CAPACITY_RESUME_HYSTERESIS_BYTES + 200,
            }
            self.assertTrue(runtime.reserve_storage(cfg, high))
            low = {"available": True, "total_bytes": 10**13, "free_bytes": cfg.min_free_bytes - 1}
            with mock.patch.object(pull, "atomic_write", side_effect=OSError("state full")), self.assertRaisesRegex(OSError, "state full"):
                runtime.reserve_storage(cfg, low)
            self.assertTrue(runtime.capacity_blocked)
            self.assertEqual(runtime.capacity_reserved_bytes, 0)
            self.assertTrue(pull.Runtime(cfg).capacity_blocked)

    def test_invalid_clip_size_never_downloads_releases_or_advances_cursor(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            runtime.cursor_id = 41
            storage = {
                "available": True, "total_bytes": 10**13,
                "free_bytes": cfg.min_free_bytes + pull.CAPACITY_RESUME_HYSTERESIS_BYTES,
            }
            for invalid in (None, 0, -1, "100", True):
                clip = {"clip_id": 42, "recording_id": 1, "size_bytes": invalid}
                with self.subTest(size=invalid), mock.patch.object(pull, "storage_status", return_value=storage), mock.patch.object(
                    pull, "request_json", return_value={"clips": [clip]}
                ), mock.patch.object(pull, "process_clip") as process, mock.patch.object(
                    pull, "release_clips"
                ) as release:
                    self.assertFalse(pull.drain_page(cfg, runtime))
                    process.assert_not_called()
                    release.assert_not_called()
                    self.assertEqual(runtime.cursor_id, 41)

    def test_concurrent_capacity_reservations_cannot_cross_floor(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.min_free_bytes = 1_000
            runtime = pull.Runtime(cfg)
            storage = {"available": True, "total_bytes": 10_000, "free_bytes": 1_300}
            # Establish the unblocked side of hysteresis before workers race.
            self.assertTrue(runtime.reserve_storage(cfg, {
                "available": True, "total_bytes": 10**12,
                "free_bytes": cfg.min_free_bytes + pull.CAPACITY_RESUME_HYSTERESIS_BYTES,
            }))
            barrier = threading.Barrier(3)
            results = []

            def reserve():
                barrier.wait()
                results.append(runtime.reserve_storage(cfg, storage, 200))
                barrier.wait()

            workers = [threading.Thread(target=reserve) for _ in range(2)]
            for worker in workers:
                worker.start()
            barrier.wait()
            barrier.wait()
            for worker in workers:
                worker.join()
            self.assertEqual(sorted(results), [False, True])
            self.assertEqual(runtime.capacity_reserved_bytes, 200)
            runtime.release_storage_reservation(200)
            self.assertEqual(runtime.capacity_reserved_bytes, 0)

    def test_idle_transition_preserves_capacity_blocked_phase(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            pull.set_idle_unless_capacity_blocked(runtime)
            self.assertEqual(runtime.phase, pull.Phase.BLOCKED)
            runtime.capacity_blocked = False
            pull.set_idle_unless_capacity_blocked(runtime)
            self.assertEqual(runtime.phase, pull.Phase.IDLE)
    def test_download_verifies_size_and_sha(self):
        with tempfile.TemporaryDirectory() as raw:
            target = Path(raw) / "clip.part"
            response = mock.MagicMock()
            response.__enter__.return_value.read.side_effect = [b"abc", b""]
            with mock.patch.object(pull.urllib.request, "urlopen", return_value=response), target.open("xb") as out:
                pull.download_verified(
                    "https://example.test/clip",
                    out,
                    3,
                    "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
                )
            self.assertEqual(target.read_bytes(), b"abc")

    def test_existing_file_is_verified_before_release(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            final = cfg.output_dir / "recordings" / "clip.mp4"
            final.parent.mkdir()
            final.write_bytes(b"abc")
            clip = {
                "clip_id": 7,
                "recording_id": 13,
                "size_bytes": 3,
                "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
                "relative_path": "recordings/clip.mp4",
                "download_path": "/unused",
                "recording_job_id": 7001,
                "capture_generation": "sha256:generation",
                "capture_sequence": 9,
                "clip_start_at": "2026-08-03T12:00:00Z",
                "clip_end_at": "2026-08-03T12:01:00Z",
            }
            with mock.patch.object(pull, "release_clip") as release:
                self.assertEqual(pull.process_clip(cfg, clip), (7, 3, 0, 0))
                release.assert_called_once_with(cfg, 13, 7)
            sidecar = json.loads(pull.stitch_sidecar_path(final).read_text())
            self.assertEqual(sidecar["recording_job_id"], 7001)
            self.assertEqual(sidecar["capture_generation"], "sha256:generation")
            self.assertEqual(sidecar["capture_sequence"], 9)
            self.assertEqual(sidecar["sha256"], clip["sha256"])

    def test_filtered_poison_page_advances_over_199_exact_existing_files_without_redownload(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            runtime.cursor_id = 811789
            clips = []
            original_files = {}
            for clip_id in range(811791, 811990):
                content = ("clip-%d" % clip_id).encode()
                relative_path = "recordings/%d.mp4" % clip_id
                path = cfg.output_dir / relative_path
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
                stat = path.stat()
                clip = {
                    "clip_id": clip_id,
                    "recording_id": 389,
                    "size_bytes": len(content),
                    "sha256": hashlib.sha256(content).hexdigest(),
                    "relative_path": relative_path,
                    "download_path": "/unused",
                    "clip_start_at": "2026-08-26T15:10:03Z",
                    "clip_end_at": "2026-08-26T15:11:03Z",
                }
                clips.append(clip)
                pull.write_stitch_sidecar(path, clip)
                original_files[path] = (
                    stat.st_ino, stat.st_mtime_ns, content, pull.stitch_sidecar_path(path).read_bytes()
                )

            storage = {"available": True, "total_bytes": 10**13, "free_bytes": 10**13}
            with mock.patch.object(pull, "storage_status", return_value=storage), mock.patch.object(
                pull, "request_json", return_value={"clips": clips}
            ), mock.patch.object(pull, "download_verified") as download, mock.patch.object(
                pull, "release_clips"
            ) as release, mock.patch.object(pull, "log"):
                self.assertTrue(pull.drain_page(cfg, runtime))

            download.assert_not_called()
            release.assert_called_once_with(cfg, clips)
            self.assertEqual(runtime.cursor_id, 811989)
            self.assertEqual(runtime.clips_pulled, 199)
            self.assertEqual(runtime.bytes_pulled, sum(clip["size_bytes"] for clip in clips))
            self.assertEqual(runtime.batch["clips"], 199)
            self.assertEqual(runtime.batch["bytes"], 0)
            self.assertEqual(runtime.batch["failures"], 0)
            self.assertEqual(runtime.last_error, "")
            self.assertEqual(list(cfg.output_dir.rglob("*.part-*")), [])
            self.assertEqual(list(cfg.output_dir.rglob("*.invalid-*")), [])
            for path, (inode, mtime_ns, content, sidecar_bytes) in original_files.items():
                stat = path.stat()
                self.assertEqual((stat.st_ino, stat.st_mtime_ns, path.read_bytes()), (inode, mtime_ns, content))
                self.assertEqual(pull.stitch_sidecar_path(path).read_bytes(), sidecar_bytes)
                sidecar = json.loads(sidecar_bytes)
                self.assertEqual(sidecar["clip_id"], int(path.stem))
                self.assertEqual(sidecar["size_bytes"], len(content))
                self.assertEqual(sidecar["sha256"], hashlib.sha256(content).hexdigest())

    def test_legacy_stitch_sidecar_preserves_null_provenance(self):
        clip = {
            "clip_id": 8,
            "recording_id": 13,
            "size_bytes": 3,
            "sha256": "a" * 64,
            "relative_path": "recordings/legacy.mp4",
            "clip_start_at": "2026-08-03T12:00:00Z",
            "clip_end_at": "2026-08-03T12:01:00Z",
        }
        provenance = pull.stitch_provenance(clip)
        self.assertIsNone(provenance["recording_job_id"])
        self.assertIsNone(provenance["capture_generation"])
        self.assertIsNone(provenance["capture_sequence"])

    def test_unknown_timestamp_contract_survives_sidecar_exactly(self):
        clip = {
            "clip_id": 9, "recording_id": 13, "size_bytes": 3,
            "sha256": "a" * 64, "relative_path": "recordings/unknown.mp4",
            "clip_start_at": "2026-08-03T12:00:00Z", "clip_end_at": "2026-08-03T12:01:00Z",
            "capture_attempt_id": "00000000-0000-4000-8000-000000000001",
            "timestamp_contract_status": "per_clip_probe_unknown",
            "timestamp_contract_reason": "missing_terminal_duration",
        }
        provenance = pull.stitch_provenance(clip)
        self.assertEqual(provenance["schema_version"], 2)
        self.assertEqual(provenance["capture_attempt_id"], clip["capture_attempt_id"])
        self.assertEqual(provenance["timestamp_contract_status"], "per_clip_probe_unknown")
        self.assertEqual(provenance["timestamp_contract_reason"], "missing_terminal_duration")
        self.assertIsNone(provenance["timestamp_contract"])

    def test_complete_timestamp_contract_survives_sidecar_exactly(self):
        contract = {
            "version": 1, "mode": "muxed_source_copy", "audio_selection": "first_optional",
            "tracks": [{"stream_index": 0, "media_type": "video",
                        "time_base_num": 1, "time_base_den": 1000,
                        "first_timestamp": 0, "last_timestamp": 1000,
                        "last_duration": 40, "unit_count": 26,
                        "codec_signature_sha256": "b" * 64}],
        }
        clip = {
            "clip_id": 10, "recording_id": 13, "size_bytes": 3,
            "sha256": "a" * 64, "relative_path": "recordings/complete.mp4",
            "clip_start_at": "2026-08-03T12:00:00Z", "clip_end_at": "2026-08-03T12:01:00Z",
            "capture_attempt_id": "00000000-0000-4000-8000-000000000002",
            "timestamp_contract_version": "continuous-source-pts-v1",
            "timestamp_contract_status": "per_clip_probe_complete",
            "timestamp_contract": contract,
        }
        provenance = pull.stitch_provenance(clip)
        self.assertEqual(provenance["schema_version"], 2)
        self.assertEqual(provenance["timestamp_contract_version"], "continuous-source-pts-v1")
        self.assertEqual(provenance["timestamp_contract_status"], "per_clip_probe_complete")
        self.assertEqual(provenance["timestamp_contract"], contract)
        self.assertIsNone(provenance["timestamp_contract_reason"])

    def raw_publication_fixture(self, raw):
        cfg = self.config(Path(raw))
        final = cfg.output_dir / "recordings" / "clip.mp4"
        final.parent.mkdir()
        clip = {
            "clip_id": 7, "recording_id": 13, "size_bytes": 3,
            "sha256": hashlib.sha256(b"abc").hexdigest(),
            "relative_path": "recordings/clip.mp4",
            "download_path": "/unused",
        }
        return cfg, final, clip

    def test_checksum_mismatch_is_preserved_without_redownload(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg, final, clip = self.raw_publication_fixture(raw)
            final.write_bytes(b"wrong")
            before = final.stat()
            with mock.patch.object(pull, "request_json") as request, mock.patch.object(
                pull, "release_clip"
            ) as release, self.assertRaises(pull.ExistingFileMismatch):
                pull.process_clip(cfg, clip)
            request.assert_not_called()
            release.assert_not_called()
            self.assertEqual(final.read_bytes(), b"wrong")
            self.assertEqual(final.stat().st_ino, before.st_ino)
            self.assertEqual(list(final.parent.iterdir()), [final])

    def test_directory_conflict_refuses_without_leaking_descriptors(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg, final, clip = self.raw_publication_fixture(raw)
            final.mkdir()
            retained = final / "retained"
            retained.write_bytes(b"retained")
            before = final.stat()
            descriptors = len(os.listdir("/dev/fd"))
            with mock.patch.object(pull, "request_json") as request, mock.patch.object(
                pull, "release_clip"
            ) as release:
                for _ in range(32):
                    with self.assertRaises(pull.ExistingFileMismatch):
                        pull.process_clip(cfg, clip)
                    self.assertEqual(len(os.listdir("/dev/fd")), descriptors)
            request.assert_not_called()
            release.assert_not_called()
            self.assertEqual(final.stat().st_ino, before.st_ino)
            self.assertEqual(retained.read_bytes(), b"retained")
            self.assertEqual(list(final.parent.iterdir()), [final])

    def test_ordinary_raw_download_preserves_retained_legacy_partial_links(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg, final, clip = self.raw_publication_fixture(raw)
            retained = final.with_name("retained.mp4")
            retained.write_bytes(b"retained")
            old_partial = final.with_name(final.name + ".part-7")
            old_sidecar_tmp = final.with_name(final.name + ".stoarama.json.tmp")
            os.link(retained, old_partial)
            os.link(retained, old_sidecar_tmp)
            response = mock.MagicMock()
            response.__enter__.return_value.read.side_effect = [b"abc", b""]
            with mock.patch.object(pull.urllib.request, "urlopen", return_value=response), mock.patch.object(
                pull, "request_json", return_value={"url": "https://example.test/clip"}
            ), mock.patch.object(pull, "release_clip") as release:
                self.assertEqual(pull.process_clip(cfg, clip), (7, 3, 3, 0))
            release.assert_called_once_with(cfg, 13, 7)
            self.assertEqual(final.read_bytes(), b"abc")
            self.assertEqual(retained.read_bytes(), b"retained")
            self.assertEqual(old_partial.stat().st_ino, retained.stat().st_ino)
            self.assertEqual(old_sidecar_tmp.stat().st_ino, retained.stat().st_ino)
            self.assertEqual(list(final.parent.glob(".stoarama-raw.part-*")), [])

    def test_ordinary_raw_replay_preserves_conflicting_canonical_sidecar_alias(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg, final, clip = self.raw_publication_fixture(raw)
            final.write_bytes(b"abc")
            retained = final.with_name("retained.mp4")
            retained.write_bytes(b"retained media")
            sidecar = pull.stitch_sidecar_path(final)
            os.link(retained, sidecar)
            before = retained.stat()
            with mock.patch.object(pull, "release_clip") as release, self.assertRaises(pull.ExistingFileMismatch):
                pull.process_clip(cfg, clip)
            release.assert_not_called()
            self.assertEqual((sidecar.stat().st_ino, sidecar.stat().st_nlink), (before.st_ino, before.st_nlink))
            self.assertEqual(retained.read_bytes(), b"retained media")
            self.assertEqual(final.read_bytes(), b"abc")

    def test_ordinary_raw_replay_preserves_equivalent_legacy_sidecar_bytes(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg, final, clip = self.raw_publication_fixture(raw)
            final.write_bytes(b"abc")
            clip.update(clip_start_at="2026-09-12T10:30:00Z", clip_end_at="2026-09-12T10:31:00Z")
            _, alternate = pull.stitch_sidecar_payloads(clip)
            sidecar = pull.stitch_sidecar_path(final)
            sidecar.write_bytes(alternate)
            alias = final.parent / "original-sidecar"
            os.link(sidecar, alias)
            before = pull.file_identity(sidecar.stat())
            with mock.patch.object(pull, "release_clip") as release:
                pull.process_clip(cfg, clip)
            release.assert_called_once()
            self.assertEqual(pull.file_identity(sidecar.stat()), before)
            self.assertEqual(sidecar.read_bytes(), alternate)
            self.assertEqual(sidecar.stat().st_ino, alias.stat().st_ino)
            self.assertEqual(sidecar.stat().st_nlink, 2)

    def test_exclusive_stage_refuses_preexisting_inode(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg, final, clip = self.raw_publication_fixture(raw)
            previous = final.parent / ".stoarama-raw.part-1234"
            previous.write_bytes(b"previous")
            before = previous.stat()
            with mock.patch.object(pull.uuid, "uuid4", return_value=SimpleNamespace(int=1234)), mock.patch.object(
                pull, "request_json", return_value={"url": "https://example.test/clip"}
            ), mock.patch.object(pull.urllib.request, "urlopen") as download, mock.patch.object(
                pull, "release_clip"
            ) as release, self.assertRaises(FileExistsError):
                pull.process_clip(cfg, clip)
            download.assert_not_called()
            release.assert_not_called()
            self.assertEqual(previous.read_bytes(), b"previous")
            self.assertEqual(previous.stat().st_ino, before.st_ino)
            self.assertFalse(final.exists())

    def test_ordinary_download_retry_uses_fresh_stage(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg, final, clip = self.raw_publication_fixture(raw)
            stages = []
            first, second = mock.MagicMock(), mock.MagicMock()
            def interrupted(*args):
                stages.append(next(final.parent.glob(".stoarama-raw.part-*")))
                raise socket.timeout("synthetic timeout")
            chunks = iter([b"abc", b""])
            def completed(*args):
                stages.append(next(final.parent.glob(".stoarama-raw.part-*")))
                return next(chunks)
            first.__enter__.return_value.read.side_effect = interrupted
            second.__enter__.return_value.read.side_effect = completed
            with mock.patch.object(pull.urllib.request, "urlopen", side_effect=[first, second]), mock.patch.object(
                pull, "request_json", return_value={"url": "https://example.test/clip"}
            ), mock.patch.object(pull.time, "sleep"), mock.patch.object(pull, "release_clip") as release:
                self.assertEqual(pull.process_clip(cfg, clip), (7, 3, 3, 1))
            release.assert_called_once_with(cfg, 13, 7)
            self.assertNotEqual(stages[0], stages[1])
            self.assertEqual(final.read_bytes(), b"abc")
            self.assertEqual(list(final.parent.glob(".stoarama-raw.part-*")), [])

    def test_interrupted_ordinary_download_removes_only_own_stage(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg, final, clip = self.raw_publication_fixture(raw)
            previous = final.parent / ".stoarama-raw.part-1234"
            previous.write_bytes(b"previous")
            response = mock.MagicMock()
            response.__enter__.return_value.read.side_effect = [b"ab", KeyboardInterrupt()]
            with mock.patch.object(pull.urllib.request, "urlopen", return_value=response), mock.patch.object(
                pull, "request_json", return_value={"url": "https://example.test/clip"}
            ), mock.patch.object(pull, "release_clip") as release, self.assertRaises(KeyboardInterrupt):
                pull.process_clip(cfg, clip)
            release.assert_not_called()
            self.assertEqual(list(final.parent.iterdir()), [previous])
            self.assertEqual(previous.read_bytes(), b"previous")

    def test_concurrent_ordinary_publication_never_overwrites(self):
        for winner in (b"xyz", b"abc"):
            with self.subTest(winner=winner), tempfile.TemporaryDirectory() as raw:
                cfg, final, clip = self.raw_publication_fixture(raw)
                response = mock.MagicMock()
                response.__enter__.return_value.read.side_effect = [b"abc", b""]
                observed = []
                def prepare():
                    # Another process publishes after the initial absence check.
                    subprocess.run([sys.executable, "-c", "import sys; from pathlib import Path; Path(sys.argv[1]).write_bytes(bytes.fromhex(sys.argv[2]))", str(final), winner.hex()], check=True)
                    observed.append(final.stat().st_ino)
                    return {"url": "https://example.test/clip"}
                with mock.patch.object(pull.urllib.request, "urlopen", return_value=response), mock.patch.object(
                    pull, "release_clip"
                ) as release:
                    if winner == b"abc":
                        self.assertEqual(pull.process_clip(cfg, clip, prepare_download=prepare), (7, 3, 3, 0))
                        release.assert_called_once_with(cfg, 13, 7)
                    else:
                        with self.assertRaises(pull.ExistingFileMismatch):
                            pull.process_clip(cfg, clip, prepare_download=prepare)
                        release.assert_not_called()
                        self.assertFalse(pull.stitch_sidecar_path(final).exists())
                self.assertEqual(final.read_bytes(), winner)
                self.assertEqual(final.stat().st_ino, observed[0])
                self.assertEqual(list(final.parent.glob(".stoarama-raw.part-*")), [])

    def test_failed_clip_does_not_block_later_downloads_or_advance_past_it(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            clips = [{"clip_id": value, "recording_id": 1, "size_bytes": 10} for value in (1, 2, 3)]

            def process(_cfg, clip, release=True):
                if clip["clip_id"] == 2:
                    raise RuntimeError("poison")
                return clip["clip_id"], 10, 10, 0

            with mock.patch.object(pull, "storage_status", return_value={"available": True, "total_bytes": 10**12, "free_bytes": 10**12}), mock.patch.object(pull, "request_json", return_value={"clips": clips}), mock.patch.object(
                pull, "process_clip", side_effect=process
            ):
                self.assertTrue(pull.drain_page(cfg, runtime))
            self.assertEqual(runtime.cursor_id, 1)
            self.assertEqual(runtime.clips_pulled, 1)
            self.assertEqual(runtime.bytes_pulled, 10)
            self.assertEqual(runtime.last_error, "1 of 3 clips failed; first clip 2: poison")
            persisted = json.loads(cfg.progress_file.read_text())
            self.assertEqual(persisted["after_id"], 1)

    def test_release_failure_is_reported_to_heartbeat(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            clip = {"clip_id": 1, "recording_id": 3, "size_bytes": 10}
            with mock.patch.object(pull, "storage_status", return_value={"available": True, "total_bytes": 10**12, "free_bytes": 10**12}), mock.patch.object(pull, "request_json", return_value={"clips": [clip]}), mock.patch.object(
                pull, "process_clip", return_value=(1, 10, 10, 0)
            ), mock.patch.object(pull, "release_clips", side_effect=RuntimeError("release denied")):
                self.assertFalse(pull.drain_page(cfg, runtime))
            self.assertEqual(runtime.cursor_id, 0)
            self.assertEqual(runtime.last_error, "1 of 1 clips failed; first clip 1: release denied")

    def test_heartbeat_survives_outage_bookkeeping_failure(self):
        # A throw inside the failure handler used to escape and kill the heartbeat
        # thread, freezing the server's view of a client that kept draining.
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            stop_event = threading.Event()
            beats = []

            def flaky_post(*_args, **_kwargs):
                beats.append(1)
                if len(beats) >= 3:
                    stop_event.set()
                raise urllib.error.URLError(socket.gaierror("name resolution"))

            with mock.patch.object(pull, "heartbeat_request_json", side_effect=flaky_post), mock.patch.object(
                pull, "atomic_write", side_effect=OSError("no space left on device")
            ), mock.patch.object(pull, "HEARTBEAT_INTERVAL_SEC", 0):
                pull.heartbeat_loop(cfg, runtime, stop_event)

            # Loop kept beating through both the transport error and the failed
            # bookkeeping write, instead of dying on the first one.
            self.assertGreaterEqual(len(beats), 3)

    def test_heartbeat_applies_remote_protocol_to_next_advertisement(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            stop_event = threading.Event()
            payloads = []

            def heartbeat(_cfg, body, challenge):
                payloads.append(body)
                if len(payloads) == 2:
                    stop_event.set()
                return {"ok": True, "joined_delivery_accepted": True,
                        "joined_protocol_version": 1, "joined_protocol_generation": 3,
                        "listing_enabled": True, "stitch_enabled": False,
                        "stitch_deletion_enabled": False, "cleanup_release_generation": 1}

            with mock.patch.object(pull, "heartbeat_request_json", side_effect=heartbeat), \
                 mock.patch.object(pull, "HEARTBEAT_INTERVAL_SEC", 0):
                pull.heartbeat_loop(cfg, runtime, stop_event)

            self.assertEqual([body["joined_protocol_version"] for body in payloads], [0, 1])
            self.assertTrue(cfg.listing_enabled.is_set())
            self.assertEqual(payloads[0]["cursor_id"], payloads[1]["cursor_id"])
            self.assertEqual(payloads[0]["clips_pulled"], payloads[1]["clips_pulled"])

    def test_update_check_runs_immediately_on_startup(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            stop_event = threading.Event()
            inventory_stop_event = threading.Event()
            joined_stop_event = threading.Event()
            ready = threading.Event()
            with mock.patch.object(pull, "stage_update", return_value="new-version") as stage:
                pull.update_loop(cfg, runtime, stop_event, inventory_stop_event, ready, joined_stop_event)
            stage.assert_called_once_with(cfg)
            self.assertTrue(inventory_stop_event.is_set())
            self.assertTrue(joined_stop_event.is_set())
            self.assertTrue(ready.is_set())
            self.assertEqual(runtime.phase, pull.Phase.STARTING)

    def test_update_exec_waits_for_inventory_without_blocking_delivery_thread(self):
        ready = threading.Event()
        ready.set()
        inventory_release = threading.Event()

        def inventory_work():
            inventory_release.wait()

        inventory_worker = threading.Thread(target=inventory_work)
        inventory_worker.start()
        try:
            self.assertFalse(pull.update_can_exec(ready, inventory_worker))
            # The check is nonblocking: the caller can keep draining clips while
            # a slow NAS read reaches its cooperative cancellation point.
            self.assertTrue(inventory_worker.is_alive())
            inventory_release.set()
            inventory_worker.join(timeout=1)
            self.assertTrue(pull.update_can_exec(ready, inventory_worker))
            stopping = threading.Event()
            stopping.set()
            self.assertFalse(pull.update_can_exec(ready, inventory_worker, stopping))
        finally:
            inventory_release.set()
            inventory_worker.join(timeout=1)

    def test_update_exec_waits_for_joined_range_boundary(self):
        ready = threading.Event()
        ready.set()
        joined_release = threading.Event()

        def joined_work():
            joined_release.wait()

        joined_worker = threading.Thread(target=joined_work)
        joined_worker.start()
        stopped_inventory = mock.Mock()
        stopped_inventory.is_alive.return_value = False
        try:
            self.assertFalse(pull.update_can_exec(ready, stopped_inventory, joined_worker=joined_worker))
            joined_release.set()
            joined_worker.join(timeout=1)
            self.assertTrue(pull.update_can_exec(ready, stopped_inventory, joined_worker=joined_worker))
        finally:
            joined_release.set()
            joined_worker.join(timeout=1)

    def test_update_exec_failure_is_terminal_and_bounded(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            with mock.patch.object(pull, "mark_runtime") as mark, mock.patch.object(
                pull.os, "execve", side_effect=OSError("secret-bearing operating-system detail")
            ), self.assertRaisesRegex(pull.SelfUpdateExecError, "failed to activate staged NAS client") as caught:
                pull.exec_candidate(cfg, runtime)
            mark.assert_called_once_with(cfg, runtime, pull.PreviousExit.SELF_UPDATE.value)
            self.assertNotIn("secret-bearing", str(caught.exception))

    def test_joined_background_stays_dormant_before_activation_generation(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            runtime.apply_joined_protocol_response({
                "ok": True, "joined_delivery_accepted": True,
                "joined_protocol_version": 1,
                "joined_protocol_generation": pull.JOINED_BACKGROUND_MIN_GENERATION - 1,
            })

            class OneWaitStop:
                def __init__(self): self.stopped = False
                def is_set(self): return self.stopped
                def wait(self, _timeout): self.stopped = True; return True

            with mock.patch.object(pull, "drain_joined") as drain:
                pull.joined_loop(cfg, runtime, OneWaitStop())
            drain.assert_not_called()

    def test_inventory_dirty_sync_stops_between_batches_and_preserves_unsent_rows(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            inventory = pull.Inventory(cfg)
            with inventory.lock:
                for clip_id in range(1, pull.INVENTORY_SYNC_BATCH + 2):
                    inventory._upsert({
                        "clip_id": clip_id, "recording_id": 1,
                        "relative_path": "recordings/%d.mp4" % clip_id,
                        "size_bytes": 1, "sha256": "a" * 64,
                    }, "present", pull.utc_now_precise(), 1, commit=False)
                inventory.db.commit()
            stop_event = threading.Event()
            calls = []

            def publish(*_args, **kwargs):
                calls.append(kwargs["body"])
                stop_event.set()
                return {}

            with mock.patch.object(pull, "request_json", side_effect=publish):
                inventory.sync_dirty(cfg, stop_event=stop_event)
            self.assertEqual(len(calls), 1)
            remaining = inventory.db.execute("SELECT COUNT(*) FROM files WHERE dirty=1").fetchone()[0]
            self.assertEqual(remaining, 1)
            inventory.close()

    def test_inventory_empty_full_scan_establishes_generation(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            inventory = pull.Inventory(cfg)
            calls = []

            def publish(*_args, **kwargs):
                calls.append(kwargs["body"])
                return {}

            with mock.patch.object(pull, "request_json", side_effect=publish):
                inventory.sync_dirty(cfg, generation="scan-empty", scan_started_at="2026-10-27T00:00:00Z")
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0]["generation"], "scan-empty")
            self.assertFalse(calls[0]["complete"])
            self.assertEqual(calls[0]["files"], [])
            self.assertEqual(calls[0]["unmatched_files"], [])
            inventory.close()

    def test_live_window_installed_worker_polls_day_and_only_verifies_files(self):
        class WorkerTestComplete(Exception):
            pass

        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.validate = mock.Mock()

            def thread(target, args=(), kwargs=None, **_):
                if target is pull.cleanup_loop:
                    stop = mock.Mock()
                    stop.wait.side_effect = [False, False, False, False, True]
                    target(cfg, args[1], stop, **kwargs)
                    raise WorkerTestComplete()
                return mock.Mock()

            with mock.patch.multiple(
                pull, CLIENT_VERSION=pull.LIVE_WINDOW_DAY_CLIENT_VERSION, acquire_lock=mock.DEFAULT,
                Inventory=mock.DEFAULT, mark_runtime=mock.DEFAULT, CleanupBatchAPI=mock.DEFAULT,
                cleanup_replay_receipts=mock.DEFAULT, cleanup_day_cycle=mock.DEFAULT,
                cleanup_batch_v2=mock.DEFAULT, cleanup_batch=mock.DEFAULT,
            ) as workers, mock.patch.object(pull.threading, "Thread", thread), mock.patch.object(pull.signal, "signal"):
                progress = mock.Mock()
                for name in ("cleanup_day_cycle", "cleanup_replay_receipts"):
                    progress.attach_mock(workers[name], name)
                workers["cleanup_day_cycle"].side_effect = [True, True, True, False]
                workers["cleanup_batch_v2"].side_effect = pull.CleanupProtocolUnsupported("fixture")
                with self.assertRaises(WorkerTestComplete):
                    pull.run(cfg)
                self.assertEqual([entry[0] for entry in progress.mock_calls],
                                 ["cleanup_day_cycle", "cleanup_replay_receipts"] * 4)
                for call in workers["cleanup_replay_receipts"].call_args_list:
                    self.assertEqual(call.kwargs["budget"], pull.CLEANUP_REPLAY_BUDGET_SEC)
                self.assertIs(workers["cleanup_batch_v2"].call_args.kwargs["dry_run_only"], True)
                workers["cleanup_batch"].assert_not_called()

    def test_run_activates_quiescent_update_before_storage_work(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.validate = mock.Mock()
            fake_inventory = mock.Mock()
            fake_lock = mock.Mock()
            started = []

            class FakeThread:
                def __init__(self, target, args=(), kwargs=None, **_kwargs):
                    self.target = target
                    self.args = args
                    if target is pull.cleanup_loop:
                        self.verification_only = kwargs == {"verification_only": True}
                        if not self.verification_only:
                            raise AssertionError("installed worker must start verification-only")
                    self.alive = target not in (pull.inventory_loop, pull.listing_proof_loop, pull.joined_loop, pull.cleanup_loop, pull.stitch_loop, pull.r2_copy_loop)

                def start(self):
                    started.append(self.target)
                    if self.target is pull.update_loop:
                        self.target(*self.args)

                def is_alive(self):
                    return self.alive

                def join(self, timeout=None):
                    del timeout

            with mock.patch.object(pull, "acquire_lock", return_value=fake_lock), mock.patch.object(
                pull, "Inventory", return_value=fake_inventory
            ), mock.patch.object(pull.threading, "Thread", FakeThread), mock.patch.object(
                pull.signal, "signal"
            ), mock.patch.object(pull, "mark_runtime") as mark, mock.patch.object(
                pull, "stage_update", return_value="new-version"
            ), mock.patch.object(
                pull, "check_storage", side_effect=AssertionError("storage work ran before update gate")
            ), mock.patch.object(
                pull.os, "execve", side_effect=OSError("activation failed")
            ) as activate, self.assertRaisesRegex(pull.SelfUpdateExecError, "failed to activate"):
                pull.run(cfg)
            activate.assert_called_once()
            # The lane must exist while OFF so a later heartbeat can enable it.
            self.assertFalse(cfg.stitch_enabled)
            self.assertIn(pull.stitch_loop, started)
            self.assertIn(pull.cleanup_loop, started)
            self.assertEqual(mark.call_args_list[-1].args[2], pull.PreviousExit.SELF_UPDATE.value)

    def test_signal_during_delivery_never_activates_staged_candidate(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.validate = mock.Mock()
            fake_inventory = mock.Mock()
            fake_lock = mock.Mock()
            handlers = []
            inventory_threads = []

            class FakeThread:
                def __init__(self, target, args=(), **_kwargs):
                    self.target = target
                    self.args = args
                    self.alive = True
                    if target is pull.inventory_loop:
                        inventory_threads.append(self)

                def start(self):
                    if self.target is pull.update_loop:
                        self.target(*self.args)

                def is_alive(self):
                    return self.alive

                def join(self, timeout=None):
                    del timeout
                    self.alive = False

            def remember_handler(_signal_number, handler):
                handlers.append(handler)

            def stop_during_drain(*_args, **_kwargs):
                handlers[0](None, None)
                inventory_threads[0].alive = False
                return False

            with mock.patch.object(pull, "acquire_lock", return_value=fake_lock), mock.patch.object(
                pull, "Inventory", return_value=fake_inventory
            ), mock.patch.object(pull.threading, "Thread", FakeThread), mock.patch.object(
                pull.signal, "signal", side_effect=remember_handler
            ), mock.patch.object(pull, "mark_runtime"), mock.patch.object(
                pull, "stage_update", return_value="new-version"
            ), mock.patch.object(pull, "check_storage"), mock.patch.object(
                pull, "require_storage_capacity"
            ), mock.patch.object(
                pull, "drain_page", side_effect=stop_during_drain
            ), mock.patch.object(pull, "exec_candidate") as activate:
                self.assertEqual(pull.run(cfg), 0)
            activate.assert_not_called()

    def test_run_does_not_starve_joined_ledger_behind_endless_healthy_raw_pages(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.validate = mock.Mock()
            fake_inventory = mock.Mock()
            fake_lock = mock.Mock()
            handlers = []
            events = []
            allow_joined_ack = threading.Event()
            joined_acked = threading.Event()
            real_thread = threading.Thread
            real_runtime = pull.Runtime
            joined_threads = []

            class FakeThread:
                background_targets = {
                    pull.heartbeat_loop, pull.storage_probe_loop, pull.update_loop, pull.inventory_loop, pull.listing_proof_loop,
                }

                def __init__(self, target, args=(), **kwargs):
                    self.target = target
                    self.args = args
                    self.worker = None
                    self.alive = True
                    self.kwargs = kwargs
                    if target is pull.joined_loop:
                        joined_threads.append(self)

                def start(self):
                    if self.target not in self.background_targets:
                        self.worker = real_thread(target=self.target, args=self.args, daemon=True)
                        self.worker.start()

                def is_alive(self):
                    return self.worker.is_alive() if self.worker is not None else self.alive

                def join(self, timeout=None):
                    self.alive = False
                    if self.worker is not None:
                        self.worker.join(timeout)

            def runtime_factory(config, inventory=None):
                runtime = real_runtime(config, inventory)
                runtime.apply_joined_protocol_response({
                    "ok": True, "joined_delivery_accepted": True,
                    "joined_protocol_version": 1,
                    "joined_protocol_generation": pull.JOINED_BACKGROUND_MIN_GENERATION,
                })
                return runtime

            def remember_handler(_signal_number, handler):
                handlers.append(handler)

            def endless_raw(*_args, **_kwargs):
                page = 1 + sum(event.startswith("raw_page_") for event in events)
                events.append("raw_page_%d" % page)
                if page == 1:
                    allow_joined_ack.set()
                    joined_acked.wait(1)
                if (joined_acked.is_set() and page >= 2) or page >= 4:
                    handlers[0](None, None)
                return True

            def download_and_ack_ledger(*_args, **_kwargs):
                events.append("ledger_downloaded")
                if not allow_joined_ack.wait(1):
                    self.fail("joined ledger ran before the first raw page could complete")
                events.append("ledger_acked")
                joined_acked.set()
                return True

            with mock.patch.object(pull, "acquire_lock", return_value=fake_lock), mock.patch.object(
                pull, "Inventory", return_value=fake_inventory
            ), mock.patch.object(pull, "Runtime", side_effect=runtime_factory), mock.patch.object(
                pull.threading, "Thread", FakeThread
            ), mock.patch.object(pull.signal, "signal", side_effect=remember_handler), mock.patch.object(
                pull, "mark_runtime"
            ), mock.patch.object(pull, "check_storage"), mock.patch.object(
                pull, "require_storage_capacity"
            ), mock.patch.object(pull, "drain_page", side_effect=endless_raw), mock.patch.object(
                pull, "drain_joined", side_effect=download_and_ack_ledger
            ), mock.patch.object(pull, "maybe_run_native_stitch", return_value=False):
                self.assertEqual(pull.run(cfg), 0)

            self.assertTrue(joined_acked.is_set(), events)
            self.assertEqual(len(joined_threads), 1)
            ack_index = events.index("ledger_acked")
            self.assertTrue(any(event.startswith("raw_page_") for event in events[:ack_index]), events)
            self.assertTrue(any(event.startswith("raw_page_") for event in events[ack_index + 1:]), events)

    def test_joined_failure_does_not_stop_raw_pages(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.validate = mock.Mock()
            fake_inventory = mock.Mock()
            fake_lock = mock.Mock()
            handlers = []
            raw_pages = []
            joined_failed = threading.Event()
            real_thread = threading.Thread
            real_runtime = pull.Runtime

            class FakeThread:
                background_targets = {
                    pull.heartbeat_loop, pull.storage_probe_loop, pull.update_loop, pull.inventory_loop, pull.listing_proof_loop,
                }
                def __init__(self, target, args=(), **_kwargs):
                    self.target, self.args, self.worker, self.alive = target, args, None, True
                def start(self):
                    if self.target not in self.background_targets:
                        self.worker = real_thread(target=self.target, args=self.args, daemon=True)
                        self.worker.start()
                def is_alive(self):
                    return self.worker.is_alive() if self.worker is not None else self.alive
                def join(self, timeout=None):
                    self.alive = False
                    if self.worker is not None:
                        self.worker.join(timeout)

            def runtime_factory(config, inventory=None):
                runtime = real_runtime(config, inventory)
                runtime.apply_joined_protocol_response({
                    "ok": True, "joined_delivery_accepted": True,
                    "joined_protocol_version": 1,
                    "joined_protocol_generation": pull.JOINED_BACKGROUND_MIN_GENERATION,
                })
                return runtime

            def remember_handler(_signal_number, handler):
                handlers.append(handler)

            def raw_page(*_args, **_kwargs):
                raw_pages.append(len(raw_pages) + 1)
                if len(raw_pages) == 1:
                    self.assertTrue(joined_failed.wait(1))
                if len(raw_pages) == 2:
                    handlers[0](None, None)
                return True

            def joined_failure(*_args, **_kwargs):
                joined_failed.set()
                raise RuntimeError("typed joined failure")

            with mock.patch.object(pull, "acquire_lock", return_value=fake_lock), mock.patch.object(
                pull, "Inventory", return_value=fake_inventory
            ), mock.patch.object(pull, "Runtime", side_effect=runtime_factory), mock.patch.object(
                pull.threading, "Thread", FakeThread
            ), mock.patch.object(pull.signal, "signal", side_effect=remember_handler), mock.patch.object(
                pull, "mark_runtime"
            ), mock.patch.object(pull, "check_storage"), mock.patch.object(
                pull, "require_storage_capacity"
            ), mock.patch.object(pull, "drain_page", side_effect=raw_page), mock.patch.object(
                pull, "drain_joined", side_effect=joined_failure
            ):
                self.assertEqual(pull.run(cfg), 0)

            self.assertEqual(raw_pages, [1, 2])
            self.assertTrue(joined_failed.is_set())

    def test_stuck_joined_worker_never_marks_clean_or_releases_process_lock(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.validate = mock.Mock()
            fake_inventory = mock.Mock()
            fake_lock = mock.Mock()
            handlers = []

            class FakeThread:
                def __init__(self, target, args=(), **_kwargs):
                    self.target = target
                    self.args = args
                    self.alive = target is pull.joined_loop
                def start(self): pass
                def is_alive(self): return self.alive
                def join(self, timeout=None): del timeout

            def remember_handler(_signal_number, handler):
                handlers.append(handler)

            def stop_raw(*_args, **_kwargs):
                handlers[0](None, None)
                return False

            with mock.patch.object(pull, "acquire_lock", return_value=fake_lock), mock.patch.object(
                pull, "Inventory", return_value=fake_inventory
            ), mock.patch.object(pull.threading, "Thread", FakeThread), mock.patch.object(
                pull.signal, "signal", side_effect=remember_handler
            ), mock.patch.object(pull, "mark_runtime") as mark, mock.patch.object(
                pull, "check_storage"
            ), mock.patch.object(pull, "require_storage_capacity"), mock.patch.object(
                pull, "drain_page", side_effect=stop_raw
            ), self.assertRaisesRegex(RuntimeError, "joined delivery worker did not stop"):
                pull.run(cfg)

            self.assertIn(
                mock.call(cfg, mock.ANY, pull.PreviousExit.UNCLEAN_PROCESS.value),
                mark.call_args_list,
            )
            self.assertNotIn(mock.call(cfg, mock.ANY, pull.PreviousExit.CLEAN.value), mark.call_args_list)
            fake_lock.close.assert_not_called()
            fake_inventory.close.assert_not_called()

    def test_inventory_hash_cancellation_commits_progress_without_completing_scan(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.inventory_hash_mbps = 1
            content = b"x" * (2 * 1024 * 1024)
            clip = {
                "clip_id": 1, "recording_id": 1, "relative_path": "recordings/1.mp4",
                "size_bytes": len(content), "sha256": hashlib.sha256(content).hexdigest(),
            }
            path = cfg.output_dir / clip["relative_path"]
            path.parent.mkdir(parents=True)
            path.write_bytes(content)
            pull.write_stitch_sidecar(path, clip)
            inventory = pull.Inventory(cfg)
            stop_event = threading.Event()
            original_wait = stop_event.wait
            reads = 0

            def cancel_after_first_chunk(delay):
                nonlocal reads
                reads += 1
                if reads == 1:
                    stop_event.set()
                    return True
                return original_wait(delay)

            with mock.patch.object(stop_event, "wait", side_effect=cancel_after_first_chunk), mock.patch.object(
                pull, "request_json", return_value={}
            ) as request:
                inventory.full_scan(cfg, stop_event)
            summary = inventory.summary()
            self.assertIsNone(summary["scan_completed_at"])
            self.assertEqual(summary["scan_rows_skipped"], 0)
            self.assertFalse(any(call.kwargs.get("body", {}).get("complete") for call in request.mock_calls))
            inventory.close()

    def test_inventory_final_sync_cancellation_never_promotes_missing_or_complete(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            inventory = pull.Inventory(cfg)
            with inventory.lock:
                inventory.db.execute(
                    """INSERT INTO unmatched_files
                       (relative_path,size_bytes,sha256,state,seen_generation,scan_pass,client_updated_at,dirty)
                       VALUES ('old.mp4',1,?,'present','live','','2000-01-01T00:00:00Z',0)""",
                    ("a" * 64,),
                )
                inventory.db.commit()
            stop_event = threading.Event()
            original_sync = inventory.sync_dirty
            sync_calls = 0

            def cancel_final_sync(*args, **kwargs):
                nonlocal sync_calls
                sync_calls += 1
                stop_event.set()
                return original_sync(*args, **kwargs)

            with mock.patch.object(inventory, "sync_dirty", side_effect=cancel_final_sync), mock.patch.object(
                pull, "request_json", return_value={}
            ) as request:
                inventory.full_scan(cfg, stop_event)
            self.assertEqual(sync_calls, 1)
            state = inventory.db.execute(
                "SELECT state FROM unmatched_files WHERE relative_path='old.mp4'"
            ).fetchone()[0]
            self.assertEqual(state, "present")
            self.assertIsNone(inventory.summary()["scan_completed_at"])
            self.assertFalse(any(call.kwargs.get("body", {}).get("complete") for call in request.mock_calls))
            inventory.close()

    def test_exhausted_retries_are_reported_for_download_and_release(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            runtime = pull.Runtime(cfg)
            clips = [{"clip_id": value, "recording_id": 3, "size_bytes": 10} for value in (1, 2)]
            download_error = pull.RetryExhausted(RuntimeError("download failed"), 2)
            release_error = pull.RetryExhausted(RuntimeError("release failed"), 2)

            def process(_cfg, clip, release=True):
                if clip["clip_id"] == 2:
                    raise download_error
                return 1, 10, 10, 0

            def retry(operation, clip_id, phase):
                if phase == "drain-list":
                    return operation(), 0
                raise release_error

            with mock.patch.object(pull, "storage_status", return_value={"available": True, "total_bytes": 10**12, "free_bytes": 10**12}), mock.patch.object(pull, "request_json", return_value={"clips": clips}), mock.patch.object(
                pull, "process_clip", side_effect=process
            ), mock.patch.object(pull, "retry_transient", side_effect=retry):
                self.assertFalse(pull.drain_page(cfg, runtime))
            self.assertEqual(runtime.batch["retries"], 4)
            self.assertEqual(runtime.batch["failures"], 2)

    def test_retry_transient_retries_dns_and_rejects_permanent_errors(self):
        transient = urllib.error.URLError(socket.gaierror(-2, "name resolution failed"))
        operation = mock.Mock(side_effect=[transient, "ok"])
        with mock.patch.object(pull.time, "sleep"):
            self.assertEqual(pull.retry_transient(operation, 7, "download"), ("ok", 1))
        permanent = mock.Mock(side_effect=ValueError("invalid"))
        with self.assertRaisesRegex(ValueError, "invalid"):
            pull.retry_transient(permanent, 7, "download")
        self.assertEqual(permanent.call_count, 1)
        exhausted = mock.Mock(side_effect=transient)
        with mock.patch.object(pull.time, "sleep"), self.assertRaises(pull.RetryExhausted) as caught:
            pull.retry_transient(exhausted, 7, "download")
        self.assertEqual(caught.exception.retries, 2)

    def test_release_page_is_one_batch_request(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            clips = [{"clip_id": 1, "recording_id": 3}, {"clip_id": 2, "recording_id": 3}]
            with mock.patch.object(pull, "request_json", return_value={}) as request:
                pull.release_clips(cfg, clips)
            request.assert_called_once_with(cfg, "POST", "/account/clips/release", body={"clips": clips})

    def test_manifest_validation_and_transport_classification(self):
        self.assertEqual(
            pull.validate_manifest({"version": "v1", "artifact": "client-v1.py", "sha256": "a" * 64}),
            ("v1", "client-v1.py", "a" * 64),
        )
        for manifest in (
            {"version": "../v1", "artifact": "x.py", "sha256": "a" * 64},
            {"version": "v1", "artifact": "../x.py", "sha256": "a" * 64},
            {"version": "v1", "artifact": "x.py", "sha256": "bad"},
        ):
            with self.assertRaises(RuntimeError):
                pull.validate_manifest(manifest)
        error = urllib.error.URLError(socket.gaierror(-2, "name resolution failed"))
        self.assertEqual(pull.classify_transport_error(error), pull.OutageClass.DNS)

    def test_previous_exit_distinguishes_process_from_reboot(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.runtime_file.write_text(json.dumps({"boot_id": pull.boot_id(), "exit": "running"}))
            self.assertEqual(pull.Runtime(cfg).previous_exit, pull.PreviousExit.UNCLEAN_PROCESS)
            cfg.runtime_file.write_text(json.dumps({"boot_id": "different", "exit": "running"}))
            self.assertEqual(pull.Runtime(cfg).previous_exit, pull.PreviousExit.UNCLEAN_REBOOT)

    def test_legacy_cursor_is_used_when_progress_is_missing(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            cfg.legacy_progress_file.write_text(json.dumps({"after_id": 8814}))
            self.assertEqual(pull.Runtime(cfg).cursor_id, 8814)

    def test_full_scan_reports_all_or_none_cleanup_evidence(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            content = b"native clip"
            clip = {
                "schema_version": 1, "clip_id": 71, "recording_id": 9,
                "relative_path": "recording/clip.mp4", "size_bytes": len(content),
                "sha256": hashlib.sha256(content).hexdigest(),
                "clip_start_at": "2026-08-12T00:00:00Z", "clip_end_at": "2026-08-12T00:01:00Z",
                "capture_generation": "gen", "capture_sequence": 1, "recording_job_id": 3,
            }
            media = cfg.output_dir / clip["relative_path"]
            media.parent.mkdir()
            media.write_bytes(content)
            pull.write_stitch_sidecar(media, clip)
            inventory = pull.Inventory(cfg)
            reports = []
            with mock.patch.object(pull, "request_json", side_effect=lambda _c, _m, _p, body=None, **_k: reports.extend(body.get("files", [])) or {}):
                inventory.full_scan(cfg, threading.Event())
            inventory.close()
            report = next(row for row in reports if row["clip_id"] == 71)
            self.assertGreater(report["file_ctime_ns"], 0)
            self.assertGreater(report["file_inode"], 0)
            self.assertGreater(report["file_device"], 0)
            self.assertEqual(report["sidecar_relative_path"], "recording/clip.mp4.stoarama.json")
            sidecar_bytes = pull.stitch_sidecar_path(media).read_bytes()
            self.assertEqual(report["sidecar_size_bytes"], len(sidecar_bytes))
            self.assertEqual(report["sidecar_sha256"], hashlib.sha256(sidecar_bytes).hexdigest())

    def test_incremental_delivery_omits_incomplete_cleanup_evidence(self):
        row = (1, 2, "r/c.mp4", 3, "a" * 64, "present", None, 4, "now", 5, 6, 7, "", 0, "")
        report = pull.Inventory._reports([row])[0]
        self.assertNotIn("file_ctime_ns", report)
        self.assertNotIn("sidecar_relative_path", report)

    def test_full_scan_rejects_sidecar_symlink(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            media = cfg.output_dir / "r/clip.mp4"
            media.parent.mkdir()
            media.write_bytes(b"x")
            target = cfg.output_dir / "target.json"
            target.write_text("{}")
            pull.stitch_sidecar_path(media).symlink_to(target)
            inventory = pull.Inventory(cfg)
            with mock.patch.object(pull, "request_json", return_value={}), self.assertRaisesRegex(RuntimeError, "inventory scan incomplete"):
                inventory.full_scan(cfg, threading.Event())
            summary = inventory.summary()
            inventory.close()
            self.assertEqual(summary["scan_rows_skipped"], 1)
            self.assertEqual(summary["scan_skip_reasons"], {"io_error": 1})

    def test_native_stitch_canonical_hash_utf8_matches_go(self):
        value = {"text": "şehir <&>\u2028\u2029", "nested": {"z": 1, "a": "雪"}}
        self.assertEqual(
            pull.canonical_report_hash(value),
            "52aa500473f858f6ebeac4cf64d06940d591e1c9a866a6c6e81ae045d1655036",
        )

    def test_timestamp_contract_hash_matches_go_typed_struct(self):
        contract = {"version": 1, "mode": "muxed_source_copy", "audio_selection": "first_optional", "tracks": [{
            "stream_index": 0, "media_type": "video", "time_base_num": 1, "time_base_den": 30,
            "first_timestamp": 0, "last_timestamp": 1, "last_duration": 1, "unit_count": 2,
            "codec_signature_sha256": "a" * 64,
        }]}
        self.assertEqual(pull.timestamp_contract_hash(contract), "4ce417b7312b190cee462327346cc95c1133383257004211603869df6bd755fc")

    def test_native_stitch_disabled_never_claims(self):
        cfg = SimpleNamespace(native_stitch_enabled=False)
        with mock.patch.object(pull, "request_json") as request:
            self.assertFalse(pull.maybe_run_native_stitch(cfg, None, None, threading.Event()))
        request.assert_not_called()

    def test_native_stitch_inventory_activity_fence_prevents_claim(self):
        lock = threading.RLock()
        held = threading.Event()
        release = threading.Event()
        def scan_owner():
            with lock:
                held.set()
                release.wait(2)
        owner = threading.Thread(target=scan_owner)
        owner.start()
        self.assertTrue(held.wait(1))
        cfg = SimpleNamespace(native_stitch_enabled=True)
        inventory = SimpleNamespace(activity_lock=lock)
        with mock.patch.object(pull, "request_json") as request:
            self.assertFalse(pull.maybe_run_native_stitch(cfg, None, inventory, threading.Event()))
        request.assert_not_called()
        release.set()
        owner.join(1)

    def test_native_stitch_activity_fence_keeps_inventory_scan_out_until_release(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            inventory = pull.Inventory(cfg)
            entered = threading.Event()
            finished = threading.Event()
            inventory.activity_lock.acquire()
            owned = True
            try:
                with mock.patch.object(inventory, "_full_scan_locked", side_effect=lambda *_: entered.set()):
                    thread = threading.Thread(target=lambda: (inventory.full_scan(cfg, threading.Event()), finished.set()))
                    thread.start()
                    self.assertFalse(entered.wait(.1), "inventory entered while certification owned the activity fence")
                    inventory.activity_lock.release()
                    owned = False
                    self.assertTrue(entered.wait(1))
                    self.assertTrue(finished.wait(1))
                    thread.join(1)
            finally:
                # RLock has no ownership query; release only on the assertion
                # path that failed before the ordinary release above.
                if owned:
                    inventory.activity_lock.release()
                inventory.close()

    def test_native_stitch_delivery_watcher_preempts_active_verification(self):
        cfg = SimpleNamespace(native_stitch_enabled=True)
        inventory = SimpleNamespace(activity_lock=threading.RLock())
        phases = []
        runtime = SimpleNamespace(
            cursor_id=0,
            set_phase=lambda phase: phases.append(phase),
            is_capacity_blocked=lambda: False,
        )
        delivery_checks = 0
        claimed = {"task_id": 9, "claim_token": "claim", "lease_expires_at":
                   (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=45)).isoformat().replace("+00:00", "Z")}
        worker_observed_cancel = threading.Event()

        def request(_cfg, method, path, body=None, **_kwargs):
            nonlocal delivery_checks
            if method == "GET":
                delivery_checks += 1
                return {"clips": [] if delivery_checks == 1 else [{"clip_id": 1}]}
            return {"task": claimed}

        def active_worker(_cfg, _runtime, _inventory, _stop, cancel, *_args):
            if cancel.wait(1):
                worker_observed_cancel.set()
            return True

        with mock.patch.object(pull, "NATIVE_STITCH_DELIVERY_POLL_SEC", .01), \
             mock.patch.object(pull, "request_json", side_effect=request), \
             mock.patch.object(pull, "run_native_stitch_task", side_effect=active_worker):
            self.assertTrue(pull.maybe_run_native_stitch(cfg, runtime, inventory, threading.Event()))
        self.assertTrue(worker_observed_cancel.is_set())
        self.assertGreaterEqual(delivery_checks, 2)
        self.assertEqual(phases[-1], pull.Phase.IDLE)

    def test_native_stitch_post_claim_setup_failure_completes_unknown(self):
        utc = datetime.timezone.utc
        started = datetime.datetime.now(utc)
        task = {
            "task_id": 3, "claim_token": "claim", "recording_id": 7,
            "recording_job_id": 9, "policy_version": "native-window-v1",
            "window_start_at": "2026-08-10T08:00:00Z",
            "window_end_at": "2026-08-10T20:00:00Z",
            "clip_manifest_sha256": "a" * 64, "clips": [],
            "inventory_generation": "generation", "inventory_digest": "d" * 64,
            "inventory_completed_at": "2026-08-10T21:00:00Z",
        }
        calls = []
        def request(_cfg, method, path, body=None, **_kwargs):
            calls.append((method, path, body))
            return {"ok": True}
        with mock.patch.object(pull, "request_json", side_effect=request):
            self.assertTrue(pull.run_native_stitch_task(SimpleNamespace(), None, None, threading.Event(), threading.Event(), task, started, time.monotonic() + 60, "ffmpeg", "ffprobe"))
        self.assertEqual(calls[-1][1], "/account/connections/stitch-certifications/complete")
        self.assertEqual(calls[-1][2]["report"]["status"], "unknown")
        self.assertEqual(calls[-1][2]["report"]["reason_codes"], ["post_claim_setup_failed"])

    def test_cancellable_tool_kills_process_group(self):
        with tempfile.TemporaryDirectory() as raw:
            script = Path(raw) / "hang.py"
            child_pid = Path(raw) / "child.pid"
            script.write_text(
                "import os,subprocess,sys,time\n"
                "p=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)'])\n"
                "open(sys.argv[1],'w').write(str(p.pid))\n"
                "time.sleep(60)\n",
                encoding="utf-8",
            )
            cancel = threading.Event()
            timer = threading.Timer(.2, cancel.set)
            timer.start()
            with self.assertRaises(pull.InventoryScanStopped):
                pull.cancellable_tool_output([os.sys.executable, str(script), str(child_pid)], cancel, 30)
            timer.cancel()
            deadline = time.time() + 2
            while not child_pid.exists() and time.time() < deadline:
                time.sleep(.01)
            self.assertTrue(child_pid.exists())
            pid = int(child_pid.read_text())
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)

    def test_cancellable_tool_live_caps_stdout_stderr_and_kills_descendants(self):
        for channel in ("stdout", "stderr"):
            with self.subTest(channel=channel), tempfile.TemporaryDirectory() as raw:
                root = Path(raw)
                script = root / "overflow.py"
                child_pid = root / "child.pid"
                stream = "sys.stdout.buffer" if channel == "stdout" else "sys.stderr.buffer"
                script.write_text(
                    "import subprocess,sys\n"
                    "p=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)'])\n"
                    "open(sys.argv[1],'w').write(str(p.pid))\n"
                    "chunk=b'x'*65536\n"
                    "while True:\n"
                    "  %s.write(chunk); %s.flush()\n" % (stream, stream),
                    encoding="utf-8",
                )
                started = time.monotonic()
                with self.assertRaisesRegex(pull.MediaCertificationError, "output exceeded"):
                    pull.cancellable_tool_output(
                        [os.sys.executable, str(script), str(child_pid)], threading.Event(), 30,
                        stdout_limit=1024, stderr_limit=1024)
                self.assertLess(time.monotonic() - started, 3, "live cap waited for the child timeout")
                deadline = time.time() + 2
                while not child_pid.exists() and time.time() < deadline:
                    time.sleep(.01)
                self.assertTrue(child_pid.exists())
                pid = int(child_pid.read_text())
                with self.assertRaises(ProcessLookupError):
                    os.kill(pid, 0)

    def test_native_stitch_tool_failures_are_deterministic_only_for_repeatable_corruption(self):
        cancel = threading.Event()
        infrastructure = (
            pull.ToolProcessError(-signal.SIGKILL, b"Killed"),
            pull.ToolProcessError(1, b"Cannot allocate memory"),
            pull.ToolProcessError(1, b"Input/output error"),
            pull.ToolProcessError(127, b"error while loading shared libraries"),
        )
        for failure in infrastructure:
            with self.subTest(returncode=failure.returncode, stderr=failure.stderr), \
                 mock.patch.object(pull, "cancellable_tool_output", side_effect=failure), \
                 self.assertRaises(pull.ToolProcessError):
                pull.strict_decode_media_cancellable(Path("exact.mp4"), "ffmpeg", cancel)
        corrupt = pull.ToolProcessError(1, b"Invalid data found when processing input")
        with mock.patch.object(pull, "cancellable_tool_output", side_effect=[corrupt, corrupt]) as tool, \
             self.assertRaisesRegex(pull.DeterministicMediaError, "clip_decode_failed"):
            pull.strict_decode_media_cancellable(Path("corrupt.mp4"), "ffmpeg", cancel)
        self.assertEqual(tool.call_count, 2)
        with mock.patch.object(pull, "cancellable_tool_output", side_effect=[corrupt, pull.ToolProcessError(-signal.SIGKILL, b"Killed")]), \
             self.assertRaises(pull.ToolProcessError):
            pull.strict_decode_media_cancellable(Path("unstable.mp4"), "ffmpeg", cancel)
        with mock.patch.object(pull, "cancellable_tool_output", side_effect=[corrupt, b""]), \
             self.assertRaisesRegex(pull.MediaCertificationError, "inconsistent"):
            pull.strict_decode_media_cancellable(Path("fail-then-pass.mp4"), "ffmpeg", cancel)
        with tempfile.TemporaryDirectory() as raw, \
             mock.patch.object(pull, "cancellable_tool_output", side_effect=[corrupt, b""]), \
             self.assertRaisesRegex(pull.MediaCertificationError, "inconsistent"):
            pull.validate_native_run_cancellable(
                [Path("left.mp4"), Path("right.mp4")], "ffmpeg", cancel, Path(raw))

    def test_native_stitch_completion_retries_exact_report_inside_lease(self):
        calls = []
        def request(_cfg, _method, _path, body=None, **_kwargs):
            calls.append(body)
            if len(calls) == 1:
                raise urllib.error.URLError(TimeoutError("lost response"))
            return {"ok": True, "replayed": True}
        task = {"claim_token": "claim", "_completion_deadline_monotonic": time.monotonic() + 5}
        with mock.patch.object(pull, "request_json", side_effect=request), mock.patch.object(pull.time, "sleep"):
            result = pull.submit_native_stitch_completion(SimpleNamespace(), task, {"status": "unknown"})
        self.assertTrue(result["replayed"])
        self.assertEqual(calls[0], calls[1], "completion retry changed immutable evidence")

    def test_native_stitch_hash_yields_and_rejects_atomic_replacement(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            relative = "recordings/clip.mp4"
            path = root / relative
            path.parent.mkdir()
            body = b"a" * (2 * 1024 * 1024)
            path.write_bytes(body)
            expected = hashlib.sha256(body).hexdigest()
            cancel = threading.Event()
            original_read = pull.os.read
            reads = 0
            def cancel_after_first(fd, size):
                nonlocal reads
                chunk = original_read(fd, size)
                reads += 1
                if reads == 1:
                    cancel.set()
                return chunk
            with mock.patch.object(pull.os, "read", side_effect=cancel_after_first), self.assertRaises(pull.InventoryScanStopped):
                pull.hash_certification_file_cancellable(root, relative, len(body), expected, cancel)

            cancel.clear()
            replaced = False
            def replace_after_first(fd, size):
                nonlocal replaced
                chunk = original_read(fd, size)
                if not replaced:
                    replacement = root / "replacement.mp4"
                    replacement.write_bytes(body)
                    os.replace(replacement, path)
                    replaced = True
                return chunk
            with mock.patch.object(pull.os, "read", side_effect=replace_after_first), self.assertRaisesRegex(pull.MediaCertificationError, "identity changed"):
                pull.hash_certification_file_cancellable(root, relative, len(body), expected, cancel)

    def test_native_stitch_capacity_is_largest_run_not_total_and_hard_bounded(self):
        clip = lambda size, generation="g", attempt="a", start="s", end="e": {
            "size_bytes": size, "capture_generation": generation,
            "capture_attempt_id": attempt, "timestamp_contract_version": "v",
            "clip_start_at": start, "clip_end_at": end,
        }
        half = pull.NATIVE_STITCH_MAX_RUN_BYTES // 2
        clips = [clip(half, "g1", "a1", "0", "1"), clip(half, "g1", "a1", "1", "2")]
        self.assertEqual(pull.native_stitch_largest_possible_run(clips), pull.NATIVE_STITCH_MAX_RUN_BYTES)
        split = [clip(half, "g1", "a1", "0", "1"), clip(half, "g2", "a2", "1", "2")]
        self.assertEqual(pull.native_stitch_largest_possible_run(split), half)
        with self.assertRaisesRegex(pull.MediaCertificationError, "run byte bound"):
            pull.native_stitch_largest_possible_run([clip(pull.NATIVE_STITCH_MAX_RUN_BYTES + 1)])
        with self.assertRaisesRegex(pull.MediaCertificationError, "manifest"):
            pull.native_stitch_largest_possible_run([clip(1)] * (pull.NATIVE_STITCH_MAX_CLIPS + 1))

    def test_run_snapshot_handles_720_clips_under_low_fd_limit_and_cleans_on_preemption(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            source_dir = root / "source"
            snapshot_dir = root / "snapshots"
            source_dir.mkdir(); snapshot_dir.mkdir()
            paths, identities, clips = [], [], []
            for index in range(720):
                path = source_dir / ("%04d.mp4" % index)
                body = ("clip-%04d" % index).encode()
                path.write_bytes(body)
                paths.append(path)
                identities.append(None)
                clips.append({"size_bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()})
            identities = [(pull.certification_identity(path.stat()), pull.certification_identity(path.parent.stat())) for path in paths]
            old_soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
            try:
                resource.setrlimit(resource.RLIMIT_NOFILE, (min(64, hard), hard))
                snapshots = pull.snapshot_certification_run(paths, identities, clips, snapshot_dir, threading.Event())
            finally:
                resource.setrlimit(resource.RLIMIT_NOFILE, (old_soft, hard))
            self.assertEqual(len(snapshots), 720)
            self.assertTrue(all(path.is_file() for path in snapshots))
            cancel = threading.Event(); cancel.set()
            with self.assertRaises(pull.InventoryScanStopped):
                pull.snapshot_certification_run(paths, identities, clips, root / "preempted", cancel)

    def test_run_snapshot_never_writes_past_frozen_size(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw); source_dir = root / "source"; snapshot_dir = root / "snapshots"
            source_dir.mkdir(); snapshot_dir.mkdir()
            path = source_dir / "growing.mp4"
            frozen = b"frozen"
            path.write_bytes(frozen + b"unbounded-tail")
            identity = (pull.certification_identity(path.stat()), pull.certification_identity(path.parent.stat()))
            clip = {"size_bytes": len(frozen), "sha256": hashlib.sha256(frozen).hexdigest()}
            with self.assertRaisesRegex(pull.MediaCertificationError, "exceeds frozen size"):
                pull.snapshot_certification_run([path], [identity], [clip], snapshot_dir, threading.Event())
            snapshot = snapshot_dir / "clip-0001.mp4"
            self.assertLessEqual(snapshot.stat().st_size, len(frozen))
            with self.assertRaisesRegex(pull.MediaCertificationError, "different lengths"):
                pull.snapshot_certification_run([path], [], [clip], snapshot_dir, threading.Event())

    def test_native_stitch_collects_only_frozen_window_rows(self):
        database = sqlite3.connect(":memory:")
        database.execute("""CREATE TABLE files(clip_id integer,recording_id integer,relative_path text,size_bytes integer,
            sha256 text,verified_at text,seen_generation text,state text,clip_start_us integer,clip_end_us integer)""")
        start = datetime.datetime(2026, 8, 10, 8, tzinfo=datetime.timezone.utc)
        end = start + datetime.timedelta(hours=12)
        micros = lambda value: pull.certification_timestamp_microseconds(value, "test")
        rows = [
            (7, 47, "recordings/current.mp4", 4, "a" * 64, "2026-08-10T21:00:00Z", "generation", "present", micros("2026-08-10T08:00:00Z"), micros("2026-08-10T20:00:00Z")),
            (8, 47, "recordings/old-corrupt.mp4", 4, "b" * 64, "2026-08-01T21:00:00Z", "generation", "present", micros("2026-08-01T08:00:00Z"), micros("2026-08-01T20:00:00Z")),
        ]
        database.executemany("INSERT INTO files VALUES(?,?,?,?,?,?,?,?,?,?)", rows)
        frozen = [{"clip_id": 7}]
        sidecar = {"schema_version": 1, "clip_id": 7, "recording_id": 47, "recording_job_id": 9,
                   "relative_path": "recordings/current.mp4", "size_bytes": 4, "sha256": "a" * 64,
                   "clip_start_at": "2026-08-10T08:00:00Z", "clip_end_at": "2026-08-10T20:00:00Z",
                   "capture_generation": "generation", "capture_sequence": 1}
        with mock.patch.object(pull, "read_certification_sidecar", return_value=(sidecar, 10, "c" * 64)) as read:
            candidates = pull.collect_certification_candidates(SimpleNamespace(output_dir=Path("/unused")), database,
                "generation", 47, start, end, frozen)
        self.assertEqual([item["clip_id"] for item in candidates], [7])
        self.assertEqual(read.call_count, 1, "out-of-window history was parsed")
        database.execute("INSERT INTO files VALUES(?,?,?,?,?,?,?,?,?,?)", (9, 47, "recordings/extra.mp4", 4,
            "d" * 64, "2026-08-10T21:00:00Z", "generation", "present", micros("2026-08-10T09:00:00Z"), micros("2026-08-10T10:00:00Z")))
        with self.assertRaisesRegex(pull.MediaCertificationError, "extra media"):
            pull.collect_certification_candidates(SimpleNamespace(output_dir=Path("/unused")), database,
                "generation", 47, start, end, frozen)
        database.close()

    def test_historical_native_stitch_finishes_terminal_partial_with_all_pair_facts(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            start = datetime.datetime(2026, 8, 10, 8, tzinfo=datetime.timezone.utc)
            clips = []
            local = []
            for index in range(2):
                content = ("clip-%d" % index).encode()
                path = cfg.output_dir / ("recordings/%d.mp4" % (index + 1))
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
                frozen = {
                    "ordinal": index + 1, "clip_id": index + 1, "recording_id": 7,
                    "recording_job_id": 9, "relative_path": "recordings/%d.mp4" % (index + 1),
                    "size_bytes": len(content), "sha256": hashlib.sha256(content).hexdigest(),
                    "clip_start_at": (start + datetime.timedelta(seconds=index)).isoformat().replace("+00:00", "Z"),
                    "clip_end_at": (start + datetime.timedelta(seconds=index + 1)).isoformat().replace("+00:00", "Z"),
                    "capture_generation": "generation", "capture_sequence": index + 1,
                    "capture_attempt_id": "", "timestamp_contract_version": "",
                    "timestamp_contract_status": "", "timestamp_contract_reason": "",
                    "timestamp_contract_sha256": "",
                }
                clips.append(frozen)
                local.append({**frozen,
                    "clip_start_at": start + datetime.timedelta(seconds=index),
                    "clip_end_at": start + datetime.timedelta(seconds=index + 1),
                    "sidecar_sha256": "b" * 64,
                })
            task = {
                "task_id": 4, "claim_token": "claim", "recording_id": 7,
                "recording_job_id": 9, "policy_version": "native-window-v1",
                "window_start_at": start.isoformat().replace("+00:00", "Z"),
                "window_end_at": (start + datetime.timedelta(seconds=2)).isoformat().replace("+00:00", "Z"),
                "clip_manifest_sha256": pull.native_stitch_manifest_hash(clips), "clips": clips,
                "inventory_generation": "generation", "inventory_digest": "d" * 64,
                "inventory_completed_at": "2026-08-10T21:00:00Z",
            }
            summary = {"generation": "generation", "digest": "d" * 64, "scan_completed_at": "2026-08-10T21:00:00Z"}
            database = SimpleNamespace(close=lambda: None)
            completed = []
            requests = []
            def request(_cfg, method, path, body=None, **_kwargs):
                requests.append((method, path))
                if path.endswith("/complete"):
                    completed.append(body["report"])
                return {"ok": True}
            probe = {"stable_signature_v1": {"schema_version": 1, "format_name": "mov,mp4", "streams": [{"codec_type": "video", "codec_name": "h264"}]}}
            with mock.patch.object(pull, "open_certification_inventory", return_value=(database, summary)), \
                 mock.patch.object(pull, "collect_certification_candidates", return_value=local), \
                 mock.patch.object(pull, "check_native_stitch_delivery", return_value=False), \
                 mock.patch.object(pull, "probe_native_media_cancellable", return_value=probe), \
                 mock.patch.object(pull, "strict_decode_media_cancellable"), \
                 mock.patch.object(pull, "validate_native_run_cancellable", return_value="lossless_concat_decode_passed"), \
                 mock.patch.object(pull, "media_tool_version_cancellable", return_value="tool test"), \
                 mock.patch.object(pull, "request_json", side_effect=request):
                self.assertTrue(pull._run_native_stitch_task(cfg, None, None, threading.Event(), threading.Event(), task, datetime.datetime.now(datetime.timezone.utc), time.monotonic() + 60, "ffmpeg", "ffprobe"))
            report = completed[-1]
            self.assertEqual(report["status"], "partial")
            self.assertEqual(report["nas_byte_decode_status"], "passed")
            self.assertEqual(report["native_run_concat_status"], "passed")
            self.assertEqual(report["within_run_frame_adjacency_status"], "unknown")
            self.assertEqual(report["within_run_audio_sample_continuity_status"], "not_present")
            self.assertEqual(report["window_continuity_status"], "unknown")
            self.assertEqual(len(report["seams"]), 1)
            self.assertEqual(report["seams"][0]["verdict"], "ambiguous")
            self.assertEqual(len(report["audio_seams"]), 1)
            self.assertEqual(report["audio_seams"][0]["verdict"], "not_present")
            self.assertEqual(requests, [("POST", "/account/connections/stitch-certifications/complete")])
            for index in range(2):
                self.assertEqual((cfg.output_dir / ("recordings/%d.mp4" % (index + 1))).read_bytes(), ("clip-%d" % index).encode())

    def test_native_stitch_deterministic_clip_failure_persists_exact_failed_fact(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            start = datetime.datetime(2026, 8, 10, 8, tzinfo=datetime.timezone.utc)
            content = b"bad-clip"
            path = cfg.output_dir / "recordings/1.mp4"
            path.parent.mkdir(parents=True)
            path.write_bytes(content)
            frozen = {
                "ordinal": 1, "clip_id": 1, "recording_id": 7, "recording_job_id": 9,
                "relative_path": "recordings/1.mp4", "size_bytes": len(content),
                "sha256": hashlib.sha256(content).hexdigest(),
                "clip_start_at": start.isoformat().replace("+00:00", "Z"),
                "clip_end_at": (start + datetime.timedelta(seconds=1)).isoformat().replace("+00:00", "Z"),
                "capture_generation": "generation", "capture_sequence": 1,
                "capture_attempt_id": "", "timestamp_contract_version": "",
                "timestamp_contract_status": "", "timestamp_contract_reason": "",
                "timestamp_contract_sha256": "",
            }
            local = [{**frozen, "clip_start_at": start,
                      "clip_end_at": start + datetime.timedelta(seconds=1),
                      "sidecar_sha256": "b" * 64}]
            task = {
                "task_id": 5, "claim_token": "claim", "recording_id": 7, "recording_job_id": 9,
                "policy_version": "native-window-v1", "window_start_at": frozen["clip_start_at"],
                "window_end_at": frozen["clip_end_at"], "clip_manifest_sha256": pull.native_stitch_manifest_hash([frozen]),
                "clips": [frozen], "inventory_generation": "generation", "inventory_digest": "d" * 64,
                "inventory_completed_at": "2026-08-10T21:00:00Z",
            }
            completed = []
            def request(_cfg, _method, endpoint, body=None, **_kwargs):
                if endpoint.endswith("/complete"):
                    completed.append(body["report"])
                return {"ok": True}
            probe = {"stable_signature_v1": {"schema_version": 1, "format_name": "mov,mp4", "streams": [{"codec_type": "video", "codec_name": "h264"}]}}
            with mock.patch.object(pull, "open_certification_inventory", return_value=(SimpleNamespace(close=lambda: None), {"generation": "generation", "digest": "d" * 64, "scan_completed_at": "2026-08-10T21:00:00Z"})), \
                 mock.patch.object(pull, "collect_certification_candidates", return_value=local), \
                 mock.patch.object(pull, "check_native_stitch_delivery", return_value=False), \
                 mock.patch.object(pull, "probe_native_media_cancellable", return_value=probe), \
                 mock.patch.object(pull, "strict_decode_media_cancellable", side_effect=pull.DeterministicMediaError("clip_decode_failed")), \
                 mock.patch.object(pull, "media_tool_version_cancellable", return_value="tool test"), \
                 mock.patch.object(pull, "request_json", side_effect=request):
                self.assertTrue(pull._run_native_stitch_task(cfg, None, None, threading.Event(), threading.Event(), task, datetime.datetime.now(datetime.timezone.utc), time.monotonic() + 60, "ffmpeg", "ffprobe"))
            report = completed[-1]
            self.assertEqual(report["status"], "failed")
            self.assertEqual(report["reason_codes"], ["clip_decode_failed"])
            self.assertEqual(report["nas_byte_decode_status"], "failed")
            self.assertEqual(len(report["clips"]), 1)
            self.assertEqual(report["clips"][0]["strict_decode"], "failed")

    def test_native_stitch_signature_ignores_stream_order_and_index(self):
        video = {"index": 0, "codec_type": "video", "codec_name": "h264", "time_base": "1/90000", "extradata_hash": "SHA256:v", "pix_fmt": "yuv420p", "width": 1920, "height": 1080}
        audio = {"index": 1, "codec_type": "audio", "codec_name": "aac", "time_base": "1/48000", "extradata_hash": "SHA256:a", "sample_fmt": "fltp", "sample_rate": "48000", "channels": 2}
        first = pull.stable_native_signature_v1([video, audio], "mov,mp4")
        video["index"], audio["index"] = 9, 3
        second = pull.stable_native_signature_v1([audio, video], "mov,mp4")
        self.assertEqual(pull.canonical_report_hash(first), pull.canonical_report_hash(second))

    def test_timestamp_contract_is_recomputed_from_exact_bytes_with_rational_evidence(self):
        payload = {
            "streams": [
                {"index": 0, "codec_type": "video", "codec_name": "h264", "codec_tag_string": "avc1", "profile": "High", "level": 40, "width": 1920, "height": 1080, "pix_fmt": "yuv420p", "time_base": "1/30", "extradata": "abc"},
                {"index": 1, "codec_type": "audio", "codec_name": "aac", "codec_tag_string": "mp4a", "profile": "LC", "time_base": "1/48000", "extradata": "def", "sample_rate": "48000", "channels": 2, "channel_layout": "stereo"},
            ],
            "frames": [
                {"stream_index": 0, "media_type": "video", "best_effort_timestamp": 0, "pkt_dts": 0, "pkt_duration": 1, "key_frame": 1, "pict_type": "I"},
                {"stream_index": 0, "media_type": "video", "best_effort_timestamp": 1, "pkt_dts": 1, "pkt_duration": 1, "key_frame": 0, "pict_type": "P"},
                {"stream_index": 0, "media_type": "video", "best_effort_timestamp": 3, "pkt_dts": 3, "pkt_duration": 1, "key_frame": 0, "pict_type": "P"},
                {"stream_index": 1, "media_type": "audio", "best_effort_timestamp": 0, "pkt_dts": 0, "pkt_duration": 1024, "nb_samples": 1024},
                {"stream_index": 1, "media_type": "audio", "best_effort_timestamp": 1024, "pkt_dts": 1024, "pkt_duration": 1024, "nb_samples": 1024},
            ],
            "packets": [
                {"stream_index": 0, "pts": 0, "dts": -2, "duration": 1, "data_hash": "SHA256:" + "a" * 64},
                {"stream_index": 0, "pts": 1, "dts": -1, "duration": 1, "data_hash": "SHA256:" + "b" * 64},
                {"stream_index": 0, "pts": 3, "dts": 0, "duration": 1, "data_hash": "SHA256:" + "c" * 64},
            ],
        }
        raw = json.dumps(payload, separators=(",", ":")).encode()
        with mock.patch.object(pull, "cancellable_tool_output", return_value=raw) as tool:
            contract, timelines = pull.recompute_timestamp_contract(Path("safe.mp4"), "ffprobe", threading.Event())
        self.assertEqual(contract["version"], 1)
        self.assertEqual(contract["mode"], "muxed_source_copy")
        self.assertEqual(contract["audio_selection"], "first_optional")
        self.assertEqual(contract["tracks"][0]["unit_count"], 3)
        self.assertEqual(contract["tracks"][1]["last_sample_count"], 1024)
        self.assertEqual(timelines["video"]["discontinuous_step_count"], 1)
        self.assertEqual(timelines["_video_frames"][0]["packet_dts"], -2)
        self.assertEqual(timelines["_video_frames"][2]["packet_sha256"], "c" * 64)
        self.assertEqual(timelines["audio"]["first_sample"], 0)
        self.assertEqual(timelines["audio"]["end_sample"], 2048)
        self.assertEqual(tool.call_args.kwargs["stdout_limit"], 16 * 1024 * 1024)

    def test_timestamp_contract_duration_alias_matches_capture_and_fails_closed(self):
        self.assertEqual(pull.timestamp_frame_duration({"duration": 1001}), 1001)
        self.assertEqual(pull.timestamp_frame_duration({"pkt_duration": 1001}), 1001)
        self.assertEqual(pull.timestamp_frame_duration({"duration": "1001", "pkt_duration": 1001}), 1001)
        for frame in (
            {},
            {"duration": None, "pkt_duration": None},
            {"duration": 1001, "pkt_duration": None},
            {"duration": "N/A", "pkt_duration": 1001},
            {"duration": 0},
            {"duration": 1.5},
            {"duration": 1001, "pkt_duration": 1000},
        ):
            with self.subTest(frame=frame), self.assertRaises(pull.MediaCertificationError):
                pull.timestamp_frame_duration(frame)

        fixture_path = MODULE_PATH.parents[2] / "backend" / "internal" / "capture" / "testdata" / "ffprobe-8.1.2-bframes-aac-native-copy.json"
        payload = json.loads(fixture_path.read_text())
        self.assertTrue(all("duration" in frame and "pkt_duration" not in frame for frame in payload["frames"]))
        payload["packets"] = [
            {"stream_index": 0, "pts": frame["best_effort_timestamp"], "dts": frame["pkt_dts"],
             "duration": frame["duration"], "data_hash": "SHA256:" + chr(ord("a") + index) * 64}
            for index, frame in enumerate(payload["frames"])
            if frame["media_type"] == "video"
        ]
        with mock.patch.object(pull, "cancellable_tool_output", return_value=json.dumps(payload).encode()):
            contract, timelines = pull.recompute_timestamp_contract(Path("captured.mp4"), "ffprobe", threading.Event())
        self.assertEqual(contract["tracks"][0]["last_duration"], 1001)
        self.assertEqual(contract["tracks"][1]["last_duration"], 1024)
        self.assertEqual(timelines["video"]["frame_count"], 3)

    def test_native_stitch_decoded_frame_edges_bind_presentation_order_and_hashes(self):
        rows = (
            "#tb 0: 1/30\n"
            "#stream#, dts, pts, duration, size, hash\n"
            "0, -2, 0, 1, 6144, " + "a" * 64 + "\n"
            "0, -1, 1, 1, 6144, " + "b" * 64 + "\n"
            "0, 0, 2, 1, 6144, " + "c" * 64 + "\n"
        ).encode()
        source = [{"best_effort_timestamp": i, "duration_timestamp": 1,
                   "time_base_numerator": 1, "time_base_denominator": 30,
                   "packet_dts": i - 2, "key_frame": i == 0,
                   "picture_type": "I" if i == 0 else "P", "packet_sha256": "d" * 64}
                  for i in range(3)]
        with mock.patch.object(pull, "cancellable_tool_output", return_value=rows):
            edge = pull.native_stitch_video_edge_frames(Path("safe.mp4"), "ffmpeg", source, threading.Event())
        self.assertEqual(edge["first"][0]["best_effort_timestamp"], 0)
        self.assertEqual(edge["last"][-1]["decoded_sha256"], "c" * 64)
        self.assertEqual(len(edge["first"]), 3)

    def test_native_stitch_real_reset0_video_fixture_reaches_full_pass(self):
        ffmpeg = shutil.which("ffmpeg")
        ffprobe = shutil.which("ffprobe")
        if not ffmpeg or not ffprobe:
            self.skipTest("ffmpeg/ffprobe required for native seam fixture")
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            media_dir = cfg.output_dir / "recordings"
            media_dir.mkdir(parents=True)
            subprocess.run([
                ffmpeg, "-v", "error", "-f", "lavfi", "-i", "testsrc=size=64x64:rate=5",
                "-t", "4", "-c:v", "libx264", "-g", "10", "-keyint_min", "10", "-sc_threshold", "0",
                "-pix_fmt", "yuv420p", "-f", "segment", "-segment_time", "2", "-reset_timestamps", "0",
                str(media_dir / "%02d.mp4"),
            ], check=True)
            paths = sorted(media_dir.glob("*.mp4"))
            self.assertEqual(len(paths), 2)
            start = datetime.datetime(2026, 8, 10, 8, tzinfo=datetime.timezone.utc)
            attempt = "123e4567-e89b-12d3-a456-426614174000"
            frozen = []
            local = []
            for index, path in enumerate(paths):
                body = path.read_bytes()
                contract, _ = pull.recompute_timestamp_contract(path, ffprobe, threading.Event())
                item = {
                    "ordinal": index + 1, "clip_id": index + 1, "recording_id": 7, "recording_job_id": 9,
                    "relative_path": "recordings/%s" % path.name, "size_bytes": len(body),
                    "sha256": hashlib.sha256(body).hexdigest(),
                    "clip_start_at": (start + datetime.timedelta(seconds=index * 2)).isoformat().replace("+00:00", "Z"),
                    "clip_end_at": (start + datetime.timedelta(seconds=(index + 1) * 2)).isoformat().replace("+00:00", "Z"),
                    "capture_generation": "generation", "capture_sequence": index + 1,
                    "capture_attempt_id": attempt, "timestamp_contract_version": "continuous-source-pts-v1",
                    "timestamp_contract_status": "per_clip_probe_complete", "timestamp_contract_reason": "",
                    "timestamp_contract_sha256": pull.timestamp_contract_hash(contract),
                }
                frozen.append(item)
                local.append({**item, "clip_start_at": start + datetime.timedelta(seconds=index * 2),
                              "clip_end_at": start + datetime.timedelta(seconds=(index + 1) * 2),
                              "sidecar_sha256": "b" * 64, "timestamp_contract": contract})
            task = {
                "task_id": 6, "claim_token": "claim", "recording_id": 7, "recording_job_id": 9,
                "policy_version": "native-window-v1", "window_start_at": frozen[0]["clip_start_at"],
                "window_end_at": frozen[-1]["clip_end_at"], "clip_manifest_sha256": pull.native_stitch_manifest_hash(frozen),
                "clips": frozen, "inventory_generation": "generation", "inventory_digest": "d" * 64,
                "inventory_completed_at": "2026-08-10T21:00:00Z",
            }
            completed = []
            def request(_cfg, _method, endpoint, body=None, **_kwargs):
                if endpoint.endswith("/complete"):
                    completed.append(body["report"])
                return {"ok": True}
            summary = {"generation": "generation", "digest": "d" * 64, "scan_completed_at": "2026-08-10T21:00:00Z"}
            with mock.patch.object(pull, "open_certification_inventory", return_value=(SimpleNamespace(close=lambda: None), summary)), \
                 mock.patch.object(pull, "collect_certification_candidates", return_value=local), \
                 mock.patch.object(pull, "check_native_stitch_delivery", return_value=False), \
                 mock.patch.object(pull, "request_json", side_effect=request):
                self.assertTrue(pull._run_native_stitch_task(cfg, None, None, threading.Event(), threading.Event(), task,
                    datetime.datetime.now(datetime.timezone.utc), time.monotonic() + 120, ffmpeg, ffprobe))
            report = completed[-1]
            self.assertEqual(report["status"], "partial", report)
            self.assertEqual(report["within_run_frame_adjacency_status"], "unknown")
            self.assertEqual(report["within_run_audio_sample_continuity_status"], "not_present")
            self.assertEqual(report["window_continuity_status"], "unknown")
            self.assertEqual(report["seams"][0]["verdict"], "ambiguous")
            self.assertEqual(report["seams"][0]["reason"], "continuous_source_pts_unavailable")

    def test_native_stitch_real_reset0_bframes_aac_keeps_unproven_video_axis_fail_closed(self):
        ffmpeg = shutil.which("ffmpeg")
        ffprobe = shutil.which("ffprobe")
        if not ffmpeg or not ffprobe:
            self.skipTest("ffmpeg/ffprobe required for native seam fixture")
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            media_dir = cfg.output_dir / "recordings"
            media_dir.mkdir(parents=True)
            subprocess.run([
                ffmpeg, "-v", "error",
                "-f", "lavfi", "-i", "testsrc2=size=64x64:rate=30000/1001",
                "-f", "lavfi", "-i", "sine=frequency=1000:sample_rate=48000",
                "-t", "4.004", "-map", "0:v:0", "-map", "1:a:0",
                "-c:v", "libx264", "-bf", "3", "-g", "60", "-keyint_min", "60", "-sc_threshold", "0",
                "-pix_fmt", "yuv420p", "-c:a", "aac", "-f", "segment", "-segment_time", "2.002",
                "-reset_timestamps", "0", str(media_dir / "%02d.mp4"),
            ], check=True)
            paths = sorted(media_dir.glob("*.mp4"))
            self.assertEqual(len(paths), 2)
            start = datetime.datetime(2026, 8, 10, 8, tzinfo=datetime.timezone.utc)
            attempt = "123e4567-e89b-12d3-a456-426614174001"
            frozen, local = [], []
            for index, path in enumerate(paths):
                body = path.read_bytes()
                contract, _ = pull.recompute_timestamp_contract(path, ffprobe, threading.Event())
                clip_start = start + datetime.timedelta(seconds=index * 2.002)
                clip_end = start + datetime.timedelta(seconds=(index + 1) * 2.002)
                item = {
                    "ordinal": index + 1, "clip_id": index + 11, "recording_id": 7, "recording_job_id": 10,
                    "relative_path": "recordings/%s" % path.name, "size_bytes": len(body),
                    "sha256": hashlib.sha256(body).hexdigest(),
                    "clip_start_at": clip_start.isoformat().replace("+00:00", "Z"),
                    "clip_end_at": clip_end.isoformat().replace("+00:00", "Z"),
                    "capture_generation": "generation-aac", "capture_sequence": index + 1,
                    "capture_attempt_id": attempt, "timestamp_contract_version": "continuous-source-pts-v1",
                    "timestamp_contract_status": "per_clip_probe_complete", "timestamp_contract_reason": "",
                    "timestamp_contract_sha256": pull.timestamp_contract_hash(contract),
                }
                frozen.append(item)
                local.append({**item, "clip_start_at": clip_start, "clip_end_at": clip_end,
                              "sidecar_sha256": "b" * 64, "timestamp_contract": contract})
            task = {
                "task_id": 7, "claim_token": "claim", "recording_id": 7, "recording_job_id": 10,
                "policy_version": "native-window-v1", "window_start_at": frozen[0]["clip_start_at"],
                "window_end_at": frozen[-1]["clip_end_at"], "clip_manifest_sha256": pull.native_stitch_manifest_hash(frozen),
                "clips": frozen, "inventory_generation": "generation", "inventory_digest": "d" * 64,
                "inventory_completed_at": "2026-08-10T21:00:00Z",
            }
            completed = []
            def request(_cfg, _method, endpoint, body=None, **_kwargs):
                if endpoint.endswith("/complete"):
                    completed.append(body["report"])
                return {"ok": True}
            summary = {"generation": "generation", "digest": "d" * 64, "scan_completed_at": "2026-08-10T21:00:00Z"}
            with mock.patch.object(pull, "open_certification_inventory", return_value=(SimpleNamespace(close=lambda: None), summary)), \
                 mock.patch.object(pull, "collect_certification_candidates", return_value=local), \
                 mock.patch.object(pull, "check_native_stitch_delivery", return_value=False), \
                 mock.patch.object(pull, "request_json", side_effect=request):
                self.assertTrue(pull._run_native_stitch_task(cfg, None, None, threading.Event(), threading.Event(), task,
                    datetime.datetime.now(datetime.timezone.utc), time.monotonic() + 120, ffmpeg, ffprobe))
            report = completed[-1]
            self.assertEqual(report["status"], "partial", report)
            self.assertEqual(report["nas_byte_decode_status"], "passed")
            self.assertEqual(report["native_run_concat_status"], "passed")
            self.assertEqual(report["within_run_frame_adjacency_status"], "unknown")
            # FFmpeg versions can retain enough AAC packet timing to prove
            # sample adjacency. That independent proof cannot establish video
            # adjacency or elevate the whole window to passed.
            audio = report["audio_seams"][0]
            if audio["verdict"] == "exact":
                self.assertEqual(audio["previous_end_sample"], audio["next_start_sample"])
                self.assertGreater(audio["previous_sample_count"], 0)
                self.assertGreater(audio["next_sample_count"], 0)
                self.assertEqual(audio["sample_rate"], 48000)
                self.assertEqual(report["within_run_audio_sample_continuity_status"], "passed")
            else:
                self.assertEqual(audio["verdict"], "ambiguous")
                self.assertEqual(report["within_run_audio_sample_continuity_status"], "unknown")
            self.assertEqual(report["window_continuity_status"], "unknown")

    def test_native_stitch_timeline_tracks_internal_without_edge_gaps(self):
        utc = datetime.timezone.utc
        start = datetime.datetime(2026, 8, 12, tzinfo=utc)
        clips = [
            {"clip_start_at": start, "clip_end_at": start + datetime.timedelta(seconds=10)},
            {"clip_start_at": start + datetime.timedelta(seconds=20), "clip_end_at": start + datetime.timedelta(seconds=30)},
        ]
        got = pull.native_stitch_timeline(clips, start, start + datetime.timedelta(seconds=30))
        self.assertEqual(got["leading_gap_seconds"], 0)
        self.assertEqual(got["trailing_gap_seconds"], 0)
        self.assertEqual(got["largest_internal_gap_seconds"], 10)
        self.assertEqual(got["gap_count"], 1)

    def test_native_stitch_whole_window_rejects_single_run_edge_loss(self):
        full = {"expected_seconds": 43200, "covered_seconds": 43200, "leading_gap_seconds": 0,
                "largest_internal_gap_seconds": 0, "trailing_gap_seconds": 0, "gap_count": 0,
                "overlap_count": 0, "overlap_seconds": 0}
        self.assertTrue(pull.native_stitch_full_envelope(full))
        lost = dict(full, covered_seconds=42300, leading_gap_seconds=900, gap_count=1)
        self.assertFalse(pull.native_stitch_full_envelope(lost))

    def test_native_stitch_single_clip_cannot_bypass_timestamp_axis_gates(self):
        historical = [{"timestamp_contract_status": "", "audio_present": False}]
        self.assertEqual(pull.native_stitch_clip_axis_continuity(historical), (False, True))
        incomplete_audio = [{
            "timestamp_contract_status": "per_clip_probe_complete", "audio_present": True,
            "video_timeline": {"duplicate_timestamp_count": 0, "non_monotonic_step_count": 0, "discontinuous_step_count": 0},
            "audio_timeline": None,
        }]
        self.assertEqual(pull.native_stitch_clip_axis_continuity(incomplete_audio), (False, False))

    def test_native_stitch_v1_singleton_finishes_terminal_partial(self):
        with tempfile.TemporaryDirectory() as raw:
            report, _ = self.run_mocked_v1_stitch(self.config(Path(raw)), ["generation-1"])
        self.assertEqual(report["status"], "partial", report)
        self.assertEqual(report["nas_byte_decode_status"], "passed")
        self.assertEqual(report["native_run_concat_status"], "passed")
        self.assertEqual(report["within_run_frame_adjacency_status"], "unknown")
        self.assertEqual(report["within_run_audio_sample_continuity_status"], "not_present")
        self.assertEqual(report["window_continuity_status"], "unknown")
        self.assertEqual(report["reason_codes"], ["continuous_source_pts_unavailable"])
        self.assertEqual(report["seams"], [])

    def test_native_stitch_v1_all_objective_boundaries_finish_terminal_partial(self):
        with tempfile.TemporaryDirectory() as raw:
            report, _ = self.run_mocked_v1_stitch(
                self.config(Path(raw)), ["generation-1", "generation-2"])
        self.assertEqual(report["status"], "partial", report)
        self.assertEqual(report["native_run_concat_status"], "passed")
        self.assertEqual(report["within_run_frame_adjacency_status"], "unknown")
        self.assertEqual(report["window_continuity_status"], "partitioned")
        self.assertEqual(len(report["native_runs"]), 2)
        self.assertEqual(len(report["seams"]), 1)
        self.assertEqual(report["seams"][0]["verdict"], "not_applicable")
        self.assertEqual(report["seams"][0]["reason"], "capture_generation_change")

    def test_native_stitch_source_replacement_during_failed_concat_is_unknown(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            def replace_then_fail(paths, *_args):
                replacement = paths[0].with_suffix(".replacement")
                replacement.write_bytes(b"changed source identity")
                os.replace(replacement, paths[0])
                raise pull.DeterministicMediaError("run_concat_failed")
            report, _ = self.run_mocked_v1_stitch(
                cfg, ["generation-1", "generation-1"], validate_run=replace_then_fail)
        self.assertEqual(report["status"], "unknown", report)
        self.assertEqual(report["reason_codes"], ["verification_transient"])
        self.assertEqual(report["nas_byte_decode_status"], "unknown")
        self.assertEqual(report["native_run_concat_status"], "unknown")
        self.assertEqual(report["clips"], [])
        self.assertEqual(report["native_runs"], [])

    def test_native_stitch_swap_and_swap_back_during_tool_is_unknown(self):
        with tempfile.TemporaryDirectory() as raw:
            cfg = self.config(Path(raw))
            swapped = False
            def swap_back(tool_path, *_args):
                nonlocal swapped
                if swapped:
                    return
                swapped = True
                original = cfg.output_dir / "recordings/v1-0.mp4"
                held = original.with_suffix(".held")
                replacement = original.with_suffix(".replacement")
                displaced = original.with_suffix(".displaced")
                replacement.write_bytes(b"different bytes")
                os.replace(original, held)
                os.replace(replacement, original)
                self.assertEqual(Path(tool_path).read_bytes(), b"v1-clip-0")
                os.replace(original, displaced)
                os.replace(held, original)
                displaced.unlink()
            report, _ = self.run_mocked_v1_stitch(
                cfg, ["generation-1"], validate_clip=swap_back)
        self.assertEqual(report["status"], "unknown", report)
        self.assertEqual(report["clips"], [])
        self.assertEqual(report["native_runs"], [])

    def test_native_stitch_inconsistent_clip_decode_is_unknown_without_axes(self):
        with tempfile.TemporaryDirectory() as raw:
            report, _ = self.run_mocked_v1_stitch(
                self.config(Path(raw)), ["generation-1"],
                validate_clip=lambda *_args: (_ for _ in ()).throw(
                    pull.MediaCertificationError("media verification result was inconsistent")))
        self.assertEqual(report["status"], "unknown", report)
        self.assertEqual(report["nas_byte_decode_status"], "unknown")
        self.assertEqual(report["native_run_concat_status"], "unknown")
        self.assertEqual(report["clips"], [])
        self.assertEqual(report["native_runs"], [])

    def test_native_stitch_inconsistent_concat_is_unknown_without_axes(self):
        with tempfile.TemporaryDirectory() as raw:
            report, _ = self.run_mocked_v1_stitch(
                self.config(Path(raw)), ["generation-1", "generation-1"],
                validate_run=lambda *_args: (_ for _ in ()).throw(
                    pull.MediaCertificationError("media verification result was inconsistent")))
        self.assertEqual(report["status"], "unknown", report)
        self.assertEqual(report["nas_byte_decode_status"], "unknown")
        self.assertEqual(report["native_run_concat_status"], "unknown")
        self.assertEqual(report["clips"], [])
        self.assertEqual(report["native_runs"], [])


    def aac_padding_verification(self):
        sha = lambda value: value * 64

        def track(media_type, output=False):
            value = {
                "media_type": media_type, "packet_count": 1800 if media_type == "video" else 5168,
                "packet_chain_sha256": sha("2") if media_type == "video" else "3930be7a305e40819fb3b78e0752c5e48bb3584e956b12686830112c0fd9d42e",
                "packet_timing_sha256": sha("3") if media_type == "video" else sha("5" if output else "4"),
                "packet_time_bases": ["1/90000"] if media_type == "video" else ["1/44100"],
                "first_packet_pts_seconds": "0", "last_packet_pts_seconds": "60",
                "first_packet_dts_seconds": "0", "last_packet_dts_seconds": "60",
                "packet_duration_seconds": "61", "decode_timeline_span_seconds": "61",
                "decoded_frames": 1800 if media_type == "video" else 5168,
                "first_timestamp": 0, "last_timestamp": 1,
                "timestamp_status": "monotonic" if output else "source_clips_independent",
            }
            if media_type == "audio":
                value.update({
                    "decoded_samples": 5291370 if output else 5290708,
                    "codec_profile": "LC", "codec_extradata_sha256": sha("6"),
                    "last_packet_pts_seconds": "5291670/44100" if output else "5291008/44100",
                    "last_packet_dts_seconds": "5291670/44100" if output else "5291008/44100",
                    "packet_duration_seconds": "5292694/44100" if output else "5292032/44100",
                    "decode_timeline_span_seconds": "5292694/44100" if output else "5292032/44100",
                })
                if not output:
                    value["aac_padding_normalized_timing_sha256"] = sha("5")
            return value

        contract = {
            "codec_name": "aac", "sample_rate": 44100, "channels": 2, "channel_layout": "stereo",
            "initial_padding": 0, "skip_samples": 0, "discard_padding": 662,
            "codec_delay": 0, "trailing_padding": 0,
        }
        sources = [
            {
                "clip_id": clip_id, "source_claim_sha256": sha(claim),
                "packet_count": 2584, "max_decoded_frame_samples": 1024,
                "last_decoded_frame_samples": 362, "terminal_packet_duration_samples": 1024,
                "trim_events": [{"packet_ordinal": 2584, "skip_samples": 0, "discard_padding": 662}],
            }
            for clip_id, claim in ((435622, "c"), (435623, "d"))
        ]
        output_trim = {
            "packet_count": 5168, "max_decoded_frame_samples": 1024,
            "last_decoded_frame_samples": 362, "terminal_packet_duration_samples": 1024,
            "trim_events": [{"packet_ordinal": 5168, "skip_samples": 0, "discard_padding": 662}],
        }
        source_fingerprint = {
            "duration_seconds": 120, "tracks": {"video": track("video"), "audio": track("audio")},
            "decoded_video_sha256": sha("a"), "audio_sequence_contracts": [dict(contract), dict(contract)],
            "effective_audio_bytes": 42325664, "effective_audio_sample_frames": 5290708,
            "effective_audio_sha256": "2edf342c" + "a" * 56,
        }
        output_fingerprint = {
            "duration_seconds": 120.015, "tracks": {"video": track("video", True), "audio": track("audio", True)},
            "decoded_video_sha256": sha("a"), "audio_sequence_contracts": [dict(contract)],
            "effective_audio_bytes": 42330960, "effective_audio_sample_frames": 5291370,
            "effective_audio_sha256": "a0a08641" + "b" * 56,
        }
        return {
            "status": "passed", "acceptance_mode": "video_frame_exact_audio_padding_normalized",
            "packet_payload_order_status": "passed", "decoded_frame_sequence_status": "passed",
            "decoded_frame_totals_status": "passed", "decoded_audio_totals_status": "aac_discard_padding_normalized",
            "output_timestamp_status": "passed", "strict_decode_status": "passed",
            "source_fingerprint": source_fingerprint, "output_fingerprint": output_fingerprint,
            "audio_padding_normalization": {
                "policy_version": "aac-discard-padding-v1", "sources": sources, "output": output_trim,
                "ordered_source_evidence_sha256": pull.joined_canonical_sha(sources),
                "decoded_audio_surplus_samples": 662, "packet_duration_delta_seconds": "331/22050",
                "decode_timeline_span_delta_seconds": "331/22050",
                "audio_content_status": "compressed_packets_exact_decoded_audio_not_sample_exact",
            },
        }

    def test_aac_padding_verification_accepts_exact_662_and_rejects_tamper(self):
        verification = self.aac_padding_verification()
        def go_order(value: object) -> object:
            if isinstance(value, list):
                return [go_order(item) for item in value]
            if not isinstance(value, dict):
                return value
            allowed = pull.JOINED_OBJECT_ORDERS.get(frozenset(value))
            order = next(iter(allowed)) if allowed else tuple(sorted(value))
            return {key: go_order(value[key]) for key in order}
        verification = go_order(verification)
        pull.valid_verification(verification)
        pull.decode_joined_json(pull.joined_canonical_bytes(verification))
        for label, mutate in (
            ("packet loss", lambda value: value["output_fingerprint"]["tracks"]["audio"].__setitem__("packet_count", 5167)),
            ("pixel change", lambda value: value["output_fingerprint"].__setitem__("decoded_video_sha256", "8" * 64)),
            ("source claim", lambda value: value["audio_padding_normalization"]["sources"][0].__setitem__("source_claim_sha256", "9" * 64)),
            ("noncanonical delta", lambda value: value["audio_padding_normalization"].__setitem__("packet_duration_delta_seconds", "662/44100")),
        ):
            with self.subTest(label=label):
                changed = json.loads(json.dumps(verification))
                mutate(changed)
                with self.assertRaises(ValueError):
                    pull.valid_verification(changed)

    def test_aac_padding_v2_validates_source_offsets_and_distinct_deltas(self):
        verification = self.aac_padding_verification()
        expected = verification["source_fingerprint"]
        actual = verification["output_fingerprint"]
        evidence = verification["audio_padding_normalization"]
        evidence["policy_version"] = "aac-discard-padding-v2"
        evidence["sources"].append(json.loads(json.dumps(evidence["sources"][-1])))
        evidence["sources"][-1]["clip_id"] = 435624
        evidence["sources"][-1]["source_claim_sha256"] = "e" * 64
        expected["audio_sequence_contracts"].append(dict(expected["audio_sequence_contracts"][-1]))
        discards = (0, 100, 353)
        self.assertEqual(len(evidence["sources"]), len(expected["audio_sequence_contracts"]))
        self.assertEqual(len(evidence["sources"]), len(discards))
        for item, contract, discard in zip(evidence["sources"], expected["audio_sequence_contracts"], discards):
            item["first_packet_pts_samples"] = discard
            item["first_packet_dts_samples"] = discard
            item["last_decoded_frame_samples"] = 1024 - discard
            item["trim_events"] = [] if discard == 0 else [{
                "packet_ordinal": item["packet_count"], "skip_samples": 0, "discard_padding": discard,
            }]
            contract["discard_padding"] = discard
        total_packets = sum(item["packet_count"] for item in evidence["sources"])
        expected["tracks"]["audio"]["packet_count"] = expected["tracks"]["audio"]["decoded_frames"] = total_packets
        actual["tracks"]["audio"]["packet_count"] = actual["tracks"]["audio"]["decoded_frames"] = total_packets
        evidence["output"]["packet_count"] = total_packets
        evidence["output"]["trim_events"][0]["packet_ordinal"] = total_packets
        evidence["output"]["last_decoded_frame_samples"] = 1024 - discards[-1]
        evidence["output"]["trim_events"][0]["discard_padding"] = discards[-1]
        actual["audio_sequence_contracts"][0]["discard_padding"] = discards[-1]

        decoded_surplus = sum(discards[:-1])
        timing_surplus = sum(discards[1:])
        want_audio = expected["tracks"]["audio"]
        got_audio = actual["tracks"]["audio"]
        evidence["decoded_audio_surplus_samples"] = decoded_surplus
        evidence["packet_duration_delta_seconds"] = str(pull.Fraction(timing_surplus, 44100))
        evidence["decode_timeline_span_delta_seconds"] = str(pull.Fraction(timing_surplus, 44100))
        got_audio["decoded_samples"] = want_audio["decoded_samples"] + decoded_surplus
        actual["effective_audio_sample_frames"] = expected["effective_audio_sample_frames"] + decoded_surplus
        actual["effective_audio_bytes"] = expected["effective_audio_bytes"] + decoded_surplus * 8
        for key in ("packet_duration_seconds", "decode_timeline_span_seconds", "last_packet_pts_seconds", "last_packet_dts_seconds"):
            got_audio[key] = str(pull.Fraction(want_audio[key]) + pull.Fraction(timing_surplus, 44100))
        first = str(pull.Fraction(discards[0], 44100))
        want_audio["first_packet_pts_seconds"] = want_audio["first_packet_dts_seconds"] = first
        got_audio["first_packet_pts_seconds"] = got_audio["first_packet_dts_seconds"] = first

        want_video = expected["tracks"]["video"]
        got_video = actual["tracks"]["video"]
        video_hold = pull.Fraction(1, 30)
        for key in ("packet_duration_seconds", "decode_timeline_span_seconds", "last_packet_pts_seconds", "last_packet_dts_seconds"):
            got_video[key] = str(pull.Fraction(want_video[key]) + video_hold)

        def go_order(value: object) -> object:
            if isinstance(value, list):
                return [go_order(item) for item in value]
            if not isinstance(value, dict):
                return value
            allowed = pull.JOINED_OBJECT_ORDERS.get(frozenset(value))
            order = next(iter(allowed)) if allowed else tuple(sorted(value))
            return {key: go_order(value[key]) for key in order}

        verification = go_order(verification)
        verification["audio_padding_normalization"]["ordered_source_evidence_sha256"] = pull.joined_canonical_sha(
            verification["audio_padding_normalization"]["sources"]
        )
        pull.valid_verification(verification)
        encoded = pull.joined_canonical_bytes(verification)
        self.assertIn(b'"first_packet_pts_samples":0,"first_packet_dts_samples":0', encoded)
        self.assertIn(b'"trim_events":[]', encoded)
        pull.decode_joined_json(encoded)

        def change_output_trim(value):
            value["audio_padding_normalization"]["output"]["last_decoded_frame_samples"] = 55
            value["audio_padding_normalization"]["output"]["trim_events"][0]["discard_padding"] = 969
            value["output_fingerprint"]["audio_sequence_contracts"][0]["discard_padding"] = 969

        def change_video_hold(value, delta):
            want = value["source_fingerprint"]["tracks"]["video"]
            got = value["output_fingerprint"]["tracks"]["video"]
            for key in ("packet_duration_seconds", "decode_timeline_span_seconds", "last_packet_pts_seconds", "last_packet_dts_seconds"):
                got[key] = str(pull.Fraction(want[key]) + delta)

        def decrease_source_offset(value):
            sources = value["audio_padding_normalization"]["sources"]
            contracts = value["source_fingerprint"]["audio_sequence_contracts"]
            for source, contract, discard in zip(sources, contracts, (100, 0, 353)):
                source["first_packet_pts_samples"] = source["first_packet_dts_samples"] = discard
                source["last_decoded_frame_samples"] = 1024 - discard
                source["trim_events"] = [] if discard == 0 else [{
                    "packet_ordinal": source["packet_count"], "skip_samples": 0, "discard_padding": discard,
                }]
                contract["discard_padding"] = discard
            timing_delta = pull.Fraction(353, 44100)
            evidence = value["audio_padding_normalization"]
            evidence["packet_duration_delta_seconds"] = evidence["decode_timeline_span_delta_seconds"] = str(timing_delta)
            want_audio = value["source_fingerprint"]["tracks"]["audio"]
            got_audio = value["output_fingerprint"]["tracks"]["audio"]
            for key in ("packet_duration_seconds", "decode_timeline_span_seconds", "last_packet_pts_seconds", "last_packet_dts_seconds"):
                got_audio[key] = str(pull.Fraction(want_audio[key]) + timing_delta)
            first = str(pull.Fraction(100, 44100))
            want_audio["first_packet_pts_seconds"] = want_audio["first_packet_dts_seconds"] = first
            got_audio["first_packet_pts_seconds"] = got_audio["first_packet_dts_seconds"] = first

        for label, mutate in (
            ("missing source PTS", lambda value: value["audio_padding_normalization"]["sources"][0].pop("first_packet_pts_samples")),
            ("source PTS differs from discard", lambda value: value["audio_padding_normalization"]["sources"][0].__setitem__("first_packet_pts_samples", 1)),
            ("source DTS differs from discard", lambda value: value["audio_padding_normalization"]["sources"][1].__setitem__("first_packet_dts_samples", 99)),
            ("timing uses non-final discards", lambda value: value["audio_padding_normalization"].__setitem__("packet_duration_delta_seconds", str(pull.Fraction(decoded_surplus, 44100)))),
            ("decoded surplus uses non-initial offsets", lambda value: value["audio_padding_normalization"].__setitem__("decoded_audio_surplus_samples", timing_surplus)),
            ("output trim differs from final source", change_output_trim),
            ("video first timestamp differs", lambda value: value["output_fingerprint"]["tracks"]["video"].__setitem__("first_packet_dts_seconds", "1/30")),
            ("video hold is incoherent", lambda value: value["output_fingerprint"]["tracks"]["video"].__setitem__("last_packet_pts_seconds", value["source_fingerprint"]["tracks"]["video"]["last_packet_pts_seconds"])),
            ("video source timeline is incomplete", lambda value: value["source_fingerprint"]["tracks"]["video"].__setitem__("decode_timeline_span_seconds", "60")),
            ("video hold exceeds seam budget", lambda value: change_video_hold(value, 3)),
        ):
            with self.subTest(label=label):
                changed = json.loads(json.dumps(verification))
                mutate(changed)
                changed["audio_padding_normalization"]["ordered_source_evidence_sha256"] = pull.joined_canonical_sha(
                    changed["audio_padding_normalization"]["sources"]
                )
                with self.assertRaises(ValueError):
                    pull.valid_verification(changed)

        for mutate, message in (
            (lambda value: change_video_hold(value, -1), "video hold conflicts"),
            (decrease_source_offset, "source offsets decrease"),
        ):
            changed = json.loads(json.dumps(verification))
            mutate(changed)
            changed["audio_padding_normalization"]["ordered_source_evidence_sha256"] = pull.joined_canonical_sha(
                changed["audio_padding_normalization"]["sources"]
            )
            with self.assertRaisesRegex(ValueError, message):
                pull.valid_verification(changed)

        constant = self.aac_padding_verification()
        constant_evidence = constant["audio_padding_normalization"]
        constant_evidence["policy_version"] = "aac-discard-padding-v2"
        for item in constant_evidence["sources"]:
            item["first_packet_pts_samples"] = item["first_packet_dts_samples"] = 662
        constant = go_order(constant)
        constant_evidence = constant["audio_padding_normalization"]
        constant_evidence["ordered_source_evidence_sha256"] = pull.joined_canonical_sha(constant_evidence["sources"])
        with self.assertRaisesRegex(ValueError, "variable AAC padding policy has constant offsets"):
            pull.valid_verification(constant)

    def test_aac_padding_v1_rejects_v2_only_source_fields(self):
        verification = self.aac_padding_verification()
        verification["audio_padding_normalization"]["sources"][0].update({
            "first_packet_pts_samples": 662,
            "first_packet_dts_samples": 662,
        })
        def go_order(value: object) -> object:
            if isinstance(value, list):
                return [go_order(item) for item in value]
            if not isinstance(value, dict):
                return value
            allowed = pull.JOINED_OBJECT_ORDERS.get(frozenset(value))
            order = next(iter(allowed)) if allowed else tuple(sorted(value))
            return {key: go_order(value[key]) for key in order}

        verification = go_order(verification)
        evidence = verification["audio_padding_normalization"]
        evidence["ordered_source_evidence_sha256"] = pull.joined_canonical_sha(evidence["sources"])
        with self.assertRaisesRegex(ValueError, "AAC trim evidence has invalid fields"):
            pull.valid_verification(verification)


    def test_aac_padding_hour_schema_and_ordered_source_claims(self):
        verification = self.aac_padding_verification()
        run_sources = [{"clip_id": 435622}, {"clip_id": 435623}]
        claims = {435622: "c" * 64, 435623: "d" * 64}
        with mock.patch.object(pull, "source_claim_sha", side_effect=lambda sources: claims[sources[0]["clip_id"]]):
            pull.valid_aac_padding_source_claims(verification, run_sources)
            reversed_sources = list(reversed(run_sources))
            with self.assertRaises(ValueError):
                pull.valid_aac_padding_source_claims(verification, reversed_sources)
        pull.valid_hour_manifest_schema(1, False)
        pull.valid_hour_manifest_schema(2, True)
        for schema_version, has_aac_padding in ((1, True), (2, False), (3, True)):
            with self.assertRaises(ValueError):
                pull.valid_hour_manifest_schema(schema_version, has_aac_padding)


class UploadProbeTests(unittest.TestCase):
    def runtime(self):
        return SimpleNamespace(upload_probe_activity=mock.Mock(side_effect=[("draining", 100, False), ("idle", 250, True)]))

    def serve(self, status=200):
        import http.server
        import socketserver

        received = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_PUT(self):
                length = int(self.headers["Content-Length"])
                remaining, digest = length, hashlib.sha256()
                while remaining:
                    chunk = self.rfile.read(min(remaining, 1 << 20))
                    if not chunk:
                        break
                    digest.update(chunk)
                    remaining -= len(chunk)
                received.append((self.path, length, length - remaining, self.headers.get("X-Signed"), self.headers.get("User-Agent")))
                self.send_response(status)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *_args):
                pass

        class LocalServer(http.server.ThreadingHTTPServer):
            def server_bind(self):
                # HTTPServer.server_bind resolves the FQDN, which can stall for
                # tens of seconds on hosts with slow reverse DNS.
                socketserver.TCPServer.server_bind(self)
                self.server_name, self.server_port = self.server_address[:2]

        server = LocalServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        port = server.server_address[1]
        real = pull.http.client.HTTPConnection

        def local_connection(netloc, timeout, blocksize):
            self.assertEqual(netloc, "bucket.example.test")
            return real("127.0.0.1", port, timeout=timeout, blocksize=blocksize)

        patcher = mock.patch.object(pull.http.client, "HTTPSConnection", side_effect=local_connection)
        patcher.start()
        self.addCleanup(patcher.stop)
        return received

    def target(self, sizes, probe_id=9):
        return {
            "enabled": True, "due": True, "retry_after_sec": 21600, "probe_id": probe_id,
            "size_bytes": sum(sizes), "streams": len(sizes),
            "parts": [
                {"url": "https://bucket.example.test/bucket/nas-probes/13/x-%d/part-%d?X-Amz-Signature=abc" % (probe_id, i),
                 "method": "PUT", "size_bytes": size, "headers": {"Content-Length": str(size), "X-Signed": "yes"}}
                for i, size in enumerate(sizes)
            ],
        }

    def test_body_streams_exact_size_from_one_block(self):
        body = pull.UploadProbeBody(2500, b"x" * 1000, time.monotonic() + 60)
        chunks = []
        while True:
            chunk = body.read(4096)
            if not chunk:
                break
            chunks.append(len(chunk))
        self.assertEqual(chunks, [1000, 1000, 500])
        self.assertEqual(body.sent, 2500)
        expired = pull.UploadProbeBody(10, b"x", time.monotonic() - 1)
        with self.assertRaises(pull.UploadProbeTimeout):
            expired.read(1)

    def test_target_validation_fails_closed(self):
        pull.valid_upload_probe_target(self.target([10, 20]))
        bad = [
            dict(self.target([10]), probe_id=0),
            dict(self.target([10]), size_bytes=11),
            dict(self.target([10]), streams=2),
            dict(self.target([10]), size_bytes=pull.UPLOAD_PROBE_MAX_BYTES + 1),
        ]
        insecure = self.target([10])
        insecure["parts"][0]["url"] = "http://bucket.example.test/x"
        wrong_method = self.target([10])
        wrong_method["parts"][0]["method"] = "POST"
        for target in bad + [insecure, wrong_method, None]:
            with self.assertRaises(RuntimeError):
                pull.valid_upload_probe_target(target)

    def test_run_upload_probe_uploads_all_parts_concurrently_and_reports_activity(self):
        received = self.serve()
        sizes = [3 * 1024 * 1024 + 7, 3 * 1024 * 1024, 5]
        probe_id, result = pull.run_upload_probe(self.runtime(), self.target(sizes))
        self.assertEqual(probe_id, 9)
        self.assertEqual(result["error"], "")
        self.assertEqual(result["bytes_uploaded"], sum(sizes))
        self.assertGreaterEqual(result["duration_ms"], 1)
        self.assertEqual(result["client_phase_start"], "draining")
        self.assertEqual(result["client_phase_end"], "idle")
        self.assertTrue(result["joined_transfer_active"])
        self.assertEqual(result["bytes_pulled_during"], 150)
        self.assertEqual(sorted((r[1], r[2], r[3]) for r in received), sorted((s, s, "yes") for s in sizes))
        self.assertTrue(all(r[0].startswith("/bucket/nas-probes/13/") and "X-Amz-Signature=abc" in r[0] for r in received))
        self.assertTrue(all(r[4] == pull.USER_AGENT for r in received))

    def download_parts(self, target):
        return [{"url": part["url"].replace("X-Amz-Signature=abc", "X-Amz-Signature=get"), "method": "GET",
                 "size_bytes": part["size_bytes"]} for part in target["parts"]]

    def test_download_probe_parts_are_optional_and_fail_closed(self):
        target = self.target([10, 20])
        _, parts = pull.valid_upload_probe_target(target)
        self.assertEqual(pull.valid_download_probe_parts(target, parts), [])
        target["download_parts"] = self.download_parts(target)
        self.assertEqual([p["size_bytes"] for p in pull.valid_download_probe_parts(target, parts)], [10, 20])
        for mutate in (lambda d: d.pop(), lambda d: d[0].update(method="PUT"), lambda d: d[0].update(size_bytes=11),
                       lambda d: d[0].update(url="http://bucket.example.test/x")):
            bad = dict(target, download_parts=self.download_parts(target))
            mutate(bad["download_parts"])
            with self.assertRaises(RuntimeError):
                pull.valid_download_probe_parts(bad, parts)

    def test_run_download_probe_measures_complete_and_partial_reads(self):
        class Response:
            def __init__(self, size, status=200):
                self.status, self.remaining = status, size
            def read(self, n):
                n = min(n, self.remaining)
                self.remaining -= n
                return b"x" * n
        class Connection:
            sizes = {}
            def __init__(self, netloc, timeout, blocksize):
                self.path = None
            def request(self, method, path, headers):
                assert method == "GET" and headers["User-Agent"] == pull.USER_AGENT
                self.path = path
            sock = None
            def getresponse(self):
                return Response(*Connection.sizes[self.path])
            def close(self):
                pass
        parts = [{"url": pull.urllib.parse.urlsplit("https://bucket.example.test/p%d?sig" % i), "size_bytes": 3 * 1024 * 1024 + i}
                 for i in range(3)]
        Connection.sizes = {"/p%d?sig" % i: (3 * 1024 * 1024 + i,) for i in range(3)}
        with mock.patch.object(pull.http.client, "HTTPSConnection", Connection):
            total, duration_ms, error = pull.run_download_probe(parts)
        self.assertEqual((total, error), (sum(p["size_bytes"] for p in parts), ""))
        self.assertGreaterEqual(duration_ms, 1)
        Connection.sizes["/p1?sig"] = (10,)
        with mock.patch.object(pull.http.client, "HTTPSConnection", Connection):
            total, _, error = pull.run_download_probe(parts)
        self.assertIn("received", error)
        self.assertEqual(total, parts[0]["size_bytes"] + 10 + parts[2]["size_bytes"])
        # Bytes read before a failure still count toward the reported total.
        original = Response.read
        def failing_read(self, n):
            if self.remaining < 1024 * 1024:
                raise OSError("reset")
            return original(self, n)
        Connection.sizes["/p1?sig"] = (3 * 1024 * 1024 + 1,)
        with mock.patch.object(pull.http.client, "HTTPSConnection", Connection), mock.patch.object(Response, "read", failing_read):
            total, _, error = pull.run_download_probe(parts[1:2])
        self.assertIn("reset", error)
        self.assertEqual(total, 3 * 1024 * 1024)
        with mock.patch.object(pull, "UPLOAD_PROBE_MAX_SEC", -1):
            _, _, error = pull.run_download_probe(parts[:1])
        self.assertIn("time cap", error)
        Connection.sizes["/p1?sig"] = (0, 403)
        with mock.patch.object(pull.http.client, "HTTPSConnection", Connection):
            _, _, error = pull.run_download_probe(parts)
        self.assertIn("HTTP 403", error)

    def test_run_upload_probe_downloads_after_a_complete_upload_only(self):
        self.serve()
        target = self.target([1000, 24])
        target["download_parts"] = self.download_parts(target)
        with mock.patch.object(pull, "run_download_probe", return_value=(1024, 250, "")) as download:
            _, result = pull.run_upload_probe(self.runtime(), target)
        download.assert_called_once()
        self.assertEqual((result["bytes_downloaded"], result["download_duration_ms"]), (1024, 250))
        self.assertNotIn("download_error", result)

    def test_run_upload_probe_skips_download_after_failed_upload(self):
        self.serve(status=403)
        target = self.target([1000])
        target["download_parts"] = self.download_parts(target)
        with mock.patch.object(pull, "run_download_probe") as download:
            _, result = pull.run_upload_probe(self.runtime(), target)
        download.assert_not_called()
        self.assertNotIn("bytes_downloaded", result)

    def test_run_upload_probe_reports_http_failure(self):
        self.serve(status=403)
        _, result = pull.run_upload_probe(self.runtime(), self.target([1000]))
        self.assertIn("HTTP 403", result["error"])
        self.assertEqual(result["bytes_uploaded"], 1000)

    def test_upload_probe_once_respects_disabled_and_not_due(self):
        for response in ({"enabled": False, "due": False, "retry_after_sec": 3600}, {"enabled": True, "due": False, "retry_after_sec": 500}):
            with mock.patch.object(pull, "request_json", return_value=response) as request, mock.patch.object(pull, "run_upload_probe") as run_probe:
                self.assertEqual(pull.upload_probe_once(SimpleNamespace(), None), response["retry_after_sec"])
            run_probe.assert_not_called()
            request.assert_called_once()
            self.assertEqual(request.call_args.args[2], "/account/connections/upload-probe")

    def test_upload_probe_once_reports_result_to_probe_path(self):
        target = self.target([10], probe_id=42)
        result = {"bytes_uploaded": 10, "duration_ms": 1000, "error": ""}
        with mock.patch.object(pull, "request_json", side_effect=[target, {"ok": True}]) as request, mock.patch.object(
            pull, "run_upload_probe", return_value=(42, result)
        ):
            self.assertEqual(pull.upload_probe_once(SimpleNamespace(), None), 21600)
        self.assertEqual(request.call_args_list[1].args[2], "/account/connections/upload-probe/42/result")
        self.assertIs(request.call_args_list[1].kwargs["body"], result)

    def test_report_upload_probe_retries_transient_and_accepts_duplicate(self):
        def http_error(code):
            return urllib.error.HTTPError("https://stoarama.test", code, "x", {}, None)

        sleeps = []
        with mock.patch.object(pull, "request_json", side_effect=[urllib.error.URLError(ConnectionResetError()), http_error(409)]) as request:
            pull.report_upload_probe(SimpleNamespace(), 5, {"x": 1}, sleep=sleeps.append)
        self.assertEqual(request.call_count, 2)
        self.assertEqual(sleeps, [pull.UPLOAD_PROBE_REPORT_BACKOFF_SEC])
        with mock.patch.object(pull, "request_json", side_effect=http_error(400)) as request, self.assertRaises(urllib.error.HTTPError):
            pull.report_upload_probe(SimpleNamespace(), 5, {"x": 1}, sleep=sleeps.append)
        self.assertEqual(request.call_count, 1)
        with mock.patch.object(pull, "request_json", side_effect=http_error(503)) as request, self.assertRaises(urllib.error.HTTPError):
            pull.report_upload_probe(SimpleNamespace(), 5, {"x": 1}, sleep=lambda _s: None)
        self.assertEqual(request.call_count, pull.UPLOAD_PROBE_REPORT_ATTEMPTS)

    def test_upload_probe_wait_is_bounded_and_jittered(self):
        low, high = SimpleNamespace(uniform=lambda a, b: a), SimpleNamespace(uniform=lambda a, b: b)
        self.assertAlmostEqual(pull.upload_probe_wait(21600, low), 21600 * 0.9)
        self.assertAlmostEqual(pull.upload_probe_wait(21600, high), 21600 * 1.1)
        self.assertAlmostEqual(pull.upload_probe_wait(1, low), pull.UPLOAD_PROBE_MIN_WAIT_SEC * 0.9)
        self.assertAlmostEqual(pull.upload_probe_wait(10**9, high), pull.UPLOAD_PROBE_MAX_WAIT_SEC * 1.1)
        self.assertAlmostEqual(pull.upload_probe_wait("junk", low), pull.UPLOAD_PROBE_ERROR_WAIT_SEC * 0.9)

    def test_upload_probe_loop_survives_failures(self):
        stop = threading.Event()
        waits = []

        def fake_wait(timeout):
            waits.append(timeout)
            return len(waits) > 2

        stop.wait = fake_wait
        rng = SimpleNamespace(uniform=lambda a, b: a)
        with mock.patch.object(pull, "upload_probe_once", side_effect=[RuntimeError("boom"), 21600]) as once, mock.patch.object(pull, "log"):
            pull.upload_probe_loop(SimpleNamespace(), None, stop, rng)
        self.assertEqual(once.call_count, 2)
        self.assertEqual(waits[0], pull.UPLOAD_PROBE_STARTUP_DELAY_SEC[0])
        self.assertAlmostEqual(waits[1], pull.UPLOAD_PROBE_ERROR_WAIT_SEC * 0.9)
        self.assertAlmostEqual(waits[2], 21600 * 0.9)

    def test_runtime_reports_probe_activity(self):
        runtime = pull.Runtime.__new__(pull.Runtime)
        runtime.lock = threading.Lock()
        runtime.phase = pull.Phase.DRAINING
        runtime.bytes_pulled = 77
        runtime.joined_transfer = None
        self.assertEqual(runtime.upload_probe_activity(), ("draining", 77, False))


class RestoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.cfg = SimpleNamespace(output_dir=self.root, restore_workers=2)
        pull.reset_restore_connections()
        self.addCleanup(pull.reset_restore_connections)
        self.body = b"clip bytes " * 1000
        (self.root / "Rec" / "July").mkdir(parents=True)
        (self.root / "Rec" / "July" / "a.mp4").write_bytes(self.body)

    def task(self, **overrides):
        raw = {
            "task_id": 7, "attempt": 1, "clip_id": 42, "relative_path": "Rec/July/a.mp4",
            "size_bytes": len(self.body), "sha256": hashlib.sha256(self.body).hexdigest(),
            "put": {"url": "https://bucket.example.test/stoarama/managed/a.mp4?X-Amz-Signature=abc", "method": "PUT",
                    "headers": {"Content-Type": "video/mp4", "If-None-Match": "*", "Content-Length": str(len(self.body))}},
        }
        raw.update(overrides)
        return raw

    def serve(self, status=200):
        import http.server
        import socketserver

        received = []

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_PUT(self):
                data = self.rfile.read(int(self.headers["Content-Length"]))
                received.append((self.path, data, self.headers.get("If-None-Match"), self.headers.get("Content-Type")))
                self.send_response(status)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *_args):
                pass

        class LocalServer(http.server.ThreadingHTTPServer):
            def server_bind(self):
                socketserver.TCPServer.server_bind(self)
                self.server_name, self.server_port = self.server_address[:2]

        server = LocalServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        port = server.server_address[1]
        real = pull.http.client.HTTPConnection

        def local_connection(netloc, timeout, blocksize):
            self.assertEqual(netloc, "bucket.example.test")
            return real("127.0.0.1", port, timeout=timeout, blocksize=blocksize)

        patcher = mock.patch.object(pull.http.client, "HTTPSConnection", side_effect=local_connection)
        patcher.start()
        self.addCleanup(patcher.stop)
        return received

    def test_valid_restore_task_rejects_unsafe_tasks(self):
        task = pull.valid_restore_task(self.task())
        self.assertEqual(str(task["relative_path"]), "Rec/July/a.mp4")
        for bad in (
            {"relative_path": "../etc/passwd"}, {"relative_path": "joined/x.mp4"}, {"relative_path": ""},
            {"sha256": "A" * 64}, {"size_bytes": 0}, {"attempt": "1"}, {"task_id": True},
            {"size_bytes": pull.RESTORE_MAX_BYTES + 1},
            {"put": {"url": "http://bucket.example.test/x", "method": "PUT", "headers": {}}},
            {"put": {"url": "https://bucket.example.test/x", "method": "POST", "headers": {}}},
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                pull.valid_restore_task(self.task(**bad))

    def test_valid_restore_task_reads_outputs_only_under_joined(self):
        rel = "Rec/July/01-Wednesday/Rec_hour_05_050000-060000.mp4"
        (self.root / "joined" / "Rec" / "July" / "01-Wednesday").mkdir(parents=True)
        (self.root / "joined" / rel).write_bytes(self.body)
        output = self.task(relative_path="joined/" + rel, output_id=99)
        del output["clip_id"]
        task = pull.valid_restore_task(output)
        self.assertEqual((str(task["relative_path"]), task["output_id"], task["subject"]), ("joined/" + rel, 99, "output=99"))
        received = self.serve(200)
        self.assertEqual(pull.run_restore_task(self.cfg, task)["outcome"], "uploaded")
        self.assertEqual(received[0][1], self.body)
        for bad in (
            {"output_id": 99, "clip_id": 42}, {"output_id": 0}, {"output_id": 99, "relative_path": rel},
            {"output_id": 99, "relative_path": "joined/../" + rel}, {"output_id": 99, "relative_path": "joined/Rec/x.mp4"},
            {"output_id": 99, "relative_path": "joined/joined/" + rel},
        ):
            raw = self.task(**bad)
            if "clip_id" not in bad:
                del raw["clip_id"]
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                pull.valid_restore_task(raw)

    def test_run_restore_task_uploads_exact_verified_bytes(self):
        received = self.serve(200)
        result = pull.run_restore_task(self.cfg, pull.valid_restore_task(self.task()))
        self.assertEqual(result["outcome"], "uploaded", result)
        self.assertEqual(result["bytes_uploaded"], len(self.body))
        self.assertEqual(result["attempt"], 1)
        self.assertEqual(len(received), 1)
        path, data, if_none_match, content_type = received[0]
        self.assertEqual((path.split("?")[0], data, if_none_match, content_type), ("/stoarama/managed/a.mp4", self.body, "*", "video/mp4"))

    def test_restore_connections_are_reused_per_host(self):
        received = self.serve(200)
        opened = []
        real_factory = pull.http.client.HTTPSConnection.side_effect

        def counting(netloc, timeout, blocksize):
            opened.append(netloc)
            return real_factory(netloc, timeout, blocksize)

        pull.http.client.HTTPSConnection.side_effect = counting
        task = pull.valid_restore_task(self.task())
        for _ in range(3):
            self.assertEqual(pull.run_restore_task(self.cfg, task)["outcome"], "uploaded")
        self.assertEqual(len(received), 3)
        self.assertEqual(opened, ["bucket.example.test"])

    def test_restore_once_worker_reuses_its_connection_across_leases(self):
        received = self.serve(200)
        opened = []
        real_factory = pull.http.client.HTTPSConnection.side_effect

        def counting(netloc, timeout, blocksize):
            opened.append(netloc)
            return real_factory(netloc, timeout, blocksize)

        pull.http.client.HTTPSConnection.side_effect = counting
        leases = [[self.task(task_id=1)], [self.task(task_id=2)], [self.task(task_id=3)]]

        def fake_request(cfg, method, path, body=None, timeout=None, **_kw):
            if path.endswith("/lease"):
                return {"retry_after_sec": 120, "tasks": leases.pop(0) if leases else []}
            return {"ok": True, "state": "verified"}

        cfg = SimpleNamespace(output_dir=self.root, restore_workers=1)
        with mock.patch.object(pull, "request_json", side_effect=fake_request):
            self.assertEqual(pull.restore_once(cfg), 120)
        self.assertEqual(len(received), 3)
        self.assertEqual(opened, ["bucket.example.test"])

    def test_restore_put_retries_once_on_a_stale_connection(self):
        received = self.serve(200)
        calls = []
        real = pull.restore_https

        def flaky(*args, **kwargs):
            calls.append(args[1])
            if len(calls) == 1:
                raise pull.http.client.RemoteDisconnected("closed")
            return real(*args, **kwargs)

        with mock.patch.object(pull, "restore_https", side_effect=flaky):
            result = pull.run_restore_task(self.cfg, pull.valid_restore_task(self.task()))
        self.assertEqual((result["outcome"], calls), ("uploaded", ["PUT", "PUT"]))
        self.assertEqual(received[0][1], self.body)

    def test_run_restore_task_maps_existing_key_and_http_failure(self):
        self.serve(412)
        self.assertEqual(pull.run_restore_task(self.cfg, pull.valid_restore_task(self.task()))["outcome"], "exists")

    def test_run_restore_task_retries_http_failure(self):
        self.serve(503)
        result = pull.run_restore_task(self.cfg, pull.valid_restore_task(self.task()))
        self.assertEqual((result["outcome"], result["error"]), ("upload_failed", "restore PUT returned HTTP 503"))

    def test_run_restore_task_never_uploads_unproven_local_bytes(self):
        received = self.serve(200)
        missing = pull.run_restore_task(self.cfg, pull.valid_restore_task(self.task(relative_path="Rec/July/none.mp4")))
        self.assertEqual(missing["outcome"], "local_missing")
        wrong_sha = pull.run_restore_task(self.cfg, pull.valid_restore_task(self.task(sha256="0" * 64)))
        self.assertEqual(wrong_sha["outcome"], "local_mismatch")
        wrong_size = pull.run_restore_task(self.cfg, pull.valid_restore_task(self.task(size_bytes=len(self.body) + 1)))
        self.assertEqual(wrong_size["outcome"], "local_mismatch")
        os.symlink(self.root / "Rec" / "July" / "a.mp4", self.root / "Rec" / "July" / "link.mp4")
        linked = pull.run_restore_task(self.cfg, pull.valid_restore_task(self.task(relative_path="Rec/July/link.mp4")))
        self.assertEqual(linked["outcome"], "local_missing")
        self.assertEqual(received, [])

    def test_restore_once_leases_runs_and_reports_each_task(self):
        second = self.task(task_id=8, attempt=2)
        leases = [
            [self.task(), second],
            [{"task_id": 9, "attempt": 1, "relative_path": "../x"}],
        ]
        calls = []
        report_threads = {}
        reported_7 = threading.Event()
        main_thread = threading.current_thread()

        def fake_request(cfg, method, path, body=None, timeout=None, **_kw):
            calls.append((method, path, body))
            if path.endswith("/lease"):
                self.assertLessEqual(body["max_tasks"], 2)
                self.assertIs(body["output_restores"], True)
                if leases:
                    return {"retry_after_sec": 1, "tasks": leases.pop(0)}
                return {"retry_after_sec": 120, "tasks": []}
            task_id = int(path.split("/")[-2])
            report_threads[task_id] = threading.current_thread()
            if task_id == 7:
                reported_7.set()
            return {"ok": True, "state": "verified"}

        def fake_run(cfg, task):
            if task["task_id"] == 8:
                # Task 8's upload is still running when task 7 is reported:
                # reporting must happen in the worker, not after the batch.
                self.assertTrue(reported_7.wait(5))
            return {7: {"attempt": 1, "outcome": "uploaded", "error": "", "bytes_uploaded": 5, "duration_ms": 1},
                    8: {"attempt": 2, "outcome": "exists", "error": "", "bytes_uploaded": 0, "duration_ms": 1}}[task["task_id"]]

        with mock.patch.object(pull, "request_json", side_effect=fake_request), \
                mock.patch.object(pull, "run_restore_task", side_effect=fake_run):
            # The all-invalid second lease ends the run with its retry_after.
            self.assertEqual(pull.restore_once(self.cfg), 1)
        lease_sizes = [body["max_tasks"] for _m, path, body in calls if path.endswith("/lease")]
        self.assertEqual(lease_sizes[0], 2)
        self.assertNotIn(main_thread, (report_threads[7], report_threads[8]))
        reported = sorted((path, body["attempt"], body["outcome"]) for _m, path, body in calls if not path.endswith("/lease"))
        self.assertEqual(reported, [
            ("/account/connections/nas-restore/7/result", 1, "uploaded"),
            ("/account/connections/nas-restore/8/result", 2, "exists"),
            ("/account/connections/nas-restore/9/result", 1, "local_missing"),
        ])

    def test_restore_once_idle_returns_server_wait_and_report_treats_409_as_stale(self):
        with mock.patch.object(pull, "request_json", return_value={"retry_after_sec": 120, "tasks": []}):
            self.assertEqual(pull.restore_once(self.cfg), 120)
        self.assertEqual(pull.restore_wait(99999), pull.RESTORE_MAX_WAIT_SEC)
        self.assertEqual(pull.restore_wait("x"), pull.RESTORE_ERROR_WAIT_SEC)
        conflict = urllib.error.HTTPError("u", 409, "conflict", {}, None)
        with mock.patch.object(pull, "request_json", side_effect=conflict):
            self.assertEqual(pull.report_restore(self.cfg, 7, {}), {"state": "stale"})
        flaky = [urllib.error.HTTPError("u", 503, "busy", {}, None), {"state": "verified"}]
        with mock.patch.object(pull, "request_json", side_effect=flaky):
            self.assertEqual(pull.report_restore(self.cfg, 7, {}, sleep=lambda _s: None), {"state": "verified"})
class NASBenchmarkTests(unittest.TestCase):
    SERVER_HOST_FIELDS = {
        "machine", "system", "kernel_release", "python_version", "cpu_model", "cpu_count", "affinity_cpus",
        "cgroup_cpu_limit", "mem_total_bytes", "mem_available_bytes", "cgroup_memory_limit_bytes",
        "state_exec_allowed", "load1",
    }

    def config(self, root):
        return NASPullTests.config(self, root)

    def test_cgroup_limits_v2_v1_and_unlimited(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "cpu.max").write_text("max 100000\n")
            (root / "memory.max").write_text("max\n")
            self.assertIsNone(pull.cgroup_cpu_limit(str(root)))
            self.assertIsNone(pull.cgroup_memory_limit(str(root)))
            (root / "cpu.max").write_text("250000 100000\n")
            (root / "memory.max").write_text("4294967296\n")
            self.assertEqual(pull.cgroup_cpu_limit(str(root)), 2.5)
            (root / "cpu.max").write_text("40 100000\n")  # rounds to 0.0
            self.assertIsNone(pull.cgroup_cpu_limit(str(root)))
            self.assertEqual(pull.cgroup_memory_limit(str(root)), 4294967296)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "cpu").mkdir()
            (root / "memory").mkdir()
            (root / "cpu" / "cpu.cfs_quota_us").write_text("-1\n")
            (root / "cpu" / "cpu.cfs_period_us").write_text("100000\n")
            (root / "memory" / "memory.limit_in_bytes").write_text("9223372036854771712\n")
            self.assertIsNone(pull.cgroup_cpu_limit(str(root)))
            self.assertIsNone(pull.cgroup_memory_limit(str(root)))
            (root / "cpu" / "cpu.cfs_quota_us").write_text("200000\n")
            self.assertEqual(pull.cgroup_cpu_limit(str(root)), 2.0)
        with tempfile.TemporaryDirectory() as tmp:
            self.assertIsNone(pull.cgroup_cpu_limit(tmp))
            self.assertIsNone(pull.cgroup_memory_limit(tmp))

    def test_meminfo_and_cpu_model(self):
        self.assertEqual(pull.meminfo_bytes("MemTotal:  8000 kB\nMemFree: 1 kB\nMemAvailable: 2000 kB\n"),
                         (8000 * 1024, 2000 * 1024))
        self.assertEqual(pull.meminfo_bytes(None), (0, 0))
        self.assertEqual(pull.cpu_model("processor: 0\nmodel name\t: AMD Ryzen Embedded V1500B\n"), "AMD Ryzen Embedded V1500B")
        self.assertEqual(pull.cpu_model(""), "")
        clipped = pull._host_text("\u00e9" * 200)
        self.assertLessEqual(len(clipped.encode("utf-8")), 256)
        self.assertEqual(clipped, "\u00e9" * 128)

    def test_host_facts_match_server_fields_and_probe_exec(self):
        with tempfile.TemporaryDirectory() as tmp:
            facts = pull.HostFacts(Path(tmp))()
            optional = {"client_rss_bytes", "client_peak_rss_bytes", "memory_diagnostics"}
            self.assertTrue(self.SERVER_HOST_FIELDS <= set(facts))
            self.assertTrue(set(facts) <= self.SERVER_HOST_FIELDS | optional)
            self.assertTrue(facts["state_exec_allowed"])
            self.assertGreaterEqual(facts["cpu_count"], 1)
            self.assertEqual(list((Path(tmp) / "tools").iterdir()), [])
            json.dumps(facts)

    def test_heartbeat_carries_host_facts_and_survives_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = self.config(Path(tmp))
            runtime = pull.Runtime(cfg)
            self.assertNotIn("host", runtime.heartbeat_payload(None))
            runtime.host_facts = lambda: {"machine": "x86_64"}
            self.assertEqual(runtime.heartbeat_payload(None)["host"],
                             {"machine": "x86_64", "release": {"candidate": False, "stable": False}})
            runtime.release_candidate_at_start = True
            self.assertEqual(runtime.heartbeat_payload(None)["host"]["release"],
                             {"candidate": True, "stable": False})
            runtime.stable_marked = True
            self.assertEqual(runtime.heartbeat_payload(None)["host"]["release"],
                             {"candidate": False, "stable": True})

            def broken():
                raise OSError("no proc")
            runtime.host_facts = broken
            self.assertNotIn("host", runtime.heartbeat_payload(None))

    def test_update_waits_for_active_benchmark(self):
        ready = threading.Event()
        ready.set()
        worker = SimpleNamespace(is_alive=lambda: False)
        self.assertTrue(pull.update_can_exec(ready, worker))
        pull.BENCHMARK_ACTIVE.set()
        try:
            self.assertFalse(pull.update_can_exec(ready, worker))
        finally:
            pull.BENCHMARK_ACTIVE.clear()

    def test_valid_benchmark_task(self):
        clip = {"clip_id": 1, "relative_path": "a/b.mp4", "size_bytes": 5, "sha256": "a" * 64}
        task = {"benchmark_id": 3, "deadline_sec": 99999, "clips": [clip]}
        benchmark_id, deadline, clips = pull.valid_benchmark_task(task)
        self.assertEqual((benchmark_id, deadline, len(clips)), (3, pull.BENCHMARK_MAX_DEADLINE_SEC, 1))
        for broken in (
            {**task, "benchmark_id": 0}, {**task, "deadline_sec": 0}, {**task, "clips": []},
            {**task, "clips": [{**clip, "sha256": "A" * 64}]}, {**task, "clips": [{**clip, "size_bytes": 0}]},
            {**task, "clips": [clip] * (pull.BENCHMARK_MAX_CLIPS + 1)},
        ):
            with self.assertRaises(pull.BenchmarkError):
                pull.valid_benchmark_task(broken)

    def test_parse_framehash_chain_ignores_timestamps_and_checks_dts(self):
        with tempfile.TemporaryDirectory() as tmp:
            first, second, joined = Path(tmp) / "1", Path(tmp) / "2", Path(tmp) / "j"
            first.write_text("#format: frame checksums\n0, 0, 0, 1, 10, aa\n1, 0, 0, 1, 4, bb\n")
            second.write_text("0, 0, 0, 1, 11, cc\n")
            joined.write_text("0, 0, 0, 1, 10, aa\n1, 0, 0, 1, 4, bb\n0, 5, 5, 1, 11, cc\n")
            digests, counts = {}, {}
            pull.parse_framehash(first, digests, counts)
            pull.parse_framehash(second, digests, counts)
            out_digests, out_counts, violations = pull.parse_framehash(joined, check_timing=True)
            self.assertEqual(counts, out_counts)
            self.assertEqual({k: v.hexdigest() for k, v in digests.items()}, {k: v.hexdigest() for k, v in out_digests.items()})
            self.assertEqual(violations, 0)
            joined.write_text("0, 5, 5, 1, 10, aa\n0, 5, 6, 1, 11, cc\n")
            self.assertEqual(pull.parse_framehash(joined, check_timing=True)[2], 1)

    def fake_tool_archive(self, root, ffmpeg=b"ffmpeg-binary", ffprobe=b"ffprobe-binary"):
        import tarfile
        archive = root / "tools.tar.xz"
        with tarfile.open(archive, "w:xz") as bundle:
            for name, data in (("ffmpeg", ffmpeg), ("ffprobe", ffprobe), ("README", b"x")):
                info = tarfile.TarInfo("ffmpeg-build/bin/%s" % name if name != "README" else "ffmpeg-build/README")
                info.size = len(data)
                bundle.addfile(info, io.BytesIO(data))
        spec = {"url": "https://example.test/tools.tar.xz",
                "archive_sha256": hashlib.sha256(archive.read_bytes()).hexdigest(),
                "ffmpeg_sha256": hashlib.sha256(ffmpeg).hexdigest(),
                "ffprobe_sha256": hashlib.sha256(ffprobe).hexdigest()}
        return archive, spec

    def test_tool_install_verifies_archive_and_binaries_then_caches(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state = root / "state"
            state.mkdir()
            archive, spec = self.fake_tool_archive(root)
            opens = []

            def opener(request, timeout):
                opens.append(request.full_url)
                return open(archive, "rb")
            with mock.patch.dict(pull.BENCHMARK_TOOLS, {"x86_64": spec}, clear=True):
                info = pull.ensure_benchmark_tools(state, "AMD64", time.monotonic() + 60, opener=opener)
                self.assertEqual(info["source"], "downloaded")
                self.assertEqual(Path(info["ffmpeg"]).read_bytes(), b"ffmpeg-binary")
                self.assertTrue(os.access(info["ffprobe"], os.X_OK))
                self.assertEqual(sorted(p.name for p in Path(info["ffmpeg"]).parent.iterdir()), ["ffmpeg", "ffprobe"])
                again = pull.ensure_benchmark_tools(state, "x86_64", time.monotonic() + 60, opener=opener)
                self.assertEqual((again["source"], len(opens)), ("cached", 1))
                with self.assertRaises(pull.BenchmarkUnsupported):
                    pull.ensure_benchmark_tools(state, "aarch64", time.monotonic() + 60, opener=opener)

    def test_tool_install_rejects_tampered_bytes_and_leaves_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state = root / "state"
            state.mkdir()
            archive, spec = self.fake_tool_archive(root)
            opener = lambda request, timeout: open(archive, "rb")
            for field in ("archive_sha256", "ffprobe_sha256"):
                with mock.patch.dict(pull.BENCHMARK_TOOLS, {"x86_64": {**spec, field: "0" * 64}}, clear=True):
                    with self.assertRaises(pull.BenchmarkError):
                        pull.ensure_benchmark_tools(state, "x86_64", time.monotonic() + 60, opener=opener)
                tools = state / "tools" / ("ffmpeg-%s-x86_64" % pull.BENCHMARK_TOOL_VERSION)
                self.assertFalse(any(p.name.startswith(".") for p in tools.iterdir()))
                self.assertFalse((tools / "ffprobe").exists())

    def test_benchmark_once_claims_runs_and_reports(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = self.config(Path(tmp))
            calls = []
            task = {"benchmark_id": 9, "deadline_sec": 60, "clips": []}

            def fake_request(cfg_, method, path, body=None, timeout=None, **kwargs):
                calls.append((method, path, body))
                if path.endswith("/claim"):
                    return {"enabled": True, "retry_after_sec": 1800, "task": task if len(calls) == 1 else None}
                return {"ok": True}
            with mock.patch.object(pull, "request_json", side_effect=fake_request), \
                    mock.patch.object(pull, "run_benchmark", return_value=("ok", "", {"media_seconds": 1})) as run:
                facts = lambda: {"machine": "x86_64"}
                self.assertEqual(pull.benchmark_once(cfg, threading.Event(), facts), 1800)
                self.assertEqual(run.call_count, 1)
                self.assertEqual(calls[1][1], "/account/connections/benchmark/9/result")
                self.assertEqual(calls[1][2]["status"], "ok")
                self.assertEqual(calls[1][2]["host"], {"machine": "x86_64"})
                self.assertFalse(pull.BENCHMARK_ACTIVE.is_set())
                self.assertEqual(pull.benchmark_once(cfg, threading.Event(), facts), 1800)
                self.assertEqual(run.call_count, 1)

    def test_unsupported_arch_reports_without_touching_clips(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = self.config(Path(tmp))
            task = {"benchmark_id": 4, "deadline_sec": 60,
                    "clips": [{"clip_id": 1, "relative_path": "a.mp4", "size_bytes": 1, "sha256": "a" * 64}]}

            def unsupported(state_dir, machine, deadline):
                raise pull.BenchmarkUnsupported("no pinned FFmpeg build for architecture 'aarch64'")
            status, error, result = pull.run_benchmark(cfg, task, threading.Event(), {"machine": "aarch64"}, tool_installer=unsupported)
            self.assertEqual(status, "unsupported_arch")
            self.assertIn("aarch64", error)
            self.assertFalse((cfg.state_dir / pull.BENCHMARK_ROOT).exists())

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "system FFmpeg required")
    def test_benchmark_end_to_end_on_real_clips_is_read_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = self.config(Path(tmp))
            folder = cfg.output_dir / "rec" / "September"
            folder.mkdir(parents=True)
            clips = []
            for index in range(3):
                path = folder / ("clip_%d.mp4" % index)
                subprocess.run([
                    "ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "testsrc=size=160x120:rate=15",
                    "-f", "lavfi", "-i", "sine=frequency=%d:sample_rate=44100" % (300 + 100 * index),
                    "-t", "2", "-c:v", "libx264", "-g", "15", "-pix_fmt", "yuv420p", "-c:a", "aac", "-shortest",
                    "-y", str(path)], check=True)
                data = path.read_bytes()
                clips.append({"clip_id": index + 1, "relative_path": str(path.relative_to(cfg.output_dir)),
                              "size_bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()})
            before = {p: p.stat().st_mtime_ns for p in cfg.output_dir.rglob("*")}
            system_tools = lambda state_dir, machine, deadline: {
                "source": "system", "ffmpeg": shutil.which("ffmpeg"), "ffprobe": shutil.which("ffprobe")}
            task = {"benchmark_id": 12, "deadline_sec": 600, "clips": clips}
            status, error, result = pull.run_benchmark(cfg, task, threading.Event(), {"machine": "x86_64"},
                                                       tool_installer=system_tools)
            self.assertEqual(status, "ok", error)
            stages = result["stages"]
            for name in ("tool_install", "hash_inputs", "probe", "remux", "packet_chain", "seam_decode", "full_decode"):
                self.assertIn(name, stages)
                self.assertGreaterEqual(stages[name]["wall_s"], 0)
            self.assertTrue(stages["remux"]["ok"])
            self.assertTrue(stages["packet_chain"]["match"], stages["packet_chain"])
            self.assertEqual(stages["seam_decode"]["seams"], 2)
            self.assertTrue(stages["full_decode"]["ok"])
            self.assertGreater(stages["full_decode"]["cpu_s"], 0)
            self.assertAlmostEqual(result["media_seconds"], 6, delta=0.5)
            self.assertTrue(result["temp_removed"])
            self.assertEqual(list((cfg.state_dir / pull.BENCHMARK_ROOT).iterdir()), [])
            self.assertEqual({p: p.stat().st_mtime_ns for p in cfg.output_dir.rglob("*")}, before)
            json.dumps(result)

            clips[1] = {**clips[1], "sha256": "b" * 64}
            status, error, _ = pull.run_benchmark(cfg, {**task, "clips": clips}, threading.Event(), {"machine": "x86_64"},
                                                  tool_installer=system_tools)
            self.assertEqual((status, error), ("error", "input sha256 mismatch"))
            self.assertEqual(list((cfg.state_dir / pull.BENCHMARK_ROOT).iterdir()), [])

    def test_deadline_kills_child_and_reports_partial(self):
        stop = threading.Event()
        started = time.monotonic()
        with self.assertRaises(pull.BenchmarkDeadline):
            pull.run_measured(["sleep", "30"], time.monotonic() + 1, stop, niced=False)
        self.assertLess(time.monotonic() - started, 10)
        measured = pull.run_measured(["sh", "-c", "exit 3"], time.monotonic() + 30, stop)
        self.assertEqual(measured["returncode"], 3)
        self.assertGreaterEqual(measured["cpu_s"], 0)


class SpaceAuditTests(unittest.TestCase):
    def setUp(self):
        # Test fixtures are ordinary temporary directories; production requires
        # actual mounts. Individual mount-failure tests override this explicitly.
        patcher = mock.patch.object(pull.os.path, "ismount", return_value=True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_live_progress_avoids_repeated_detailed_aggregation_and_bounds_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            first = cfg.output_dir / "first.mp4"
            first.write_bytes(b"first")
            audit = pull.SpaceAudit(cfg)
            try:
                audit.record("first.mp4", first.stat())
                with mock.patch.object(audit, "summary", wraps=audit.summary) as detailed:
                    initial = audit.progress_summary()
                    self.assertEqual(initial["scan_progress"]["checkpointed_entries"], 1)
                    second = cfg.output_dir / "second.mp4"
                    second.write_bytes(b"second")
                    audit.record("second.mp4", second.stat())
                    queries = []
                    audit.db.set_trace_callback(queries.append)
                    current = audit.progress_summary()
                    audit.db.set_trace_callback(None)
                    self.assertEqual(current["scan_progress"]["checkpointed_entries"], 2)
                    self.assertEqual(sum(c["entries"] for c in current["categories"]), 1)
                    self.assertEqual(detailed.call_count, 1)
                    self.assertFalse(any("FROM entries" in q for q in queries))
                    audit.record("lost", error="stat OSError errno=5")
                    self.assertEqual(audit.progress_summary()["errors_or_exclusions"], 1)
                    audit.clear_partial_directory("")
                    current = audit.progress_summary()
                    self.assertEqual(current["scan_progress"]["checkpointed_entries"], 0)
                    self.assertEqual(current["errors_or_exclusions"], 1)
                    self.assertTrue(current["scan_progress"]["errors_or_exclusions_is_upper_bound"])
                self.assertEqual(audit.summary()["errors_or_exclusions"], 0)
                self.assertEqual(first.read_bytes(), b"first")
                self.assertEqual(second.read_bytes(), b"second")
            finally:
                audit.close()

    def test_live_entry_counter_handles_replace_clear_orphans_and_reopen(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            day = cfg.output_dir / "day"
            child = day / "child"
            child.mkdir(parents=True)
            first, second = day / "first.mp4", child / "second.mp4"
            first.write_bytes(b"first")
            second.write_bytes(b"second")
            audit = pull.SpaceAudit(cfg)
            try:
                audit_id = audit.get("audit_id")
                audit.progress_summary()
                audit.record("day", day.stat())
                audit.record("day/first.mp4", first.stat())
                audit.record("day/first.mp4", first.stat(), error="replacement observation")
                audit.record("day/child", child.stat())
                audit.record("day/child/second.mp4", second.stat())
                self.assertEqual(audit.progress_summary()["scan_progress"]["checkpointed_entries"], 4)
                audit.clear_partial_directory("day")
                self.assertEqual(audit.progress_summary()["scan_progress"]["checkpointed_entries"], 2)
                audit.record("day/child", child.stat())
                audit.clear_partial_directory("day/child")
                audit.record("day/child/second.mp4", second.stat())
                audit.clear_partial_directory("")
                current = audit.progress_summary()["scan_progress"]["checkpointed_entries"]
                self.assertEqual(current, 2)
                self.assertEqual(current, audit.db.execute("SELECT count(*) FROM entries").fetchone()[0])
                audit.db.commit()
            finally:
                audit.close()
            audit = pull.SpaceAudit(cfg)
            try:
                self.assertEqual(audit.get("audit_id"), audit_id)
                self.assertEqual(audit.progress_summary()["scan_progress"]["checkpointed_entries"], 2)
                self.assertTrue(audit.scan(threading.Event(), lambda: None))
                self.assertEqual(sum(x["entries"] for x in audit.summary()["categories"]), 4)
                self.assertNotIn("scan_progress", audit.summary())
                self.assertEqual(first.read_bytes(), b"first")
                self.assertEqual(second.read_bytes(), b"second")
            finally:
                audit.close()

    def test_final_freeze_export_and_report_bypass_live_progress_cache(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            first = cfg.output_dir / "first.mp4"
            first.write_bytes(b"first")
            audit = pull.SpaceAudit(cfg)
            try:
                audit.record("first.mp4", first.stat())
                audit.progress_summary()
                second = cfg.output_dir / "second.mp4"
                second.write_bytes(b"second")
                self.assertTrue(audit.scan(threading.Event(), lambda: None))
                frozen = audit.summary()
                self.assertEqual(sum(c["entries"] for c in frozen["categories"]), 2)
                self.assertTrue(frozen["scope_complete_without_errors"])
                self.assertNotIn("scan_progress", frozen)
                self.assertEqual(audit.progress_summary(), frozen)
                self.assertTrue(audit.export(threading.Event()))
                with gzip.open(audit.artifact, "rt") as stream:
                    header = json.loads(next(stream))
                self.assertEqual(header["summary"], frozen)
                with mock.patch.object(pull, "request_json", return_value={}) as request:
                    audit.report("uploading")
                self.assertEqual(request.call_args.kwargs["body"]["summary"], frozen)
                self.assertEqual(first.read_bytes(), b"first")
                self.assertEqual(second.read_bytes(), b"second")
            finally:
                audit.close()

    def test_cached_progress_still_revalidates_mount_scope(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            audit = pull.SpaceAudit(cfg)
            try:
                audit.progress_summary()
                with mock.patch.object(audit, "check_scope", side_effect=RuntimeError("changed mount")):
                    with self.assertRaisesRegex(RuntimeError, "changed mount"):
                        audit.progress_summary()
            finally:
                audit.close()

    def test_audit_epoch_starts_fresh_and_preserves_previous_checkpoint(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            with mock.patch.object(pull, "SPACE_AUDIT_EPOCH", "previous"):
                old = pull.SpaceAudit(cfg)
                old_id, old_path = old.get("audit_id"), old.path
                old.set("state", "complete")
                old.db.commit()
                old.close()
            audit = pull.SpaceAudit(cfg)
            try:
                self.assertNotEqual(audit.get("audit_id"), old_id)
                self.assertNotEqual(audit.path, old_path)
                self.assertEqual(audit.get("state"), "scanning")
                self.assertTrue(old_path.is_file())
            finally:
                audit.close()

    def test_directory_closure_is_exported_without_opening_media(self):
        import gzip
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            day = cfg.output_dir / "stream" / "day"
            day.mkdir(parents=True)
            media = day / "clip.mp4"
            media.write_bytes(b"original")
            audit = pull.SpaceAudit(cfg)
            try:
                with mock.patch.object(Path, "open", side_effect=AssertionError("opened payload")):
                    self.assertTrue(audit.scan(threading.Event(), lambda: None))
                summary = audit.summary()
                self.assertEqual(summary["root_directory_closure"]["status"], "stable")
                self.assertEqual(summary["directory_closure_counts"], {"stable": 3})
                self.assertTrue(audit.export(threading.Event()))
                with gzip.open(audit.artifact, "rt") as stream:
                    rows = [json.loads(line) for line in stream]
                entry = next(row for row in rows[1:] if row["path"] == "stream/day")
                proof = entry["directory_closure"]
                self.assertEqual(proof["status"], "stable")
                self.assertEqual(proof["direct_entries"], 1)
                self.assertRegex(proof["children_sha256"], r"^[a-f0-9]{64}$")
                self.assertEqual(media.read_bytes(), b"original")
            finally:
                audit.close()

    def test_directory_added_child_and_canonical_replacement_are_not_stable(self):
        for replace_path in (False, True):
            with self.subTest(replace_path=replace_path), tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
                cfg.output_dir.mkdir()
                cfg.state_dir.mkdir()
                day = cfg.output_dir / "day"
                day.mkdir()
                (day / "clip.mp4").write_bytes(b"original")
                audit = pull.SpaceAudit(cfg)
                original = audit.finish_directory
                def changed(relative, before, fd, started_at):
                    if relative == "day":
                        if replace_path:
                            day.rename(cfg.output_dir / "moved")
                            day.mkdir()
                        else:
                            (day / "new.mp4").write_bytes(b"new")
                    return original(relative, before, fd, started_at)
                try:
                    with mock.patch.object(audit, "finish_directory", side_effect=changed):
                        self.assertTrue(audit.scan(threading.Event(), lambda: None))
                    row = audit.db.execute("SELECT proof FROM directory_closure WHERE path=?",
                                           (audit.path_key("day"),)).fetchone()
                    self.assertEqual(json.loads(row[0])["status"], "changed")
                finally:
                    audit.close()

    def test_repeated_directory_discards_ghost_metadata_not_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            media = cfg.output_dir / "keep.mp4"
            media.write_bytes(b"original")
            audit = pull.SpaceAudit(cfg)
            try:
                # Simulate an interrupted root scan committed before completion.
                audit.record("ghost.mp4", media.stat())
                audit.record("nested/untouched.mp4", media.stat())
                audit.db.commit()
                self.assertTrue(audit.scan(threading.Event(), lambda: None))
                paths = [json.loads(row[0]) for row in audit.db.execute("SELECT path FROM entries")]
                self.assertNotIn("ghost.mp4", paths)
                self.assertIn("keep.mp4", paths)
                self.assertIn("nested/untouched.mp4", paths)
                self.assertEqual(media.read_bytes(), b"original")
                proof = audit.summary()["root_directory_closure"]
                self.assertEqual(proof["direct_entries"], 1)
            finally:
                audit.close()

    def test_failed_repeated_directory_discards_partial_child_metadata(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            media = cfg.output_dir / "keep.mp4"
            media.write_bytes(b"original")
            audit = pull.SpaceAudit(cfg)
            try:
                audit.record("ghost.mp4", media.stat())
                audit.db.commit()
                with mock.patch.object(audit, "open_directory", side_effect=PermissionError(13, "denied")):
                    self.assertTrue(audit.scan(threading.Event(), lambda: None))
                rows = audit.db.execute("SELECT path,error FROM entries").fetchall()
                self.assertEqual([(json.loads(p), e) for p, e in rows], [(".", "scandir errno=13")])
                self.assertFalse(audit.summary()["scope_complete_without_errors"])
                self.assertIsNone(audit.summary()["root_directory_closure"])
                self.assertEqual(media.read_bytes(), b"original")
            finally:
                audit.close()

    def test_failed_parent_preserves_reachable_queued_child_observations(self):
        import gzip
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            child = cfg.output_dir / "child"
            child.mkdir()
            (child / "clip.mp4").write_bytes(b"original")
            audit = pull.SpaceAudit(cfg)
            finish = audit.finish_directory
            def fail_root(relative, before, fd, started_at):
                if not relative:
                    raise OSError(5, "directory iteration failed")
                return finish(relative, before, fd, started_at)
            try:
                with mock.patch.object(audit, "finish_directory", side_effect=fail_root):
                    self.assertTrue(audit.scan(threading.Event(), lambda: None))
                self.assertFalse(audit.summary()["scope_complete_without_errors"])
                self.assertIsNone(audit.summary()["root_directory_closure"])
                self.assertTrue(audit.export(threading.Event()))
                with gzip.open(audit.artifact, "rt") as stream:
                    rows = [json.loads(line) for line in stream][1:]
                entries = {row["path"]: row for row in rows}
                self.assertEqual(entries["."]["error"], "scandir errno=5")
                self.assertEqual(entries["child"]["directory_closure"]["status"], "stable")
                self.assertIn("child/clip.mp4", entries)
            finally:
                audit.close()

    def test_child_scan_preserves_parent_observation_digest(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            child = cfg.output_dir / "child"
            child.mkdir()
            audit = pull.SpaceAudit(cfg)
            opened, changed = audit.open_directory, [False]
            def change_child(relative):
                if relative == "child" and not changed[0]:
                    info = child.stat()
                    os.utime(child, ns=(info.st_atime_ns, info.st_mtime_ns + 1000000000))
                    changed[0] = True
                return opened(relative)
            try:
                with mock.patch.object(audit, "open_directory", side_effect=change_child):
                    self.assertTrue(audit.scan(threading.Event(), lambda: None))
                root = audit.summary()["root_directory_closure"]
                digest = hashlib.sha256()
                condition, values = audit.direct_children("")
                for row in audit.db.execute(
                        "SELECT path,kind,category,size,allocated,device,inode,links,mtime_ns,ctime_ns,error "
                        "FROM entries WHERE " + condition + " ORDER BY path", values):
                    digest.update(json.dumps(row, ensure_ascii=True, separators=(",", ":")).encode("ascii") + b"\n")
                self.assertEqual(digest.hexdigest(), root["children_sha256"])
                entry_mtime = audit.db.execute("SELECT mtime_ns FROM entries WHERE path=?",
                                               (audit.path_key("child"),)).fetchone()[0]
                self.assertNotEqual(entry_mtime, child.stat().st_mtime_ns)
            finally:
                audit.close()

    def test_stop_before_checkpoint_batch_resumes_without_losing_metadata_or_media(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            for number in range(125):
                (cfg.output_dir / ("%03d.mp4" % number)).write_bytes(b"x")
            audit = pull.SpaceAudit(cfg)
            audit_id = audit.get("audit_id")
            stopped = threading.Event()
            def cancel(_seconds):
                stopped.set()
                return True
            try:
                with mock.patch.object(stopped, "wait", side_effect=cancel):
                    self.assertFalse(audit.scan(stopped, lambda: None))
                self.assertEqual(audit.db.execute("SELECT count(*) FROM entries").fetchone()[0], 100)
                self.assertEqual(audit.db.execute("SELECT done FROM dirs").fetchone()[0], 0)
            finally:
                audit.close()
            audit = pull.SpaceAudit(cfg)
            try:
                self.assertEqual(audit.get("audit_id"), audit_id)
                self.assertEqual(audit.db.execute("SELECT count(*) FROM entries").fetchone()[0], 100)
                self.assertTrue(audit.scan(threading.Event(), lambda: None))
                self.assertEqual(audit.db.execute("SELECT count(*) FROM entries").fetchone()[0], 125)
                self.assertEqual(audit.summary()["root_directory_closure"]["direct_entries"], 125)
                self.assertEqual([p.read_bytes() for p in sorted(cfg.output_dir.iterdir())], [b"x"] * 125)
            finally:
                audit.close()

    def test_checkpoint_is_scoped_to_authenticated_origin(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state",
                                  api_base="https://first.test/api", api_key="test-first")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            audit = pull.SpaceAudit(cfg)
            original_id, original_path = audit.get("audit_id"), audit.path
            audit.set("state", "complete")
            audit.db.commit()
            audit.close()
            for origin, key in (("https://second.test/api", "test-first"),
                                ("https://first.test/api", "test-second")):
                cfg.api_base, cfg.api_key = origin, key
                audit = pull.SpaceAudit(cfg)
                try:
                    self.assertNotEqual(audit.get("audit_id"), original_id)
                    self.assertEqual(audit.get("state"), "scanning")
                    self.assertNotEqual(audit.path, original_path)
                finally:
                    audit.close()
            cfg.api_base, cfg.api_key = "https://first.test/api", "test-first"
            audit = pull.SpaceAudit(cfg)
            try:
                self.assertEqual(audit.get("audit_id"), original_id)
                self.assertEqual(audit.get("state"), "complete")
            finally:
                audit.close()

    def test_crashed_exports_reuse_only_registered_private_temporary(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            (cfg.output_dir / "clip.mp4").write_bytes(b"original media")
            audit = pull.SpaceAudit(cfg)
            audit.scan(threading.Event(), lambda: None)
            artifact = audit.artifact
            audit.close()
            unrelated = cfg.state_dir / (artifact.name + "." + "a" * 32 + ".tmp")
            unrelated.write_bytes(b"unregistered user file")
            script = """
import importlib.util, os, sys, threading
from pathlib import Path
from types import SimpleNamespace
spec = importlib.util.spec_from_file_location('pull', sys.argv[1])
pull = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pull)
pull.os.path.ismount = lambda path: True
audit = pull.SpaceAudit(SimpleNamespace(output_dir=Path(sys.argv[2]), state_dir=Path(sys.argv[3])))
pull.SpaceAudit.hash_report = staticmethod(lambda *args: os._exit(73))
audit.export(threading.Event())
"""
            for _ in range(3):
                child = subprocess.run([os.sys.executable, "-B", "-c", script, str(MODULE_PATH),
                                        str(cfg.output_dir), str(cfg.state_dir)], timeout=20)
                self.assertEqual(child.returncode, 73)
                self.assertEqual(len(list(cfg.state_dir.glob("*.tmp"))), 2)
            audit = pull.SpaceAudit(cfg)
            try:
                pending = json.loads(audit.get("export_temporary"))
                self.assertEqual((cfg.state_dir / pending["name"]).stat().st_size, 0)
                self.assertTrue(audit.export(threading.Event()))
                self.assertIsNone(audit.get("export_temporary"))
                self.assertEqual(set(cfg.state_dir.glob("*.tmp")), {unrelated, audit.artifact})
                self.assertEqual(unrelated.read_bytes(), b"unregistered user file")
                self.assertEqual((cfg.output_dir / "clip.mp4").read_bytes(), b"original media")
            finally:
                audit.close()

    def test_temporary_recovery_preserves_replaced_paths_and_link_targets(self):
        for replacement in ("symlink", "hardlink", "different_inode"):
            with self.subTest(replacement=replacement), tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
                cfg.output_dir.mkdir()
                cfg.state_dir.mkdir()
                media = cfg.output_dir / "victim.mp4"
                media.write_bytes(b"original media")
                audit = pull.SpaceAudit(cfg)
                name = audit.artifact.name + "." + "b" * 32 + ".tmp"
                temporary = cfg.state_dir / name
                temporary.write_bytes(b"owned temporary")
                info = temporary.stat()
                audit.set("export_temporary", json.dumps({"name": name, "device": info.st_dev, "inode": info.st_ino}))
                audit.db.commit()
                # Retain the registered inode, preventing filesystem inode reuse.
                temporary.rename(cfg.state_dir / "retained-owned-inode")
                if replacement == "symlink":
                    temporary.symlink_to(media)
                elif replacement == "hardlink":
                    os.link(media, temporary)
                else:
                    temporary.write_bytes(b"unrelated replacement")
                audit.close()
                with self.assertRaises((OSError, RuntimeError)):
                    pull.SpaceAudit(cfg)
                self.assertTrue(temporary.exists())
                self.assertEqual(media.read_bytes(), b"original media")

    def test_export_preserves_existing_files_and_link_targets(self):
        for link in ("symlink", "hardlink", "regular"):
            with self.subTest(link=link), tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
                cfg.output_dir.mkdir()
                cfg.state_dir.mkdir()
                media = cfg.output_dir / "victim.mp4"
                media.write_bytes(b"ORIGINAL MEDIA PAYLOAD")
                audit = pull.SpaceAudit(cfg)
                try:
                    audit.scan(threading.Event(), lambda: None)
                    if link == "symlink":
                        audit.artifact.symlink_to(media)
                    elif link == "hardlink":
                        os.link(media, audit.artifact)
                    else:
                        audit.artifact.write_bytes(b"UNRELATED FILE")
                    original_path = audit.artifact
                    self.assertTrue(audit.export(threading.Event()))
                    first = audit.artifact.read_bytes()
                    with mock.patch.object(pull.time, "time", return_value=123456):
                        self.assertTrue(audit.export(threading.Event()))
                    self.assertEqual(first, audit.artifact.read_bytes())
                    self.assertEqual(first[4:8], b"\x00" * 4)
                    self.assertFalse(audit.artifact.is_symlink())
                    self.assertEqual(audit.artifact.stat().st_nlink, 1)
                    self.assertNotEqual(audit.artifact, original_path)
                    self.assertEqual(original_path.read_bytes(), b"UNRELATED FILE" if link == "regular" else b"ORIGINAL MEDIA PAYLOAD")
                    self.assertEqual(media.read_bytes(), b"ORIGINAL MEDIA PAYLOAD")
                finally:
                    audit.close()

    def test_temporary_path_swap_cannot_redirect_truncation_or_delete(self):
        for swap_before_open in (False, True):
            with self.subTest(swap_before_open=swap_before_open), tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
                cfg.output_dir.mkdir()
                cfg.state_dir.mkdir()
                audit = pull.SpaceAudit(cfg)
                name, fd = audit.open_export_temporary()
                os.write(fd, b"owned partial report")
                os.close(fd)
                temporary = cfg.state_dir / name
                moved = cfg.state_dir / "retained-owned-inode"
                original_open = os.open
                def swap():
                    temporary.rename(moved)
                    temporary.write_bytes(b"UNRELATED REPLACEMENT")
                def racing_open(path, flags, *args, **kwargs):
                    if path != name:
                        return original_open(path, flags, *args, **kwargs)
                    if swap_before_open:
                        swap()
                    result = original_open(path, flags, *args, **kwargs)
                    if not swap_before_open:
                        swap()
                    return result
                try:
                    with mock.patch.object(pull.os, "open", side_effect=racing_open):
                        if swap_before_open:
                            with self.assertRaises(RuntimeError):
                                audit.open_export_temporary()
                        else:
                            _, recovered = audit.open_export_temporary()
                            os.close(recovered)
                    self.assertEqual(temporary.read_bytes(), b"UNRELATED REPLACEMENT")
                    self.assertEqual(moved.read_bytes(), b"owned partial report" if swap_before_open else b"")
                finally:
                    audit.close()

    def test_corrupt_or_missing_export_is_regenerated_before_upload(self):
        for missing in (False, True):
            with self.subTest(missing=missing), tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
                cfg.output_dir.mkdir()
                cfg.state_dir.mkdir()
                (cfg.output_dir / "clip.mp4").write_bytes(b"unchanged media")
                audit = pull.SpaceAudit(cfg)
                try:
                    audit.scan(threading.Event(), lambda: None)
                    audit.export(threading.Event())
                    expected = audit.artifact.read_bytes()
                    if missing:
                        audit.artifact.unlink()
                    else:
                        audit.artifact.write_bytes(b"power-loss truncation")
                finally:
                    audit.close()
                def request(_cfg, _method, _path, body, timeout):
                    self.assertEqual(body["artifact_sha256"], hashlib.sha256(expected).hexdigest())
                    return {"ok": True, "upload": {}}
                def upload(_audit, _target, source):
                    self.assertEqual(source.read(), expected)
                stop = mock.Mock()
                stop.wait.return_value = False
                stop.is_set.return_value = False
                with mock.patch.object(pull, "request_json", side_effect=request) as api, mock.patch.object(pull.SpaceAudit, "upload", autospec=True, side_effect=upload) as put:
                    pull.space_audit_loop(cfg, stop, threading.Event())
                    self.assertEqual([c.kwargs["body"]["state"] for c in api.call_args_list], ["uploading", "complete"])
                    self.assertEqual(put.call_count, 1)
                audit = pull.SpaceAudit(cfg)
                try:
                    self.assertEqual(audit.get("state"), "complete")
                finally:
                    audit.close()

    def test_upload_uses_verified_descriptor_after_report_path_swap(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            media = cfg.output_dir / "victim.mp4"
            media.write_bytes(b"DO NOT READ OR MODIFY THIS MEDIA")
            audit = pull.SpaceAudit(cfg)
            try:
                audit.scan(threading.Event(), lambda: None)
                audit.export(threading.Event())
                expected = audit.artifact.read_bytes()
                with audit.open_verified_artifact(threading.Event()) as source:
                    audit.artifact.unlink()
                    audit.artifact.symlink_to(media)
                    connection = mock.Mock()
                    connection.getresponse.return_value.status = 200
                    def request(_method, _path, body, headers):
                        self.assertEqual(body.read(), expected)
                    connection.request.side_effect = request
                    with mock.patch.object(pull.http.client, "HTTPSConnection", return_value=connection):
                        audit.upload({"url": "https://fixture.r2.cloudflarestorage.com/report?sig=fixture", "method": "PUT", "size_bytes": len(expected)}, source)
                self.assertEqual(media.read_bytes(), b"DO NOT READ OR MODIFY THIS MEDIA")
            finally:
                audit.close()

    def test_unmounted_and_replaced_roots_cannot_report_complete(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            with mock.patch.object(pull.os.path, "ismount", return_value=False):
                with self.assertRaises(RuntimeError):
                    pull.SpaceAudit(cfg)
            self.assertEqual(list(cfg.state_dir.iterdir()), [])
            audit = pull.SpaceAudit(cfg)
            old_id, old_path = audit.get("audit_id"), audit.path
            try:
                cfg.output_dir.rename(base / "detached")
                cfg.output_dir.mkdir()
                (cfg.output_dir / "missed.mp4").write_bytes(b"new root")
                with self.assertRaises(RuntimeError):
                    audit.scan(threading.Event(), lambda: None)
                self.assertIsNone(audit.get("scan_completed_at"))
                with mock.patch.object(pull, "request_json") as api:
                    with self.assertRaises(RuntimeError):
                        audit.report("complete")
                    api.assert_not_called()
            finally:
                audit.close()
            audit = pull.SpaceAudit(cfg)
            try:
                self.assertNotEqual(audit.get("audit_id"), old_id)
                self.assertNotEqual(audit.path, old_path)
                self.assertTrue(old_path.exists())
                self.assertTrue(audit.scan(threading.Event(), lambda: None))
                self.assertEqual(audit.summary()["categories"][0]["entries"], 1)
            finally:
                audit.close()

    def test_byte_filenames_are_lossless_and_do_not_stall_or_break_json(self):
        import base64
        import gzip
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            files = [cfg.output_dir / "fixture1", cfg.output_dir / "fixture2"]
            for file in files:
                file.write_bytes(b"data")
            names = ["bad-\udcff.mp4", "bad-\\udcff.mp4"]
            entries = [SimpleNamespace(name=name, stat=lambda follow_symlinks, f=file: f.stat()) for name, file in zip(names, files)]
            scan = mock.MagicMock()
            scan.__enter__.return_value = iter(entries)
            audit = pull.SpaceAudit(cfg)
            try:
                with mock.patch.object(pull.os, "scandir", return_value=scan):
                    self.assertTrue(audit.scan(threading.Event(), lambda: None))
                stored = [json.loads(r[0]) for r in audit.db.execute("SELECT path FROM entries")]
                self.assertEqual(set(stored), set(names))
                summary = audit.summary()
                json.dumps(summary, ensure_ascii=False).encode("utf-8")
                self.assertTrue(summary["scope_complete_without_errors"])
                self.assertTrue(audit.export(threading.Event()))
                with gzip.open(audit.artifact, "rt") as stream:
                    report = [json.loads(line) for line in stream][1:]
                encoded = [r for r in report if "path_bytes_b64" in r]
                self.assertEqual(len(encoded), 1)
                self.assertEqual(base64.b64decode(encoded[0]["path_bytes_b64"]), b"bad-\xff.mp4")
                for row in report:
                    json.dumps(row, ensure_ascii=False).encode("utf-8")
            finally:
                audit.close()

    def test_state_reserve_and_database_links_fail_before_writing(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            with mock.patch.object(pull.os, "fstatvfs", return_value=SimpleNamespace(f_bavail=0, f_frsize=4096, f_bsize=4096)):
                with self.assertRaises(RuntimeError):
                    pull.SpaceAudit(cfg)
            self.assertEqual(list(cfg.state_dir.iterdir()), [])
            audit = pull.SpaceAudit(cfg)
            path = audit.path
            audit.close()
            path.unlink()
            media = cfg.output_dir / "victim.mp4"
            media.write_bytes(b"media kept")
            path.symlink_to(media)
            replacement = pull.SpaceAudit(cfg)
            self.assertNotEqual(replacement.path, path)
            replacement.close()
            self.assertTrue(path.is_symlink())
            self.assertEqual(media.read_bytes(), b"media kept")

    def test_checkpoint_bypasses_unknown_databases_and_sidecars_intact(self):
        for unknown in ("database", "-journal", "-wal", "-shm"):
            with self.subTest(unknown=unknown), tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
                cfg.output_dir.mkdir()
                cfg.state_dir.mkdir()
                audit = pull.SpaceAudit(cfg)
                original_path, original_id = audit.path, audit.get("audit_id")
                audit.close()
                victim = original_path if unknown == "database" else Path(str(original_path) + unknown)
                if victim.exists():
                    victim.rename(victim.with_name(victim.name + ".retained"))
                if unknown == "database":
                    other = sqlite3.connect(victim)
                    other.execute("CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL)")
                    other.execute("INSERT INTO meta VALUES('state','UNRELATED USER VALUE')")
                    other.commit()
                    other.close()
                else:
                    victim.write_bytes(b"UNRELATED SIDECAR SENTINEL")
                before = victim.read_bytes()
                audit = pull.SpaceAudit(cfg)
                try:
                    self.assertNotEqual(audit.path, original_path)
                    self.assertNotEqual(audit.get("audit_id"), original_id)
                    self.assertEqual(victim.read_bytes(), before)
                finally:
                    audit.close()

    def test_owned_checkpoint_resumes_after_abrupt_transaction_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            audit = pull.SpaceAudit(cfg)
            original_id, original_path = audit.get("audit_id"), audit.path
            audit.close()
            script = """
import importlib.util, os, sys
from pathlib import Path
from types import SimpleNamespace
spec=importlib.util.spec_from_file_location('pull',sys.argv[1])
pull=importlib.util.module_from_spec(spec);spec.loader.exec_module(pull)
pull.os.path.ismount=lambda path: True
a=pull.SpaceAudit(SimpleNamespace(output_dir=Path(sys.argv[2]),state_dir=Path(sys.argv[3])))
a.set('durable_test','committed');a.db.commit()
a.set('durable_test','UNCOMMITTED');os._exit(73)
"""
            child = subprocess.run([os.sys.executable, "-B", "-c", script, str(MODULE_PATH),
                                    str(cfg.output_dir), str(cfg.state_dir)], timeout=20)
            self.assertEqual(child.returncode, 73)
            audit = pull.SpaceAudit(cfg)
            try:
                self.assertEqual(audit.path, original_path)
                self.assertEqual(audit.get("audit_id"), original_id)
                self.assertEqual(audit.get("durable_test"), "committed")
            finally:
                audit.close()

    def test_lost_completion_ack_reconciles_without_reuploading(self):
        fake = mock.Mock()
        fake.get.return_value = "uploading"
        fake.report.side_effect = [RuntimeError("completed row refuses downgrade"), {"ok": True}]
        stop = mock.Mock()
        stop.wait.return_value = False
        stop.is_set.return_value = False
        reported = threading.Event()
        with mock.patch.object(pull, "SpaceAudit", return_value=fake):
            pull.space_audit_loop(SimpleNamespace(), stop, reported)
        self.assertEqual(fake.report.call_args_list, [mock.call("uploading"), mock.call("complete")])
        fake.upload.assert_not_called()
        fake.set.assert_called_once_with("state", "complete")
        fake.close.assert_called_once()
        self.assertTrue(reported.is_set())

    def test_capacity_blocked_update_requires_mount_heartbeat_and_live_audit(self):
        for mounted, heartbeat, reported, capacity in ((False, True, True, True), (True, False, True, True), (True, True, False, True), (True, True, True, False), (True, True, True, True)):
            with self.subTest(mounted=mounted, heartbeat=heartbeat, reported=reported, capacity=capacity):
                event = threading.Event()
                if reported:
                    event.set()
                runtime = SimpleNamespace(is_capacity_blocked=lambda: capacity, heartbeat_succeeded=heartbeat, stable_marked=False)
                with mock.patch.object(pull, "promote_candidate") as promote, mock.patch.object(pull, "mark_runtime") as mark:
                    success = pull.mark_capacity_blocked_audit_healthy(SimpleNamespace(is_candidate=True), runtime, mounted, event)
                    self.assertEqual(success, mounted and heartbeat and reported and capacity)
                    self.assertEqual(runtime.stable_marked, success)
                    self.assertEqual(promote.called, success)
                    self.assertEqual(mark.called, success)
                    if success:
                        self.assertFalse(pull.mark_capacity_blocked_audit_healthy(SimpleNamespace(is_candidate=True), runtime, mounted, event))
                        self.assertEqual(promote.call_count, 1)

    def test_readonly_walk_and_export_include_hidden_joined_and_hardlinks(self):
        import gzip
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            raw = cfg.output_dir / "stream/August/raw.mp4"
            raw.parent.mkdir(parents=True)
            raw.write_bytes(b"rawdata")
            os.link(raw, raw.with_name("hardlink.mp4"))
            joined = cfg.output_dir / "joined/stream/August/stitched.mp4"
            joined.parent.mkdir(parents=True)
            joined.write_bytes(b"joineddata")
            (cfg.output_dir / ".hidden").write_bytes(b"hidden")
            outside = base / "outside.mp4"
            outside.write_bytes(b"must not traverse")
            (cfg.output_dir / "external-link").symlink_to(outside)
            (cfg.output_dir / "linked-directory").symlink_to(base, target_is_directory=True)
            audit = pull.SpaceAudit(cfg)
            try:
                with mock.patch.object(Path, "open", side_effect=AssertionError("scanner opened payload")):
                    self.assertTrue(audit.scan(threading.Event(), lambda: None))
                summary = audit.summary()
                categories = {r["category"]: r for r in summary["categories"]}
                self.assertEqual(categories["unstitched_media"]["logical_bytes"], 14)
                self.assertEqual(categories["stitched_media"]["logical_bytes"], 10)
                self.assertEqual(categories["symlink_not_followed"]["entries"], 2)
                self.assertEqual(summary["unique_inode_logical_bytes"], 23)
                self.assertTrue(summary["scope_complete_without_errors"])
                self.assertTrue(audit.export(threading.Event()))
                with gzip.open(audit.artifact, "rt") as f:
                    report = [json.loads(line) for line in f]
                self.assertEqual(report[0]["summary"], summary)
                paths = {r["path"] for r in report[1:]}
                self.assertIn(".hidden", paths)
                self.assertIn("joined/stream/August/stitched.mp4", paths)
                self.assertFalse(any(p.startswith("linked-directory/") for p in paths))
                with mock.patch.object(pull, "request_json", return_value={"ok": True}) as request:
                    audit.report("complete")
                    first = request.call_args.kwargs["body"]
            finally:
                audit.close()
            audit = pull.SpaceAudit(cfg)
            try:
                with mock.patch.object(pull, "CLIENT_VERSION", "upgraded"), mock.patch.object(pull, "request_json", return_value={"ok": True}) as request:
                    audit.report("complete")
                    self.assertEqual(request.call_args.kwargs["body"], first)
            finally:
                audit.close()
            self.assertEqual(raw.read_bytes(), b"rawdata")
            self.assertEqual(outside.read_bytes(), b"must not traverse")

    def test_resume_and_unreadable_directory_are_explicit(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = SimpleNamespace(output_dir=Path(tmp) / "clips", state_dir=Path(tmp) / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            (cfg.output_dir / "unreadable").mkdir()
            (cfg.output_dir / "clip.mp4").write_bytes(b"x")
            audit = pull.SpaceAudit(cfg)
            stopped = threading.Event()
            stopped.set()
            try:
                self.assertFalse(audit.scan(stopped, lambda: None))
                self.assertFalse(audit.summary()["scan_complete"])
                audit_id = audit.get("audit_id")
            finally:
                audit.close()
            audit = pull.SpaceAudit(cfg)
            original = audit.open_directory
            def deny(relative):
                if relative == "unreadable":
                    raise PermissionError(13, "denied")
                return original(relative)
            try:
                self.assertEqual(audit.get("audit_id"), audit_id)
                with mock.patch.object(audit, "open_directory", side_effect=deny):
                    self.assertTrue(audit.scan(threading.Event(), lambda: None))
                self.assertTrue(audit.summary()["scan_complete"])
                self.assertFalse(audit.summary()["scope_complete_without_errors"])
                self.assertEqual(audit.summary()["errors_or_exclusions"], 1)
            finally:
                audit.close()

    def test_queued_directory_replaced_by_link_is_not_followed(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = SimpleNamespace(output_dir=base / "clips", state_dir=base / "state")
            cfg.output_dir.mkdir()
            cfg.state_dir.mkdir()
            outside = base / "outside"
            outside.mkdir()
            (outside / "secret.mp4").write_bytes(b"private")
            (cfg.output_dir / "swapped").symlink_to(outside, target_is_directory=True)
            audit = pull.SpaceAudit(cfg)
            try:
                with self.assertRaises(OSError):
                    audit.open_directory("swapped")
            finally:
                audit.close()


    def test_selected_verify_matches_missing_and_conflict_without_writes(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.os.path, "ismount", return_value=True):
            root = Path(tmp) / "clips"
            root.mkdir()
            cfg = SimpleNamespace(output_dir=root)
            good = b"selected bytes"
            path = cfg.output_dir / "recordings/good.mp4"
            path.parent.mkdir(parents=True)
            path.write_bytes(good)
            base = {"item_id": 1, "attempt": 1, "kind": "raw", "relative_path": "recordings/good.mp4",
                    "size_bytes": len(good), "sha256": hashlib.sha256(good).hexdigest(), "expires_at": (pull.datetime.datetime.now(pull.datetime.timezone.utc) + pull.datetime.timedelta(minutes=30)).isoformat(), "plan_sha256": "a" * 64}
            result = pull.run_selected_verify_task(cfg, pull.valid_selected_verify_task(base))
            self.assertEqual(result["outcome"], "match")
            self.assertEqual(path.read_bytes(), good)

            missing = dict(base, item_id=2, relative_path="recordings/missing.mp4")
            self.assertEqual(pull.run_selected_verify_task(cfg, pull.valid_selected_verify_task(missing))["outcome"], "missing")

            wrong = dict(base, item_id=3, size_bytes=len(good) + 1)
            result = pull.run_selected_verify_task(cfg, pull.valid_selected_verify_task(wrong))
            self.assertEqual(result["outcome"], "conflict")
            self.assertEqual(path.read_bytes(), good)

    def test_selected_verify_rejects_symlink_and_invalid_manifest_identity(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.os.path, "ismount", return_value=True):
            root = Path(tmp) / "clips"
            root.mkdir()
            cfg = SimpleNamespace(output_dir=root)
            outside = Path(tmp) / "outside.mp4"
            outside.write_bytes(b"outside")
            link = cfg.output_dir / "link.mp4"
            link.symlink_to(outside)
            task = {"item_id": 1, "attempt": 1, "kind": "raw", "relative_path": "link.mp4",
                    "size_bytes": 7, "sha256": hashlib.sha256(b"outside").hexdigest(), "expires_at": (pull.datetime.datetime.now(pull.datetime.timezone.utc) + pull.datetime.timedelta(minutes=30)).isoformat(), "plan_sha256": "a" * 64}
            result = pull.run_selected_verify_task(cfg, pull.valid_selected_verify_task(task))
            self.assertEqual(result["outcome"], "conflict")
            self.assertEqual(outside.read_bytes(), b"outside")
            for key, value in (("kind", "other"), ("plan_sha256", "bad"), ("relative_path", "../outside.mp4")):
                bad = dict(task, **{key: value})
                with self.assertRaises(ValueError):
                    pull.valid_selected_verify_task(bad)


    def test_selected_verify_rejects_parent_directory_replacement_during_hash(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.os.path, "ismount", return_value=True):
            root = Path(tmp) / "clips"
            original = root / "recordings"
            original.mkdir(parents=True)
            (original / "clip.mp4").write_bytes(b"abc")
            replacement = root / "replacement"
            replacement.mkdir()
            (replacement / "clip.mp4").write_bytes(b"xyz")
            task = pull.valid_selected_verify_task({
                "item_id": 1, "attempt": 1, "kind": "raw",
                "relative_path": "recordings/clip.mp4", "size_bytes": 3,
                "sha256": hashlib.sha256(b"abc").hexdigest(), "plan_sha256": "a" * 64,
                "expires_at": (datetime.datetime.now(datetime.timezone.utc)
                               + datetime.timedelta(minutes=5)).isoformat(),
            })
            original_read = os.read
            replaced = False

            def replace_parent_then_read(descriptor, size):
                nonlocal replaced
                if not replaced:
                    replaced = True
                    original.rename(root / "recordings-old")
                    replacement.rename(original)
                return original_read(descriptor, size)

            with mock.patch.object(pull.os, "read", side_effect=replace_parent_then_read):
                result = pull.run_selected_verify_task(SimpleNamespace(output_dir=root), task)
            self.assertTrue(replaced)
            self.assertEqual((original / "clip.mp4").read_bytes(), b"xyz")
            self.assertEqual((root / "recordings-old" / "clip.mp4").read_bytes(), b"abc")
            self.assertEqual(result["outcome"], "unverified")

    def test_selected_verify_once_leases_checks_and_reports(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.os.path, "ismount", return_value=True):
            root = Path(tmp) / "clips"
            root.mkdir()
            cfg = SimpleNamespace(output_dir=root, restore_workers=2)
            body = b"ok"
            (root / "ok.mp4").write_bytes(body)
            calls = []
            lease = {"retry_after_sec": 99, "tasks": [{"item_id": 4, "attempt": 1, "kind": "raw",
                "relative_path": "ok.mp4", "size_bytes": 2, "sha256": hashlib.sha256(body).hexdigest(),
                "expires_at": (pull.datetime.datetime.now(pull.datetime.timezone.utc) + pull.datetime.timedelta(minutes=30)).isoformat(), "plan_sha256": "a" * 64}]}
            def api(_cfg, path, payload, retry_stale=False):
                calls.append((path, payload))
                return lease if path.endswith("/lease") else {"state": "match"}
            with mock.patch.object(pull, "restore_api", side_effect=api):
                self.assertEqual(pull.selected_verify_once(cfg), 99)
            self.assertEqual(calls[1][0], "/account/connections/selected-verify/4/result")
            self.assertEqual(calls[1][1]["outcome"], "match")

    def test_selected_verify_mount_deadline_cancel_and_permission_holds(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "clip.mp4").write_bytes(b"abc")
            cfg = SimpleNamespace(output_dir=root)
            raw = {"item_id": 1, "attempt": 1, "kind": "raw", "relative_path": "clip.mp4",
                   "size_bytes": 3, "sha256": hashlib.sha256(b"abc").hexdigest(),
                   "expires_at": (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=30)).isoformat(),
                   "plan_sha256": "a" * 64}
            task = pull.valid_selected_verify_task(raw)
            with mock.patch.object(pull.os.path, "ismount", return_value=False):
                self.assertEqual(pull.run_selected_verify_task(cfg, task)["outcome"], "unverified")
                missing = dict(task, relative_path=Path("absent.mp4"))
                self.assertEqual(pull.run_selected_verify_task(cfg, missing)["outcome"], "unverified")
            with mock.patch.object(pull.os.path, "ismount", side_effect=[True, False]):
                self.assertEqual(pull.run_selected_verify_task(cfg, task)["outcome"], "unverified")
            with mock.patch.object(pull.os.path, "ismount", return_value=True):
                expired = dict(task, expires_at=datetime.datetime.now(datetime.timezone.utc))
                with self.assertRaises(pull.SelectedVerifyAborted):
                    pull.run_selected_verify_task(cfg, expired)
                stopped = threading.Event(); stopped.set()
                with self.assertRaises(pull.SelectedVerifyAborted):
                    pull.run_selected_verify_task(cfg, task, stopped)
                denied = pull.MediaCertificationError("permission denied")
                denied.__cause__ = PermissionError("denied")
                with mock.patch.object(pull, "confined_regular_file", side_effect=denied):
                    self.assertEqual(pull.run_selected_verify_task(cfg, task)["outcome"], "unverified")
            self.assertEqual((root / "clip.mp4").read_bytes(), b"abc")

    def test_selected_verify_stitched_namespace_and_joined_symlink(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.os.path, "ismount", return_value=True):
            root = Path(tmp) / "root"; root.mkdir()
            cfg = SimpleNamespace(output_dir=root)
            raw = {"item_id": 1, "attempt": 1, "kind": "collated", "relative_path": "joined/f/clip.mp4",
                   "size_bytes": 3, "sha256": hashlib.sha256(b"abc").hexdigest(),
                   "expires_at": (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=30)).isoformat(),
                   "plan_sha256": "a" * 64}
            (root / "joined/f").mkdir(parents=True)
            (root / "joined/f/clip.mp4").write_bytes(b"abc")
            for kind in ("collated", "joined"):
                task = pull.valid_selected_verify_task(dict(raw, kind=kind))
                self.assertEqual(pull.run_selected_verify_task(cfg, task)["outcome"], "match")
            for bad in (dict(raw, kind="raw"), dict(raw, relative_path="raw/clip.mp4"),
                        dict(raw, relative_path="#recycle/c.mp4"), dict(raw, relative_path="/joined/f/c.mp4")):
                with self.assertRaises(ValueError): pull.valid_selected_verify_task(bad)
            (root / "joined").rename(root / "original")
            (root / "joined").symlink_to(root / "original", target_is_directory=True)
            self.assertEqual(pull.run_selected_verify_task(cfg, pull.valid_selected_verify_task(raw))["outcome"], "conflict")

    def test_selected_verify_cancellation_never_reports_filesystem_result(self):
        cfg = SimpleNamespace(output_dir=Path("/unavailable"))
        stopped = threading.Event(); stopped.set()
        task = {"item_id": 1, "attempt": 1, "kind": "raw", "relative_path": "clip.mp4",
                "size_bytes": 3, "sha256": "b" * 64, "plan_sha256": "a" * 64,
                "expires_at": (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=30)).isoformat()}
        with mock.patch.object(pull, "restore_api", return_value={"tasks": [task], "retry_after_sec": 0}) as api:
            self.assertEqual(pull.selected_verify_once(cfg, stopped), pull.RESTORE_ERROR_WAIT_SEC)
            self.assertEqual(api.call_count, 1)
            self.assertTrue(api.call_args[0][1].endswith("/lease"))

    def test_selected_verify_large_file_uses_server_lease_and_io_errors_stay_unverified(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.os.path, "ismount", return_value=True):
            root = Path(tmp); (root / "a.mp4").write_bytes(b"abc")
            raw = {"item_id": 1, "attempt": 1, "kind": "raw", "relative_path": "a.mp4", "size_bytes": 3,
                   "sha256": hashlib.sha256(b"abc").hexdigest(), "plan_sha256": "a" * 64,
                   "expires_at": (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=2)).isoformat()}
            task = pull.valid_selected_verify_task(raw)
            # A file remains eligible beyond the old fixed 20-minute cap.
            with mock.patch.object(pull.time, "monotonic", side_effect=[0, 1300, 1300, 1300, 1300, 1300]):
                self.assertEqual(pull.run_selected_verify_task(SimpleNamespace(output_dir=root), task)["outcome"], "match")
            with mock.patch.object(pull.os, "read", side_effect=OSError("temporary read failure")):
                self.assertEqual(pull.run_selected_verify_task(SimpleNamespace(output_dir=root), task)["outcome"], "unverified")

    def test_selected_verify_changed_bytes_are_unverified_not_a_stable_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.os.path, "ismount", return_value=True):
            root = Path(tmp); path = root / "a.mp4"; path.write_bytes(b"abc")
            task = pull.valid_selected_verify_task({"item_id": 1, "attempt": 1, "kind": "raw", "relative_path": "a.mp4", "size_bytes": 3,
                "sha256": hashlib.sha256(b"abc").hexdigest(), "plan_sha256": "a" * 64,
                "expires_at": (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=30)).isoformat()})
            original_read = os.read; changed = False
            def change_then_read(fd, size):
                nonlocal changed
                if not changed:
                    changed = True; path.write_bytes(b"xyz")
                return original_read(fd, size)
            with mock.patch.object(pull.os, "read", side_effect=change_then_read):
                self.assertEqual(pull.run_selected_verify_task(SimpleNamespace(output_dir=root), task)["outcome"], "unverified")
            self.assertTrue(changed)
            self.assertEqual(pull.run_selected_verify_task(SimpleNamespace(output_dir=root), task)["outcome"], "conflict")
            wrong_size = dict(task, size_bytes=4)
            with mock.patch.object(pull, "selected_verify_root_identity", side_effect=[(1,2),(1,3)]):
                self.assertEqual(pull.run_selected_verify_task(SimpleNamespace(output_dir=root), wrong_size)["outcome"], "unverified")



class OriginalWitnessTests(unittest.TestCase):
    def frames(self, pts=(90000, 93003, 96006), duration=3003, numerator=1, denominator=90000):
        return [{"best_effort_timestamp": p, "duration_timestamp": duration,
                 "time_base_numerator": numerator, "time_base_denominator": denominator} for p in pts]

    def task(self, path, body):
        return pull.valid_selected_verify_task({
            "item_id": 1, "attempt": 1, "kind": "raw", "relative_path": path,
            "size_bytes": len(body), "sha256": hashlib.sha256(body).hexdigest(),
            "plan_sha256": "a" * 64,
            "expires_at": (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=30)).isoformat(),
            "original_witness": {"policy_version": pull.ORIGINAL_WITNESS_POLICY,
                "registered_start_utc": "2026-07-20T12:00:00Z",
                "registered_end_utc": "2026-07-20T12:01:00Z",
                "timezone": "UTC", "local_date": "2026-07-20"},
        })

    def tools(self, *_args):
        return {"ffmpeg": "ffmpeg", "ffprobe": "ffprobe",
                "ffmpeg_sha256": "b" * 64, "ffprobe_sha256": "c" * 64}


    def test_shared_tool_setup_serializes_and_honors_waiting_deadline(self):
        entered, release = threading.Event(), threading.Event()
        results = []
        def install(*_args, **_kwargs):
            entered.set()
            if not release.wait(5):
                raise RuntimeError("test release absent")
            return {"source": "cached"}
        def first():
            results.append(pull.ensure_benchmark_tools("unused", "x86_64", time.monotonic()+5))
        with mock.patch.object(pull, "_ensure_benchmark_tools_locked", side_effect=install) as locked:
            worker = threading.Thread(target=first)
            worker.start()
            try:
                self.assertTrue(entered.wait(2))
                with self.assertRaises(pull.BenchmarkDeadline):
                    pull.ensure_benchmark_tools("unused", "x86_64", time.monotonic()+.02)
                self.assertEqual(locked.call_count, 1)
            finally:
                release.set(); worker.join(timeout=5)
            self.assertFalse(worker.is_alive())
            self.assertEqual(results, [{"source": "cached"}])
            self.assertEqual(pull.ensure_benchmark_tools("unused", "x86_64", time.monotonic()+2), {"source": "cached"})

    def test_shared_tool_setup_cancelled_before_cache_or_download(self):
        stop = threading.Event(); stop.set()
        with mock.patch.object(pull, "_ensure_benchmark_tools_locked") as install:
            with self.assertRaises(pull.BenchmarkDeadline):
                pull.ensure_benchmark_tools("unused", "x86_64", time.monotonic()+2, cancel=stop)
            install.assert_not_called()

    def test_fractional_union_merges_before_inward_rounding_and_caps(self):
        self.assertEqual(pull.original_presentation_intervals(self.frames(), 1000000), [[0, 100100]])
        self.assertEqual(pull.original_presentation_intervals(self.frames(), 100000), [[0, 100000]])
        thirds = self.frames((0, 1), 1, 1, 3)
        self.assertEqual(pull.original_presentation_intervals(thirds, 1000000), [[0, 666666]])

    def test_presentation_gaps_and_duplicate_frames_do_not_inflate_union(self):
        gaps = self.frames((0, 30), 1, 1, 10)
        self.assertEqual(pull.original_presentation_intervals(gaps, 10000000), [[0, 100000], [3000000, 3100000]])
        duplicates = self.frames((0, 0), 1, 1, 10)
        self.assertEqual(pull.original_presentation_intervals(duplicates, 1000000), [[0, 100000]])
        huge = self.frames((9000000000000000000,), 1, 1, 3)
        self.assertEqual(pull.original_presentation_intervals(huge, 1000000), [[0, 333333]])

    def test_unsupported_timing_never_becomes_zero_coverage_proof(self):
        for frames in ([], self.frames((1, 0)), self.frames((0,), 0), self.frames((0,), 1, 1, 0)):
            with self.subTest(frames=frames), self.assertRaises(pull.MediaCertificationError):
                pull.original_presentation_intervals(frames, 1000000)
        bad = self.frames()
        bad[0]["duration_timestamp"] = True
        with self.assertRaises(pull.MediaCertificationError):
            pull.original_presentation_intervals(bad, 1000000)

    def test_original_witness_rejects_cross_date_and_stitched_source(self):
        task = self.task("f.mp4", b"abc")
        raw = dict(task["original_witness"])
        raw.pop("registered_span_us")
        raw["registered_start_utc"] = "2026-07-20T23:59:30Z"
        raw["registered_end_utc"] = "2026-07-21T00:00:30Z"
        with self.assertRaises(ValueError):
            pull.valid_original_witness_context(raw)
        raw.update(timezone="Asia/Tokyo", local_date="2026-07-21")
        self.assertEqual(pull.valid_original_witness_context(raw)["registered_span_us"], 60000000)
        wrong = dict(task, kind="collated", relative_path="joined/f.mp4")
        wrong["original_witness"] = raw
        with self.assertRaises(ValueError):
            pull.valid_selected_verify_task(wrong)

    def test_original_proof_retains_one_descriptor_and_never_writes_media(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.os.path, "ismount", return_value=True):
            root = Path(tmp); path = root / "f.mp4"; body = b"original"
            path.write_bytes(body); before = path.stat()
            task = self.task("f.mp4", body)
            def decode(tool_path, _binary, cancel, pass_fds=(), threads=None):
                self.assertEqual(threads, 1)
                self.assertEqual(str(tool_path), "/proc/self/fd/%d" % pass_fds[0])
                self.assertEqual(os.pread(pass_fds[0], len(body), 0), body)
                self.assertFalse(cancel.is_set())
                self.assertFalse(cancel.wait(0))
            with mock.patch.object(pull, "strict_decode_media_cancellable", side_effect=decode), mock.patch.object(
                pull, "recompute_timestamp_contract", return_value=({}, {"_video_frames": self.frames()})
            ):
                result = pull.run_selected_verify_task(SimpleNamespace(output_dir=root, state_dir=root), task, tool_installer=self.tools)
            self.assertEqual(result["outcome"], "match")
            proof = result["original_witness"]
            self.assertEqual(proof["status"], "verified")
            self.assertEqual(proof["intervals_us"], [[0, 100100]])
            self.assertNotIn("timestamp_contract", proof)
            self.assertEqual(path.read_bytes(), body)
            self.assertEqual(path.stat().st_mtime_ns, before.st_mtime_ns)
            self.assertEqual(list(root.iterdir()), [path])

    def test_decode_failure_is_unverified_not_a_zero_usable_claim(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.os.path, "ismount", return_value=True):
            root = Path(tmp); (root / "f.mp4").write_bytes(b"abc")
            with mock.patch.object(pull, "strict_decode_media_cancellable", side_effect=pull.MediaCertificationError("decode failed")):
                result = pull.run_selected_verify_task(SimpleNamespace(output_dir=root, state_dir=root), self.task("f.mp4", b"abc"), tool_installer=self.tools)
            self.assertEqual(result["outcome"], "match")
            self.assertEqual(result["original_witness"]["status"], "unverified")
            self.assertEqual(result["original_witness"]["intervals_us"], [])

    def test_source_replacement_after_decode_cannot_produce_a_witness(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.os.path, "ismount", return_value=True):
            root = Path(tmp); path = root / "f.mp4"; path.write_bytes(b"abc")
            def replace_source(*_args, **_kwargs):
                replacement = root / "replacement.mp4"; replacement.write_bytes(b"abc"); os.replace(replacement, path)
            with mock.patch.object(pull, "strict_decode_media_cancellable", side_effect=replace_source):
                result = pull.run_selected_verify_task(SimpleNamespace(output_dir=root, state_dir=root), self.task("f.mp4", b"abc"), tool_installer=self.tools)
            self.assertEqual(result["outcome"], "unverified")
            self.assertNotIn("original_witness", result)

    def test_cancelled_decode_leaves_no_authoritative_result(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.os.path, "ismount", return_value=True):
            root = Path(tmp); (root / "f.mp4").write_bytes(b"abc")
            with mock.patch.object(pull, "strict_decode_media_cancellable", side_effect=pull.SelectedVerifyAborted("cancelled")):
                with self.assertRaises(pull.SelectedVerifyAborted):
                    pull.run_selected_verify_task(SimpleNamespace(output_dir=root, state_dir=root), self.task("f.mp4", b"abc"), tool_installer=self.tools)

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe") and Path("/proc/self/fd").exists(), "Linux FFmpeg fixture")
    def test_real_mp4_original_is_decoded_without_a_native_ingest_contract(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pull.os.path, "ismount", return_value=True):
            root = Path(tmp); path = root / "f.mp4"
            made = subprocess.run([shutil.which("ffmpeg"), "-v", "error", "-f", "lavfi", "-i",
                "color=c=blue:s=64x64:r=5:d=1", "-c:v", "libx264", "-threads", "1", "-an", str(path)],
                capture_output=True, timeout=30)
            self.assertEqual(made.returncode, 0, made.stderr)
            body = path.read_bytes()
            def tools(*_args):
                return {"ffmpeg": shutil.which("ffmpeg"), "ffprobe": shutil.which("ffprobe"),
                    "ffmpeg_sha256": "b"*64, "ffprobe_sha256": "c"*64}
            result = pull.run_selected_verify_task(SimpleNamespace(output_dir=root, state_dir=root), self.task("f.mp4", body), tool_installer=tools)
            self.assertEqual(result["outcome"], "match")
            proof = result["original_witness"]
            self.assertEqual(proof["status"], "verified", proof)
            self.assertTrue(proof["strict_full_decode"])
            self.assertGreater(sum(b-a for a,b in proof["intervals_us"]), 0)
            self.assertLessEqual(sum(b-a for a,b in proof["intervals_us"]), 1000000)




class R2RetireCopyTests(unittest.TestCase):
    def setUp(self):
        mount = mock.patch.object(pull.os.path, "ismount", return_value=True)
        mount.start()
        self.addCleanup(mount.stop)

    def fixture(self, root):
        cfg = NASPullTests().config(root)
        cfg.validate = lambda: None
        body = b"exact media copy"
        sha = hashlib.sha256(body).hexdigest()
        item = {"kind": "raw", "source_id": 901, "recording_id": 2, "stream_id": 3,
                "bucket": "bucket", "object_key": "managed/acct-47/a.mp4", "relative_path": "p/a.mp4",
                "size_bytes": len(body), "sha256": sha, "choice": "none", "reason": "copy_to_nas"}
        header = {"phase": "copy", "nas_backed": True, "connection_id": 13, "bucket": "bucket",
                  "policy_sha256": pull.R2_RETIRE_COPY_POLICY, "items": 1, "bytes": len(body)}
        raw = (json.dumps({"header": header}) + "\n" + json.dumps(item) + "\n").encode()
        manifest = root / "copy.jsonl"
        manifest.write_bytes(raw)
        clip = {"clip_id": 901, "recording_id": 2, "size_bytes": len(body), "sha256": sha,
                "relative_path": "p/a.mp4", "clip_start_at": "2026-09-12T00:00:00+09:00",
                "clip_end_at": "2026-09-12T00:01:00+09:00"}
        return cfg, body, manifest, hashlib.sha256(raw).hexdigest(), clip

    def test_atomic_sidecar_inventory_and_no_release(self):
        with tempfile.TemporaryDirectory() as temp:
            cfg, body, manifest, digest, clip = self.fixture(Path(temp))
            response = {"policy_sha256": pull.R2_RETIRE_COPY_POLICY, "clip": clip,
                        "url": "https://r2.test/exact", "headers": {"If-Match": ['"etag"']}}
            def prepare(_cfg, method, path, **kwargs):
                self.assertEqual((method, path), ("POST", "/account/connections/redownload"))
                return dict(response)
            def download(_url, out, size, sha, headers):
                self.assertEqual(headers, {"If-Match": '"etag"'})
                out.write(body)
            with mock.patch.object(pull, "request_json", side_effect=prepare), mock.patch.object(
                    pull, "download_verified", side_effect=download), mock.patch.object(pull.Inventory, "sync_clip_ids") as sync:
                result = pull.copy_r2_manifest(cfg, str(manifest), digest, 100)
            self.assertEqual(result["copied_or_verified_bytes"], len(body))
            self.assertEqual((cfg.output_dir / "p/a.mp4").read_bytes(), body)
            sidecar = cfg.output_dir / "p/a.mp4.stoarama.json"
            self.assertEqual(json.loads(sidecar.read_bytes()), pull.stitch_provenance(clip))
            with contextlib.closing(sqlite3.connect(cfg.inventory_file)) as db:
                row = db.execute("SELECT state,sha256,size_bytes,sidecar_sha256,sidecar_size_bytes,dirty FROM files WHERE clip_id=901").fetchone()
            self.assertEqual(row[:3], ("present", clip["sha256"], len(body)))
            self.assertEqual(row[3:5], (hashlib.sha256(sidecar.read_bytes()).hexdigest(), sidecar.stat().st_size))
            sync.assert_called_once_with(cfg, [901])

    def test_digest_policy_and_existing_conflict_fail_closed(self):
        with tempfile.TemporaryDirectory() as temp:
            cfg, body, manifest, digest, clip = self.fixture(Path(temp))
            with self.assertRaises(ValueError):
                pull.read_r2_copy_manifest(manifest, "0" * 64)
            original = manifest.read_bytes()
            changed = original.replace(pull.R2_RETIRE_COPY_POLICY.encode(), b"0" * 64)
            manifest.write_bytes(changed)
            with self.assertRaises(ValueError):
                pull.read_r2_copy_manifest(manifest, hashlib.sha256(changed).hexdigest())
            manifest.write_bytes(original)
            target = cfg.output_dir / "p/a.mp4"
            target.parent.mkdir()
            target.write_bytes(b"source data must survive")
            response = {"policy_sha256": pull.R2_RETIRE_COPY_POLICY, "clip": clip,
                        "url": "https://r2.test/exact", "headers": {"If-Match": ['"etag"']}}
            with mock.patch.object(pull, "request_json", return_value=response), self.assertRaises(pull.ExistingFileMismatch):
                pull.copy_r2_manifest(cfg, str(manifest), digest, 100)
            self.assertEqual(target.read_bytes(), b"source data must survive")
            self.assertFalse(pull.stitch_sidecar_path(target).exists())

    def test_existing_sidecar_conflict_is_preserved(self):
        with tempfile.TemporaryDirectory() as temp:
            cfg, body, manifest, digest, clip = self.fixture(Path(temp))
            target = cfg.output_dir / "p/a.mp4"
            target.parent.mkdir()
            target.write_bytes(body)
            sidecar = pull.stitch_sidecar_path(target)
            source = b'{"clip_id":123,"source_note":"preserve"}'
            sidecar.write_bytes(source)
            response = {"policy_sha256": pull.R2_RETIRE_COPY_POLICY, "clip": clip,
                        "url": "https://r2.test/exact", "headers": {"If-Match": ['"etag"']}}
            with mock.patch.object(pull, "request_json", return_value=response), self.assertRaises(RuntimeError):
                pull.copy_r2_manifest(cfg, str(manifest), digest, 100)
            self.assertEqual(sidecar.read_bytes(), source)
            self.assertEqual(target.read_bytes(), body)

    def test_running_client_and_capacity_reserve_block_copy(self):
        with tempfile.TemporaryDirectory() as temp:
            cfg, body, manifest, digest, clip = self.fixture(Path(temp))
            with pull.acquire_lock(cfg), self.assertRaises(RuntimeError):
                pull.copy_r2_manifest(cfg, str(manifest), digest, 100)
            response = {"policy_sha256": pull.R2_RETIRE_COPY_POLICY, "clip": clip,
                        "url": "https://r2.test/exact", "headers": {"If-Match": ['"etag"']}}
            with mock.patch.object(pull, "request_json", return_value=response), mock.patch.object(
                    pull, "storage_status", return_value={"available": True, "free_bytes": 0}), self.assertRaises(RuntimeError):
                pull.copy_r2_manifest(cfg, str(manifest), digest, 100)
            self.assertFalse((cfg.output_dir / "p/a.mp4").exists())


    def test_policy_change_after_copy_never_reports_present_inventory(self):
        with tempfile.TemporaryDirectory() as temp:
            cfg, body, manifest, digest, clip = self.fixture(Path(temp))
            good = {"policy_sha256": pull.R2_RETIRE_COPY_POLICY, "clip": clip,
                    "url": "https://r2.test/exact", "headers": {"If-Match": ['"etag"']}}
            bad = dict(good, policy_sha256="0" * 64)
            with mock.patch.object(pull, "request_json", side_effect=[dict(good), dict(good), bad]), mock.patch.object(
                    pull, "download_verified", side_effect=lambda _url, out, *_args: out.write(body)), mock.patch.object(
                    pull.Inventory, "sync_clip_ids") as sync, self.assertRaises(RuntimeError):
                pull.copy_r2_manifest(cfg, str(manifest), digest, 100)
            sync.assert_not_called()
            self.assertEqual((cfg.output_dir / "p/a.mp4").read_bytes(), body)
            with contextlib.closing(sqlite3.connect(cfg.inventory_file)) as db:
                self.assertEqual(db.execute("SELECT count(*) FROM files").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
