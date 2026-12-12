import pathlib
import sqlite3
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import stoarama_pull as pull


class DirtyIndexTests(unittest.TestCase):
    def _inventory(self, root):
        cfg = SimpleNamespace(
            output_dir=root / "clips",
            state_dir=root / "state",
            inventory_file=root / "state" / "inventory.sqlite3",
        )
        cfg.output_dir.mkdir(parents=True, exist_ok=True)
        cfg.state_dir.mkdir(parents=True, exist_ok=True)
        return pull.Inventory(cfg)

    def _plan_text(self, db, sql, params=()):
        rows = db.execute("EXPLAIN QUERY PLAN " + sql, params).fetchall()
        return "\n".join(str(r[-1]) for r in rows)

    def test_dirty_index_version_membership(self):
        self.assertEqual(pull.DIRTY_INDEX_CLIENT_VERSION, "r2-copy-v8-dirty-index")
        for versions in (
            pull.SERVE_CHECK_ACCOUNTED_VERSIONS,
            pull.DAY_ACCOUNTED_VERSIONS,
            pull.DAY_RECEIPT_RECOVERY_VERSIONS,
            pull.NAS_SERVED_COPY_VERSIONS,
            pull.NAS_SWAP_DAY_VERSIONS,
            pull.NAS_LIVE_WINDOW_DAY_VERSIONS,
            pull.FAST_COPY_VERSIONS,
            pull.NAS_DELIVERY_COPY_VERSIONS,
            pull.LOW_MEMORY_CLEANUP_VERSIONS,
        ):
            self.assertIn(pull.DIRTY_INDEX_CLIENT_VERSION, versions)

        item = dict(
            kind="served",
            relative_path="joined/b/file.mp4",
            source_id=7,
            size_bytes=10,
            sha256="a" * 64,
            object_key="joined/b/objects/" + "a" * 64 + ".mp4",
        )
        task = dict(id=9, item=item, policy_sha256=pull.R2_RETIRE_COPY_POLICY)
        with mock.patch.object(pull, "CLIENT_VERSION", pull.DIRTY_INDEX_CLIENT_VERSION):
            self.assertEqual(
                pull.r2_fast_copy_recovery_prefix(item, task),
                ".file.mp4.r2-copy-7-recovery-9-",
            )

    def test_sync_dirty_queries_use_partial_dirty_indexes_after_legacy_upgrade(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            inv = self._inventory(root)
            # Simulate a pre-upgrade DB that still has the legacy competing indexes
            # and thousands of stale dirty rows before sparse live/current rows.
            inv.db.execute("CREATE INDEX IF NOT EXISTS files_dirty_clip ON files(dirty, clip_id)")
            inv.db.execute("CREATE INDEX IF NOT EXISTS unmatched_dirty_path ON unmatched_files(dirty, relative_path)")
            inv.db.executemany(
                """INSERT INTO files(
                       clip_id, recording_id, relative_path, size_bytes, sha256,
                       state, seen_generation, client_updated_at, dirty)
                   VALUES (?, 1, ?, 100, ?, 'present', ?, '2026-12-12T00:00:00Z', 1)""",
                [
                    (i, f"stream-1/2026-12-01/{i}.mp4", "a" * 64,
                     "scan-old" if i < 9950 else ("live" if i < 9975 else "scan-cur"))
                    for i in range(1, 10001)
                ],
            )
            inv.db.executemany(
                """INSERT INTO unmatched_files(
                       relative_path, size_bytes, sha256, state,
                       seen_generation, client_updated_at, dirty)
                   VALUES (?, 100, ?, 'present', ?, '2026-12-12T00:00:00Z', 1)""",
                [
                    (f"stream-1/2026-12-01/u{i:05d}.mp4", "b" * 64,
                     "scan-old" if i < 9950 else ("live" if i < 9975 else "scan-cur"))
                    for i in range(1, 10001)
                ],
            )
            inv.db.commit()
            inv.db.close()

            # Re-open to trigger upgrade path.
            inv = self._inventory(root)
            try:
                indexes = {
                    row[0]
                    for row in inv.db.execute(
                        "SELECT name FROM sqlite_master WHERE type='index'"
                    ).fetchall()
                }
                self.assertNotIn("files_dirty_clip", indexes)
                self.assertNotIn("unmatched_dirty_path", indexes)
                self.assertIn("files_dirty_gen_clip", indexes)
                self.assertIn("unmatched_dirty_gen_path", indexes)

                full_files_select = """SELECT clip_id,recording_id,relative_path,size_bytes,sha256,state,
                          verified_at,file_mtime_ns,client_updated_at,file_ctime_ns,file_inode,file_device,
                          sidecar_relative_path,sidecar_size_bytes,sidecar_sha256,seen_generation
                   FROM files WHERE dirty=1 AND {scope} AND clip_id>? AND clip_id<=?
                     AND relative_path<>'joined' AND relative_path NOT GLOB 'joined/*'
                     AND relative_path<>'#recycle' AND relative_path NOT GLOB '#recycle/*'
                   ORDER BY clip_id LIMIT ?"""

                full_unmatched_select = """SELECT relative_path,size_bytes,sha256,state,file_mtime_ns,client_updated_at,
                          file_ctime_ns,file_inode,file_device,seen_generation
                   FROM unmatched_files
                   WHERE dirty=1 AND {scope} AND relative_path>? AND relative_path<=?
                     AND relative_path<>'joined' AND relative_path NOT GLOB 'joined/*'
                     AND relative_path<>'#recycle' AND relative_path NOT GLOB '#recycle/*'
                   ORDER BY relative_path LIMIT ?"""

                for scope, gen in (
                    ("seen_generation=?", "scan-cur"),
                    ("seen_generation IN (?, '')", "live"),
                ):
                    plan_max_clip = self._plan_text(
                        inv.db,
                        f"SELECT max(clip_id) FROM files WHERE dirty=1 AND {scope}",
                        (gen,),
                    )
                    self.assertIn("files_dirty_gen_clip", plan_max_clip)

                    plan_rows = self._plan_text(
                        inv.db,
                        full_files_select.format(scope=scope),
                        (gen, -1, 10000, 500),
                    )
                    self.assertIn("files_dirty_gen_clip", plan_rows)

                    plan_max_unmatched = self._plan_text(
                        inv.db,
                        f"SELECT max(relative_path) FROM unmatched_files WHERE dirty=1 AND {scope}",
                        (gen,),
                    )
                    self.assertIn("unmatched_dirty_gen_path", plan_max_unmatched)

                    plan_unmatched = self._plan_text(
                        inv.db,
                        full_unmatched_select.format(scope=scope),
                        (gen, "", "stream-1/2026-12-01/u10000.mp4", 500),
                    )
                    self.assertIn("unmatched_dirty_gen_path", plan_unmatched)

                plan_excl_files = self._plan_text(
                    inv.db,
                    """SELECT 1 FROM files WHERE dirty=1 AND (
                           relative_path='joined' OR relative_path GLOB 'joined/*'
                           OR relative_path='#recycle' OR relative_path GLOB '#recycle/*')""",
                )
                self.assertIn("files_dirty_excluded", plan_excl_files)

                plan_excl_unmatched = self._plan_text(
                    inv.db,
                    """SELECT 1 FROM unmatched_files WHERE dirty=1 AND (
                           relative_path='joined' OR relative_path GLOB 'joined/*'
                           OR relative_path='#recycle' OR relative_path GLOB '#recycle/*')""",
                )
                self.assertIn("unmatched_dirty_excluded", plan_excl_unmatched)
            finally:
                inv.db.close()


if __name__ == "__main__":
    unittest.main()
