import pathlib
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

    def test_sync_dirty_queries_use_partial_dirty_indexes(self):
        with tempfile.TemporaryDirectory() as tmp:
            inv = self._inventory(pathlib.Path(tmp))
            try:
                # Seed clean and dirty rows across multiple generations so
                # SQLite chooses indexes using real table stats.
                inv.db.executemany(
                    """INSERT INTO files(
                           clip_id, recording_id, relative_path, size_bytes, sha256,
                           state, seen_generation, client_updated_at, dirty)
                       VALUES (?, 1, ?, 100, ?, 'present', ?, '2026-12-12T00:00:00Z', ?)""",
                    [
                        (i, f"stream-1/2026-12-01/{i}.mp4", "a" * 64,
                         "scan-old" if i < 900 else "scan-cur", 1 if i >= 950 else 0)
                        for i in range(1, 1001)
                    ],
                )
                inv.db.executemany(
                    """INSERT INTO unmatched_files(
                           relative_path, size_bytes, sha256, state,
                           seen_generation, client_updated_at, dirty)
                       VALUES (?, 100, ?, 'present', ?, '2026-12-12T00:00:00Z', ?)""",
                    [
                        (f"stream-1/2026-12-01/u{i}.mp4", "b" * 64,
                         "scan-old" if i < 90 else "scan-cur", 1 if i >= 95 else 0)
                        for i in range(1, 101)
                    ],
                )
                inv.db.commit()

                plan_max_clip = self._plan_text(
                    inv.db,
                    "SELECT max(clip_id) FROM files WHERE dirty=1 AND seen_generation=?",
                    ("scan-cur",),
                )
                self.assertIn("files_dirty_gen_clip", plan_max_clip)

                plan_rows_scan = self._plan_text(
                    inv.db,
                    """SELECT clip_id FROM files
                       WHERE dirty=1 AND seen_generation=? AND clip_id>? AND clip_id<=?
                         AND relative_path<>'joined' AND relative_path NOT GLOB 'joined/*'
                         AND relative_path<>'#recycle' AND relative_path NOT GLOB '#recycle/*'
                       ORDER BY clip_id LIMIT ?""",
                    ("scan-cur", 0, 1000, 500),
                )
                self.assertIn("files_dirty_gen_clip", plan_rows_scan)

                plan_excl_files = self._plan_text(
                    inv.db,
                    """SELECT 1 FROM files WHERE dirty=1 AND (
                           relative_path='joined' OR relative_path GLOB 'joined/*'
                           OR relative_path='#recycle' OR relative_path GLOB '#recycle/*')""",
                )
                self.assertIn("files_dirty_excluded", plan_excl_files)

                plan_max_unmatched = self._plan_text(
                    inv.db,
                    "SELECT max(relative_path) FROM unmatched_files WHERE dirty=1 AND seen_generation=?",
                    ("scan-cur",),
                )
                self.assertIn("unmatched_dirty_gen_path", plan_max_unmatched)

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
