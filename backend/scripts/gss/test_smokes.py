import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import viewer_smoke as V  # noqa: E402


class PathRuleTests(unittest.TestCase):
    def test_ensure_download_paths_rule(self):
        ok = {'id': 1, 'recording_id': 379, 'path': '379_Europe_Italy_Assisi_X/July/Thursday/379_X_2026_July_W4_Thursday_hour_02.mp4'}
        self.assertIsNone(V.path_problem(379, ok, {}))
        for bad in ('32_Europe_Italy_Assisi/August/03-Monday/x.mp4', '/379_x/a.mp4', '379_x/../a.mp4', '379_x\\a.mp4', '379_x/\x01.mp4'):
            self.assertIsNotNone(V.path_problem(379, dict(ok, path=bad), {}))
        self.assertIsNotNone(V.path_problem(379, dict(ok, recording_id=380), {}))
        self.assertIsNotNone(V.path_problem(379, ok, {'1': 'x'}))


class NameClaimTests(unittest.TestCase):
    """One stream, one name, one output: the gate seeds current path basenames as claims."""

    def stream(self, rows):
        return {'days': [{'date': '2026-07-23', 'hours': [
            ['collated', 3600.0, 3600.0, 0.0, 60, 3600.0, 0, 0.0, 3600.0,
             [[oid, k + 1, 1800.0, k * 1800.0, k * 1800.0 + 1800.0, 1800.0, 60, 0, name, 1, None]
              for k, (oid, name) in enumerate(rows)], [], 3]]}]}

    def test_one_name_two_outputs_fails(self):
        p = V.name_problems(335, self.stream([(148067, 'a.mp4'), (148068, 'a.mp4')]), {})
        self.assertTrue(any('2 outputs' in x for x in p))

    def test_current_path_names_are_claims_without_a_row(self):
        s = self.stream([(148067, 'assembly.mp4'), (148068, 'b.mp4')])
        self.assertEqual(V.name_problems(335, s, {'148068': 'D/b.mp4'}), [])
        self.assertTrue(V.name_problems(335, s, {'148068': 'D/b.mp4', 'sha256:9f24': 'D/assembly.mp4'}))

    def test_a_stale_raw_field_still_claims(self):
        """The raw cached field is a claim even when the page uses the manifest instead."""
        s = self.stream([(148067, 'old_assembly.mp4'), (148068, 'b.mp4')])
        raw = {'148068': 'D/b.mp4', 'sha256:aaaa': 'D/old_assembly.mp4'}
        manifest = {'148068': 'D/b.mp4'}
        self.assertTrue(V.name_problems(335, s, manifest, raw, manifest))
        # One id repeating its own name is not a collision.
        self.assertEqual(V.name_problems(335, s, manifest, {'148068': 'D/b.mp4'}, manifest), [])

    def test_nfc_case_fold_is_the_identity(self):
        p = V.name_problems(335, self.stream([(148067, 'Polonii.MP4'), (148068, 'polonii.mp4')]), {})
        self.assertTrue(p)
        self.assertEqual(V.name_problems(335, self.stream([(148067, 'Valašské.mp4')]), {}), [])

    def test_a_name_shared_across_streams_is_fine(self):
        s = self.stream([(148067, 'same.mp4')])
        self.assertEqual(V.name_problems(335, s, {}), [])
        self.assertEqual(V.name_problems(336, self.stream([(148069, 'same.mp4')]), {}), [])

    def test_unusable_names_fail(self):
        for name in ('', '..', 'a/b.mp4', 'a\\b.mp4', 'a\x01.mp4'):
            self.assertTrue(V.name_problems(335, self.stream([(148067, name)]), {}), name)
        # NFC is the collision identity, not a separate rejection.
        self.assertEqual(V.name_problems(335, self.stream([(148067, 'cafe\u0301.mp4')]), {}), [])


if __name__ == '__main__':
    unittest.main()
