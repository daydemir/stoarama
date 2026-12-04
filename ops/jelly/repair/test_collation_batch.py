import importlib.util
import json
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location("collation_batch", Path(__file__).with_name("collation_batch.py"))
batch = importlib.util.module_from_spec(spec)
spec.loader.exec_module(batch)


def hour(i, n=10_000_000, clip_id=None, key=None):
    return {"hour_id": f"recovery-test__recording-1__date-2026-12-01__hour-{i:02}__generation-2",
            "clips": [{"clip_id": clip_id if clip_id is not None else i, "size_bytes": n,
                       "bucket": "stoarama", "object_key": key or f"raw/{i}.mp4"}]}


def body(*rows):
    return "".join(json.dumps(x) + "\n" for x in rows).encode()


class TestCollationBatch(unittest.TestCase):
    def test_exact_group_and_aggregate_guard(self):
        rows = batch.batch_lines(body(hour(1, 1_000_000_000), hour(2, 500_000_000)))
        self.assertEqual(len(rows), 2)
        self.assertEqual(batch.required_bytes(rows), 7_000_000_000)
        self.assertEqual(list(rows.values())[0][1], 1_000_000_000)

    def test_refuses_unbounded_or_duplicate_source(self):
        for inp in (body(), body(hour(1), hour(2), hour(3), hour(4)), body(hour(1), hour(1)),
                    body(hour(1), hour(2, clip_id=1)), body(hour(1), hour(2, key="raw/1.mp4")),
                    body(hour(1, 2_500_000_001)), body(hour(1, -1))):
            with self.assertRaises(ValueError):
                batch.batch_lines(inp)

    def test_results_must_be_exact_published_set(self):
        work = (hour(1), hour(2))
        rows = batch.batch_lines(body(*work))
        records = [{"hour_id": w["hour_id"], "outcome": "published"} for w in work]
        self.assertEqual(len(batch.published_results(body(*records), rows)), 2)
        for rs in (records[:1], records + records[:1],
                   [records[0], {**records[1], "outcome": "failed"}],
                   [records[0], {**records[1], "outcome": "skipped_existing"}],
                   [records[0], {**records[1], "hour_id": hour(3)["hour_id"]}]):
            with self.assertRaises(ValueError):
                batch.published_results(body(*rs), rows)


if __name__ == "__main__":
    unittest.main()
