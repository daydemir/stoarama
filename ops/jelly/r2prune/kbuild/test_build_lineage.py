# /usr/bin/python3 -I ops/jelly/r2prune/kbuild/test_build_lineage.py -q
# Offline: the builder's happy path, its refusals, and the exact JSONL r2prune parses.
import importlib.util
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('build_lineage', HERE / 'build_lineage.py')
bl = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bl)

OUT = 'joined/goodplus-generation-1/objects/o.mp4'
SRC_A = 'managed/acct-47/a_folder/a.mp4'
SRC_B = 'managed/acct-47/a_folder/b.mp4'


def tsv(*rows):
    return ''.join('\t'.join(map(str, r)) + '\n' for r in rows)


class Build(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.d = Path(self.tmp.name)
        self.src = self.d / 'lineage.tsv'
        self.dst = self.d / 'lineage.jsonl'
        self.counts = self.d / 'counts.tsv'

    def write(self, body, counts):
        self.src.write_text(body)
        if counts is None:
            n = {}
            for line in body.splitlines():
                cols = line.split('\t')
                if len(cols) == 4:
                    n.setdefault(cols[0], set()).add(cols[2])
            counts = ''.join('%s\t%d\n' % (k, len(v)) for k, v in n.items())
        self.counts.write_text(counts)

    def build(self, body, counts=None):
        self.write(body, counts)
        with redirect_stderr(io.StringIO()):
            bl.main(['build_lineage.py', str(self.src), str(self.counts), str(self.dst)])
        return [json.loads(x) for x in self.dst.read_text().splitlines()]

    def refuse(self, body, want, counts=None):
        self.write(body, counts)
        err = io.StringIO()
        with redirect_stderr(err), self.assertRaises(SystemExit) as cm:
            bl.main(['build_lineage.py', str(self.src), str(self.counts), str(self.dst)])
        code = cm.exception.code
        self.assertNotEqual(code, 0)
        message = code if isinstance(code, str) else ' '.join(str(a) for a in cm.exception.args)
        self.assertIn(want, message)
        self.assertFalse(self.dst.exists(), 'a refused build must write nothing')

    def test_happy_path_sorts_and_groups(self):
        rows = self.build(tsv(
            (OUT, 900, SRC_B, 60),
            (OUT, 900, SRC_A, 40),
            ('joined/other/objects/z.mp4', 500, SRC_A, 40),
        ))
        self.assertEqual([r['key'] for r in rows], [OUT, 'joined/other/objects/z.mp4'])
        self.assertEqual(rows[0], {'key': OUT, 'size': 900,
                                   'sources': [{'key': SRC_A, 'size': 40}, {'key': SRC_B, 'size': 60}]})
        self.assertEqual(rows[1]['size'], 500)

    def test_same_source_twice_at_one_size_is_one_row(self):
        rows = self.build(tsv((OUT, 900, SRC_A, 40), (OUT, 900, SRC_A, 40)))
        self.assertEqual(len(rows[0]['sources']), 1)

    def test_outputs_disagreeing_on_size_refuse(self):
        self.refuse(tsv((OUT, 900, SRC_A, 40), (OUT, 901, SRC_B, 60)), 'disagree on its size')

    def test_source_at_two_sizes_refuses(self):
        self.refuse(tsv((OUT, 900, SRC_A, 40), (OUT, 900, SRC_A, 41)), 'two sizes')

    def test_empty_and_bad_fields_refuse(self):
        for body, want in [
            (tsv((OUT, 900, '', 40)), 'empty output or source key'),
            (tsv((OUT, 900, SRC_A)), 'want 4 tab-separated columns'),
            (tsv((OUT, 0, SRC_A, 40)), 'non-positive size'),
            (tsv((OUT, 900, SRC_A, 0)), 'non-positive size'),
            (tsv((OUT, 'x', SRC_A, 40)), 'not an integer'),
            (tsv((' joined/x', 900, SRC_A, 40)), 'padded'),
            (tsv((OUT, 900, 'joined/raw.mp4', 40)), 'is not a managed/acct-47/ key'),
            ('', 'no rows'),
        ]:
            with self.subTest(want=want, body=body):
                self.refuse(body, want)

    def test_usage_and_missing_input(self):
        with self.assertRaises(SystemExit) as cm:
            bl.main(['build_lineage.py'])
        self.assertIn('usage', str(cm.exception.code))
        with self.assertRaises(SystemExit) as cm:
            bl.main(['build_lineage.py', str(self.d / 'absent.tsv'), str(self.counts), str(self.dst)])
        self.assertIn('absent.tsv', str(cm.exception.code))


    def test_source_count_must_equal_source_clip_ids(self):
        body = tsv((OUT, 900, SRC_A, 40), (OUT, 900, SRC_B, 60))
        self.refuse(body, '2 sources, source_clip_ids has 3', counts=f'{OUT}\t3\n')
        self.refuse(body, 'no source_clip_ids count', counts='')
        self.refuse(body, 'counted but has no source rows', counts=f'{OUT}\t2\njoined/x/objects/y.mp4\t1\n')
        self.refuse(body, 'repeated count', counts=f'{OUT}\t2\n{OUT}\t2\n')


if __name__ == '__main__':
    unittest.main()
