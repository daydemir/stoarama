import dataclasses
import datetime
import gzip
import hashlib
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import best14_ledger as L  # noqa: E402
import delivery_naming as N  # noqa: E402
import build_generation as b  # noqa: E402

BACKEND = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
PARENT_GEN = 'c4049f6dc0f940be8b7eb8b9bef6f42f'
GEN = 'aa' * 16
NOW = '2026-11-25T08:28:20.642065Z'
DAYS = tuple(f'2026-07-{d:02d}' for d in range(10, 24))  # a 14-day window
OUTPUTS = 4 * len(DAYS) - 1  # two originals x two hours a day, two replaced by one assembly
RIDS = list(range(301, 350))  # 49 recordings, the validator's minimum


def assembly_id(rid):
    return 'sha256:' + hashlib.sha256(str(rid).encode()).hexdigest()


def hold_kind(path):
    return path.split('/')[2].split('?')[0] if path.count('/') > 1 else path.strip('/')


class Fixture:
    """A small, internally consistent parent generation: 49 recordings, 14 days x 2 hours,
    two originals per hour, and one assembly replacing the first hour's originals."""

    def __init__(self, root):
        self.root = root
        self.assets_dir = os.path.join(root, 'assets')
        assets, files, objects = {}, {}, {}
        md_streams, readiness, counts, cat_streams, repairs = [], {}, {}, [], []
        for rid in RIDS:
            outputs, days, ranges, paths = [], [], {}, {}
            for d, date in enumerate(DAYS):
                hours = []
                for h in range(2):
                    t0 = 1784786400.0 + (d * 2 + h) * 3600
                    parts = []
                    for k in range(2):
                        oid = rid * 1000 + d * 4 + h * 2 + k
                        dur = 1800.0 if k == 0 else 1700.0
                        parts.append([oid, k + 1, dur, k * 1800.0, k * 1800.0 + dur, dur, dur, 0, f'{oid}.mp4', 1, None])
                        ranges[str(oid)] = {'ranges': [[t0 + k * 1800.0, t0 + k * 1800.0 + dur]]}
                    hours.append(['collated', 3600.0, 3500.0, 0.0, 60, 3500.0, 0, t0, t0 + 3600, parts, [], 1])
                    for p in parts:
                        if not (d == 0 and h == 0):
                            outputs.append(self.output(rid, p[0], date))
                days.append({'date': date, 'grade': 'A', 'captured_scheduled_seconds': 7000.0, 'hours': hours})
            inputs = [rid * 1000, rid * 1000 + 1]
            asm = dict(self.output(rid, assembly_id(rid), DAYS[0]), replacement_inputs=inputs)
            outputs.insert(0, asm)
            repairs.append({'sha256': asm['sha256'], 'recording_id': rid, 'local_date': DAYS[0], 'seconds': 3500.0,
                            'input_ids': inputs, 'production_version': 85})
            for o in outputs:
                files[str(o['id'])] = {'etag': '"e"', 'key': f'joined/g/objects/{o["sha256"]}.mp4', 'path': o['path'],
                                       'recording_id': rid, 'sha256': o['sha256'], 'size_bytes': o['size_bytes'], 'verified': True}
                paths[str(o['id'])] = o['path']
            man = {'schema': 2, 'recording_id': rid, 'original_count': OUTPUTS + 1, 'replaced_original_count': 2,
                   'replacement_count': 1, 'outputs': outputs}
            stream = {'id': rid, 'days': days, 'current_download_generation': PARENT_GEN, 'current_download_paths': paths}
            rng = {'id': rid, 'by_output_id': ranges}
            objects[f'/public/manifests/{rid}.json'] = man
            objects[f'/api/coverage-delivery/manifest?stream={rid}&scope=available'] = man
            objects[f'/public/streams/{rid}.json'] = stream
            objects[f'/public/streams/{rid}.json.gz'] = stream
            objects[f'/public/ranges/{rid}.json'] = rng
            objects[f'/public/ranges/{rid}.json.gz'] = rng
            hours = 2 * len(DAYS)
            md_streams.append({'id': rid, 'timezone': 'Europe/Warsaw', 'source_hours': float(hours), 'excluded_hours': 0.0,
                               'captured_scheduled_seconds': hours * 3600.0, 'registered_hours': hours, 'missing_registration_hours': 0,
                               'state_counts': {'nas_parts': 0, 'registered': hours, 'parts': 2 * hours, 'multi': hours, 'collated': hours},
                               'largest_gap_seconds': 100.0, 'current_download_generation': PARENT_GEN, 'sha256': ''})
            readiness[str(rid)] = {'recording_id': rid, 'scheduled_slots': hours, 'manifest_present_slots': hours,
                                   'captured_scheduled_seconds': hours * 3600.0, 'length_thresholds': {},
                                   'captured_without_registered_output_union_seconds': 0.0,
                                   'delivery_state': 'all_scheduled_manifests_present'}
            counts[str(rid)] = {'files': OUTPUTS}
            cat_streams.append({'id': rid, 'available_start': DAYS[0],
                                'weekly_exports': {'available': {'weeks': [{'number': 1, 'start': DAYS[0], 'end': DAYS[-1]}]}}})
        summary = {'scheduled_hours': 2 * len(DAYS) * len(RIDS), 'nas_receipted_parts': 0}
        objects['/public/metadata.json'] = {'streams': md_streams, 'summary': dict(summary)}
        objects['/public/readiness.json'] = {'by_recording_id': readiness, 'summary': dict(summary)}
        objects['/public/growth.json'] = {'repairs': repairs, 'current_stream_counts': counts, 'generation': PARENT_GEN,
                                          'production_model_counts': {'85': len(RIDS), 'prior_verified_assemblies': 0},
                                          'published_at': 'p', 'updated_at': 'p', 'current_file_count': len(files)}
        objects['/public/catalog.json'] = {'streams': cat_streams, 'verification': {'available': len(files)}}
        objects['/public/images.json'] = {'images': [f'/public/images/{RIDS[0]}.jpg']}
        bodies = {p: self.encode(p, o) for p, o in objects.items()}
        bodies[f'/public/images/{RIDS[0]}.jpg'] = b'\xff\xd8jpeg'
        bodies['/download-script.py'] = b'print("download")\n'
        self.holds = []
        for p, body in bodies.items():
            sha = hashlib.sha256(body).hexdigest()
            name = 'manifest' if p.startswith('/api/') else p.rsplit('/', 1)[1]
            key = b.ASSET_PREFIX + sha + '/' + name
            local = os.path.join(self.assets_dir, key)
            os.makedirs(os.path.dirname(local), exist_ok=True)
            with open(local, 'wb') as f:
                f.write(body)
            content_type = 'application/gzip' if p.endswith('.gz') else 'image/jpeg' if p.endswith('.jpg') else 'text/x-python' if p.endswith('.py') else 'application/json'
            assets[p] = {'content_type': content_type, 'etag': '"' + hashlib.md5(body).hexdigest() + '"', 'key': key,
                         'sha256': sha, 'size_bytes': len(body), 'verified': True}
            rid = next((r for r in RIDS if f'/{r}.' in p or f'stream={r}&' in p), None)
            self.holds.append({'object_key': key, 'kind': hold_kind(p), 'recording_id': rid, 'relative_path': f'rel/{name}'})
        self.parent = {'account_id': 47, 'assets': assets, 'created_at': 'c', 'files': files, 'generation': 'cb' * 16,
                       'parent_generation': PARENT_GEN, 'public_delivery': True, 'publication_note': 'parent',
                       'recording_ids': RIDS, 'schema_version': 1, 'selection_scope': 'available'}
        self.registry_path = os.path.join(root, 'parent.json.gz')
        with open(self.registry_path, 'wb') as f:
            f.write(gzip.compress(b.dumps(self.parent)))
        self.holds_path = os.path.join(root, 'holds.json')
        with open(self.holds_path, 'w') as f:
            json.dump(self.holds, f)

    @staticmethod
    def output(rid, oid, date):
        sha = oid[7:] if str(oid).startswith('sha256:') else hashlib.sha256(str(oid).encode()).hexdigest()
        return {'id': oid, 'sha256': sha, 'size_bytes': 1000, 'recording_id': rid, 'local_date': date,
                'available': True, 'path': f'{rid}/{date}/{str(oid).replace(":", "_")}.mp4'}

    @staticmethod
    def encode(path, o):
        body = b.dumps(o)
        return gzip.compress(body, mtime=0) if path.endswith('.gz') else body

    def build(self, present, out, best14=None):
        store = b.AssetStore(self.parent, self.assets_dir)
        return b.build(self.parent, store, present, self.holds, GEN, NOW, 'note', out, best14)


class SyntheticBuildTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.fx = Fixture(self.tmp)
        self.store = b.AssetStore(self.fx.parent, self.fx.assets_dir)

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def out(self, name):
        return os.path.join(self.tmp, name)

    def object(self, out, reg, path):
        o = reg['assets'][path]
        local = os.path.join(out, 'objects', o['key'])
        body = Path(local).read_bytes() if os.path.exists(local) else Path(os.path.join(self.fx.assets_dir, o['key'])).read_bytes()
        return json.loads(gzip.decompress(body) if path.endswith('.gz') else body)

    def rewrite(self, path, o):
        """Replace one parent asset body and its registry entry (the fixture's parents are hash-checked)."""
        body = self.fx.encode(path, o)
        name = 'manifest' if path.startswith('/api/') else path.rsplit('/', 1)[1]
        key = b.ASSET_PREFIX + hashlib.sha256(body).hexdigest() + '/' + name
        local = os.path.join(self.fx.assets_dir, key)
        os.makedirs(os.path.dirname(local), exist_ok=True)
        Path(local).write_bytes(body)
        old = self.fx.parent['assets'][path]
        self.fx.parent['assets'][path] = dict(old, key=key, sha256=hashlib.sha256(body).hexdigest(),
                                             size_bytes=len(body), etag='"' + hashlib.md5(body).hexdigest() + '"')
        self.fx.holds.append({'object_key': key, 'kind': hold_kind(path), 'recording_id': old.get('recording_id'),
                              'relative_path': f'rel/{name}'})
        Path(self.fx.registry_path).write_bytes(gzip.compress(b.dumps(self.fx.parent)))

    def test_timeline_names_claim_one_output_each(self):
        """A kept historical row repeating a current file's name takes its own output name; the
        current path bytes and every non-colliding name stay exactly as the parent served them."""
        rid, oid = RIDS[0], RIDS[0] * 1000 + 2
        name, path = 'collision_hour_02.mp4', f'{rid}_Folder/July/Thursday/collision_hour_02.mp4'
        man = self.store.load(f'/public/manifests/{rid}.json')
        for o in man['outputs']:
            if str(o['id']) == str(oid):
                o['path'] = path
        self.rewrite(f'/public/manifests/{rid}.json', man)
        self.rewrite(f'/api/coverage-delivery/manifest?stream={rid}&scope=available', man)
        sp = self.store.load(f'/public/streams/{rid}.json')
        # Hour 0 of day 0 is served by the assembly, so its rows are the historical ones.
        historical, other_oid = sp['days'][0]['hours'][0][9][0][0], sp['days'][0]['hours'][0][9][1][0]
        kept_name = sp['days'][0]['hours'][0][9][1][8]
        sp['days'][0]['hours'][0][9][0][8] = name
        for p in (q for day in sp['days'] for h in day['hours'] for q in h[9]):
            if str(p[0]) == str(oid):
                p[8] = name  # a current row names its own delivered file
        self.rewrite(f'/public/streams/{rid}.json', sp)
        self.store = b.AssetStore(self.fx.parent, self.fx.assets_dir)
        present = b.select_files(self.fx.parent, list(self.fx.parent['files']))
        out, changed = b.rebuild(self.store, self.fx.parent['recording_ids'], present, GEN, NOW)
        self.assertIn(rid, changed)
        new = out[f'/public/streams/{rid}.json']
        rows = {str(p[0]): p[8] for day in new['days'] for h in day['hours'] for p in h[9]}
        self.assertEqual(rows[str(historical)], f'source-{historical}.mp4')
        self.assertEqual(rows[str(oid)], name)
        self.assertEqual(rows[str(other_oid)], kept_name)
        self.assertNotIn(kept_name, (f'source-{historical}.mp4',))
        self.assertEqual(new['current_download_paths'][str(oid)], path)
        self.assertEqual(out[f'/public/streams/{RIDS[1]}.json'], self.store.load(f'/public/streams/{RIDS[1]}.json'))
        # A rebuild of the repaired generation is stable: nothing is renamed twice.
        store = b.OverlayStore(self.store, out)
        again, changed_again = b.rebuild(store, self.fx.parent['recording_ids'], present, GEN, NOW)
        self.assertEqual(again[f'/public/streams/{rid}.json'], new)
        self.assertEqual(changed_again, set())

    def test_a_missing_or_stale_cached_path_map_takes_the_manifest(self):
        """A legacy parent can cache no map (or a stale one) while its manifest assembly is live:
        the manifest is the authority, so the assembly's name is a claim without a timeline row."""
        rid = RIDS[0]
        asm = assembly_id(rid)
        asm_path = N.delivery_path(FX_NAMES, rid, DAYS[0], 1, 1, 1)
        man = self.store.load(f'/public/manifests/{rid}.json')
        for o in man['outputs']:
            if str(o['id']) == asm:
                o['path'] = asm_path
        self.rewrite(f'/public/manifests/{rid}.json', man)
        self.rewrite(f'/api/coverage-delivery/manifest?stream={rid}&scope=available', man)
        sp = self.store.load(f'/public/streams/{rid}.json')
        historical = sp['days'][0]['hours'][0][9][0][0]  # replaced by the assembly: not current
        sp['days'][0]['hours'][0][9][0][8] = asm_path.rsplit('/', 1)[-1]
        sp.pop('current_download_paths')          # the absent legacy cache
        self.rewrite(f'/public/streams/{rid}.json', sp)
        self.store = b.AssetStore(self.fx.parent, self.fx.assets_dir)
        present = b.select_files(self.fx.parent, list(self.fx.parent['files']))
        out, changed = b.rebuild(self.store, self.fx.parent['recording_ids'], present, GEN, NOW)
        self.assertIn(rid, changed)
        new = out[f'/public/streams/{rid}.json']
        rows = {str(p[0]): p[8] for day in new['days'] for h in day['hours'] for p in h[9]}
        self.assertEqual(rows[str(historical)], f'source-{historical}.mp4')
        self.assertEqual(new['current_download_paths'][asm], asm_path)  # rebuilt from the manifest
        self.assertEqual(new['current_download_generation'], GEN)
        # A stale cache naming the assembly's path for an old id is no claim of its own.
        sp['current_download_paths'] = {asm: asm_path, str(historical): 'elsewhere/old.mp4'}
        self.rewrite(f'/public/streams/{rid}.json', sp)
        self.store = b.AssetStore(self.fx.parent, self.fx.assets_dir)
        out2, changed2 = b.rebuild(self.store, self.fx.parent['recording_ids'], present, GEN, NOW)
        self.assertIn(rid, changed2)
        new2 = out2[f'/public/streams/{rid}.json']
        self.assertEqual({str(p[0]): p[8] for day in new2['days'] for h in day['hours'] for p in h[9]}[str(historical)],
                         f'source-{historical}.mp4')
        self.assertEqual(new2['current_download_paths'],
                         {str(o['id']): o['path'] for o in man['outputs'] if o['available']})

    def test_an_unnameable_collision_fails_closed(self):
        rid = RIDS[0]
        sp = self.store.load(f'/public/streams/{rid}.json')
        parts = sp['days'][0]['hours'][0][9]
        later = sp['days'][0]['hours'][1][9][0]
        historical, other = parts[0][0], parts[1][0]
        parts[0][8] = parts[1][8] = 'same.mp4'
        later[8] = f'source-{historical}.mp4'
        self.rewrite(f'/public/streams/{rid}.json', sp)
        self.store = b.AssetStore(self.fx.parent, self.fx.assets_dir)
        present = b.select_files(self.fx.parent, list(self.fx.parent['files']))
        with self.assertRaisesRegex(SystemExit, 'cannot be named'):
            b.rebuild(self.store, self.fx.parent['recording_ids'], present, GEN, NOW)

    def test_a_filename_repair_keeps_availability(self):
        """A real build whose only change is a repaired historical file name stays available: the
        served outputs, their times and their order are untouched."""
        rid, oid = RIDS[0], RIDS[0] * 1000 + 2
        name, path = 'collision_hour_02.mp4', f'{rid}_Folder/July/Thursday/collision_hour_02.mp4'
        man = self.store.load(f'/public/manifests/{rid}.json')
        for o in man['outputs']:
            if str(o['id']) == str(oid):
                o['path'] = path
        self.rewrite(f'/public/manifests/{rid}.json', man)
        self.rewrite(f'/api/coverage-delivery/manifest?stream={rid}&scope=available', man)
        sp = self.store.load(f'/public/streams/{rid}.json')
        historical = sp['days'][0]['hours'][0][9][0][0]
        sp['days'][0]['hours'][0][9][0][8] = name
        for p in (q for day in sp['days'] for h in day['hours'] for q in h[9]):
            if str(p[0]) == str(oid):
                p[8] = name
        self.rewrite(f'/public/streams/{rid}.json', sp)
        self.store = b.AssetStore(self.fx.parent, self.fx.assets_dir)
        best14 = {r: {(d, 'R') for d in DAYS} for r in RIDS}
        present = b.select_files(self.fx.parent, list(self.fx.parent['files']))
        out = self.out('collision')
        summary = self.fx.build(present, out, best14)
        self.assertEqual(summary['availability'], {'available': len(RIDS), 'partial': 0})
        reg = b.read_registry(os.path.join(out, 'registry.json.gz'))
        new = self.object(out, reg, f'/public/streams/{rid}.json')
        self.assertEqual({str(p[0]): p[8] for day in new['days'] for h in day['hours'] for p in h[9]}[str(historical)],
                         f'source-{historical}.mp4')
        self.assertEqual(new['current_download_paths'][str(oid)], path)
        md = {s['id']: s for s in self.object(out, reg, '/public/metadata.json')['streams']}
        self.assertEqual(md[rid]['availability'], 'available')
        go_validate(self, os.path.join(out, 'registry.json.gz'))
        # Any change to a served output other than part[8] still makes the stream partial.
        for field, value in ((2, 1799.0), (3, 13.0), (9, 0), (10, 0)):
            out, _ = b.rebuild(self.store, self.fx.parent['recording_ids'], present, GEN, NOW)
            out[f'/public/streams/{rid}.json']['days'][1]['hours'][0][9][0][field] = value
            result = b.annotate_availability(out, self.store, best14)
            self.assertEqual(result['partial'], 1, field)
        # A dropped part is a real difference too.
        out, _ = b.rebuild(self.store, self.fx.parent['recording_ids'], present, GEN, NOW)
        del out[f'/public/streams/{rid}.json']['days'][1]['hours'][0][9][0]
        self.assertEqual(b.annotate_availability(out, self.store, best14)['partial'], 1)

    def test_a_vetoed_assembly_is_never_published(self):
        rid = RIDS[0]
        present = b.select_files(self.fx.parent, list(self.fx.parent['files']))
        with mock.patch.object(L, 'VETOED', frozenset({assembly_id(rid)})), \
                self.assertRaisesRegex(SystemExit, 'vetoed assemblies would be published'):
            self.fx.build(present, self.out('gen'))
        self.assertFalse(os.path.exists(self.out('gen')))

    def test_present_file_selection(self):
        gone, empty = RIDS[0], RIDS[1]
        drop = {assembly_id(gone)} | {k for k, v in self.fx.parent['files'].items() if v['recording_id'] == empty}
        present = b.select_files(self.fx.parent, [k for k in self.fx.parent['files'] if k not in drop])
        out = self.out('gen')
        summary = self.fx.build(present, out)
        reg = b.read_registry(os.path.join(out, 'registry.json.gz'))
        self.assertEqual(set(reg['files']), present)
        self.assertEqual((reg['generation'], reg['parent_generation'], reg['created_at']), (GEN, 'cb' * 16, NOW))
        self.assertEqual(summary['changed_recordings'], [gone, empty])

        # Dropping an assembly drops its replaced originals; the hour empties to missing_output.
        stream = self.object(out, reg, f'/public/streams/{gone}.json')
        self.assertEqual(stream, self.object(out, reg, f'/public/streams/{gone}.json.gz'))
        first = stream['days'][0]['hours'][0]
        self.assertEqual((first[0], first[9], first[2]), ('missing_output', [], 0))
        self.assertEqual(stream['current_download_generation'], GEN)
        self.assertEqual(set(stream['current_download_paths']), {k for k in present if reg['files'][k]['recording_id'] == gone})
        man = self.object(out, reg, f'/public/manifests/{gone}.json')
        self.assertEqual(man, self.object(out, reg, f'/api/coverage-delivery/manifest?stream={gone}&scope=available'))
        self.assertEqual((man['original_count'], man['replacement_count'], len(man['outputs'])), (OUTPUTS - 1, 0, OUTPUTS - 1))

        # A kept assembly keeps its replaced originals on the timeline.
        kept = self.object(out, reg, f'/public/streams/{RIDS[2]}.json')
        self.assertEqual(reg['assets'][f'/public/streams/{RIDS[2]}.json'], self.fx.parent['assets'][f'/public/streams/{RIDS[2]}.json'])
        self.assertEqual([p[0] for p in kept['days'][0]['hours'][0][9]], [RIDS[2] * 1000, RIDS[2] * 1000 + 1])

        # A zero-file recording uses the page's disabled state.
        md = {s['id']: s for s in self.object(out, reg, '/public/metadata.json')['streams']}
        rd = self.object(out, reg, '/public/readiness.json')['by_recording_id']
        self.assertEqual((md[empty]['parts'], md[empty]['registered_hours'], md[empty]['missing_registration_hours']), (0, 0, 2 * len(DAYS)))
        self.assertEqual(rd[str(empty)]['delivery_state'], 'awaiting_verified_outputs')
        self.assertEqual(rd[str(gone)]['delivery_state'], 'partial_registered_delivery')
        self.assertEqual(md[empty]['current_download_generation'], GEN)
        self.assertEqual(md[empty]['largest_gap_seconds'], 100.0)  # known stale, carried over
        self.assertIn('metadata.json streams[].largest_gap_seconds', summary['known_stale_fields'])

        gr = self.object(out, reg, '/public/growth.json')
        self.assertEqual((gr['generation'], gr['published_at'], gr['current_file_count']), (GEN, NOW, len(present)))
        self.assertEqual(gr['production_model_counts'], {'85': len(RIDS) - 2, 'prior_verified_assemblies': 0})
        cat = {s['id']: s for s in self.object(out, reg, '/public/catalog.json')['streams']}
        self.assertEqual((cat[empty]['available_parts'], cat[empty]['weekly_exports']['available']['weeks'][0]['sample_path']), (0, None))

        # Untouched assets keep their objects; the download script is this repository's.
        for p in ('/public/images.json', f'/public/images/{RIDS[0]}.jpg'):
            self.assertEqual(reg['assets'][p], self.fx.parent['assets'][p])
        script = b.DOWNLOAD_SCRIPT.read_bytes()
        self.assertEqual((reg['assets']['/download-script.py']['sha256'], reg['assets']['/download-script.py']['content_type']),
                         (hashlib.sha256(script).hexdigest(), 'text/x-python'))
        self.check_objects(out, reg)

        # Rebuilt from the same base as a child of that generation: every key is already published.
        again = self.out('again')
        b.build(reg, self.store, present, self.fx.holds, GEN, NOW, 'note', again)
        self.assertEqual(b.read_registry(os.path.join(again, 'registry.json.gz'))['assets'], reg['assets'])
        self.assertEqual(Path(again, 'uploads.tsv').read_text(), '\t'.join(b.UPLOAD_COLUMNS) + '\n')
        self.assertEqual(Path(again, 'holds.tsv').read_text(), '\t'.join(b.HOLD_COLUMNS) + '\n')

    def check_objects(self, out, reg):
        uploads = b.read_tsv(os.path.join(out, 'uploads.tsv'), b.UPLOAD_COLUMNS)
        holds = b.read_tsv(os.path.join(out, 'holds.tsv'), b.HOLD_COLUMNS)
        parent_holds = {h['object_key']: h for h in self.fx.holds}
        by_key = {o['key']: (p, o) for p, o in reg['assets'].items()}
        self.assertEqual([u['key'] for u in uploads], [h['object_key'] for h in holds])
        self.assertEqual({u['key'] for u in uploads}, {o['key'] for p, o in reg['assets'].items() if o != self.fx.parent['assets'][p]})
        for u, h in zip(uploads, holds):
            body = Path(os.path.join(out, u['local_path'])).read_bytes()
            path, o = by_key[u['key']]
            self.assertEqual(u['key'], b.ASSET_PREFIX + hashlib.sha256(body).hexdigest() + '/' + u['key'].rsplit('/', 1)[1])
            self.assertEqual((u['sha256'], int(u['size_bytes']), u['etag'], u['content_type']),
                             (o['sha256'], len(body), hashlib.md5(body).hexdigest(), self.fx.parent['assets'][path]['content_type']))
            self.assertEqual(o['etag'], '"' + u['etag'] + '"')
            old = parent_holds[self.fx.parent['assets'][path]['key']]
            self.assertEqual(h, {'bucket': 'stoarama', 'object_key': u['key'], 'etag': u['etag'], 'size_bytes': str(len(body)),
                                 'recording_id': '\\N' if old['recording_id'] is None else str(old['recording_id']),
                                 'kind': old['kind'], 'sha256': u['sha256'],
                                 'relative_path': old['relative_path']})

    def test_day_selection(self):
        rid = RIDS[3]
        days = {(r, d) for r in RIDS for d in DAYS if r != rid} | {(rid, DAYS[1])}
        present = b.select_days(self.fx.parent, self.store, days)
        expected = {k for k, v in self.fx.parent['files'].items() if v['recording_id'] != rid}
        expected |= {o['id'] for o in self.store.load(f'/public/manifests/{rid}.json')['outputs'] if o['local_date'] == DAYS[1]}
        self.assertEqual(present, {str(x) for x in expected})
        out = self.out('days')
        self.assertEqual(self.fx.build(present, out)['changed_recordings'], [rid])
        reg = b.read_registry(os.path.join(out, 'registry.json.gz'))
        stream = self.object(out, reg, f'/public/streams/{rid}.json')
        self.assertEqual([[h[0] for h in d['hours']] for d in stream['days']],
                         [['collated'] * 2 if d == DAYS[1] else ['missing_output'] * 2 for d in DAYS])
        man = self.object(out, reg, f'/public/manifests/{rid}.json')
        self.assertEqual({o['local_date'] for o in man['outputs']}, {DAYS[1]})
        self.check_objects(out, reg)

        with self.assertRaisesRegex(SystemExit, 'not on its timeline'):
            b.select_days(self.fx.parent, self.store, {(rid, '2026-08-30')})
        with self.assertRaisesRegex(SystemExit, 'not in the parent registry'):
            b.select_days(self.fx.parent, self.store, {(999, DAYS[0])})

    def test_best14_availability(self):
        full, missing, unstitched, shifted, quiet, blank = RIDS[:6]
        best14 = {r: {(d, 'R') for d in DAYS} for r in RIDS}
        best14[unstitched] = {(d, 'S' if i < 3 else 'R') for i, d in enumerate(DAYS)}
        best14[shifted] = {(f'2026-07-{d:02d}', 'R') for d in range(11, 25)}
        best14[quiet] = {(d, '.' if i == 5 else 'R') for i, d in enumerate(DAYS)}
        best14[blank] = {(d, '.') for d in DAYS}
        drop = str(missing * 1000 + 9)
        present = set(self.fx.parent['files']) - {drop}
        summary = self.fx.build(present, self.out('best14'), best14)
        self.assertEqual(summary['availability'], {'available': len(RIDS) - 4, 'partial': 4})
        reg = b.read_registry(os.path.join(self.out('best14'), 'registry.json.gz'))
        md = {s['id']: s for s in self.object(self.out('best14'), reg, '/public/metadata.json')['streams']}
        pick = lambda s: (s['availability'], s['best14_start'], s['best14_end'], s['best14_days_ready'])  # noqa: E731
        self.assertEqual(pick(md[full]), ('available', DAYS[0], DAYS[-1], 14))
        self.assertEqual(pick(md[quiet]), ('available', DAYS[0], DAYS[-1], 14))
        self.assertEqual(pick(md[missing]), ('partial', DAYS[0], DAYS[-1], 14))  # a part is gone from R2
        self.assertEqual(pick(md[unstitched]), ('partial', DAYS[0], DAYS[-1], 11))
        self.assertEqual(pick(md[blank]), ('partial', DAYS[0], DAYS[-1], 14))  # no captured day
        self.assertEqual(pick(md[shifted]), ('partial', '2026-07-11', '2026-07-24', 14))  # window is not the timeline
        # Partial streams still serve every selected file.
        self.assertEqual(set(reg['files']), present)
        go_validate(self, os.path.join(self.out('best14'), 'registry.json.gz'))

        best14[full] = set(list(best14[full])[:13])
        with self.assertRaisesRegex(SystemExit, 'needs 14 days'):
            self.fx.build(present, self.out('short'), best14)

    def test_fails_fast(self):
        with self.assertRaisesRegex(SystemExit, 'not in the parent registry'):
            b.select_files(self.fx.parent, ['nope'])
        present = set(self.fx.parent['files']) - {assembly_id(RIDS[0])}
        self.fx.holds = [h for h in self.fx.holds if '/growth.json' not in h['object_key']]
        with self.assertRaisesRegex(SystemExit, 'no delivery_keep_holds row'):
            self.fx.build(present, self.out('noholds'))
        os.makedirs(self.out('exists'))
        with self.assertRaises(FileExistsError):
            self.fx.build(present, self.out('exists'))
        self.fx.parent['files'][str(RIDS[1] * 1000 + 2)]['path'] = self.fx.parent['files'][str(RIDS[1] * 1000 + 3)]['path']
        with self.assertRaisesRegex(SystemExit, 'listed by more than one file'):
            self.fx.build(set(self.fx.parent['files']), self.out('duppath'))
        self.assertFalse(os.path.exists(self.out('duppath')))

    def test_cli_and_server_validator(self):
        days = os.path.join(self.tmp, 'days.tsv')
        with open(days, 'w') as f:
            f.write('recording_id\tstream_id\tlocal_date\tday_stitched\n')
            f.writelines(f'{r}\t1\t{d}\tR\n' for r in RIDS for d in DAYS if r != RIDS[-1] or d == DAYS[0])
        best14 = os.path.join(self.tmp, 'best14.tsv')
        with open(best14, 'w') as f:
            f.write('recording_id\tstream_id\tlocal_date\tday_stitched\n')
            f.writelines(f'{r}\t1\t{d}\tR\n' for r in RIDS for d in DAYS)
        out = self.out('cli')
        subprocess.run([sys.executable, '-I', os.path.join(BACKEND, 'scripts', 'gss', 'build_generation.py'),
                        '--parent', self.fx.registry_path, '--base', self.fx.registry_path, '--assets', self.fx.assets_dir,
                        '--base-holds', self.fx.holds_path, '--best14', best14,
                        '--days', days, '--note', 'cli', '--out', out], check=True, stdout=subprocess.DEVNULL)
        reg = b.read_registry(os.path.join(out, 'registry.json.gz'))
        self.assertEqual(len(bytes.fromhex(reg['generation'])), 16)
        self.assertEqual({v['recording_id'] for v in reg['files'].values()}, set(RIDS))
        md = {s['id']: s['availability'] for s in self.object(out, reg, '/public/metadata.json')['streams']}
        self.assertEqual((md[RIDS[0]], md[RIDS[-1]]), ('available', 'partial'))
        self.check_objects(out, reg)
        go_validate(self, os.path.join(out, 'registry.json.gz'))


def iso(t):
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).isoformat()


FX_NAMES = {rid: (f'{rid}_Europe_Poland_Warsaw_Plac_{rid}', f'{rid}_Plac_{rid}') for rid in RIDS}


class LedgerWorld:
    """The Fixture's files as best-14 ledger hours: every hour complete in R2, its first
    hour served by its assembly. new_part() and move_window() change what the ledger serves."""

    def __init__(self, fx):
        self.fx = fx
        self.records, self.hours, self.listing = {}, {}, {}
        files = fx.parent['files']
        for rid in RIDS:
            asm = files[assembly_id(rid)]
            for d, date in enumerate(DAYS):
                for h in range(2):
                    t0 = 1784786400.0 + (d * 2 + h) * 3600
                    parts = []
                    for k in range(2):
                        oid = rid * 1000 + d * 4 + h * 2 + k
                        sha = hashlib.sha256(str(oid).encode()).hexdigest()
                        parts.append(L.Part(oid, k + 1, 2, f'joined/g/objects/{sha}.mp4', 1000, sha, iso(t0 + k * 1800),
                                            iso(t0 + k * 1800 + 1700), f'nas/{rid}/{oid}.mp4', L.Source.ORIGINAL))
                    rec = L.Record(rid * 100 + d * 2 + h, f'h-{rid}-{date}-{h + 1}', 'goodplus', 'collated', 'r', tuple(parts), 4, 4)
                    if d == 0 and h == 0:
                        served = (L.Served(assembly_id(rid), asm['key'], 1000, 'e', asm['sha256'], asm['path'], L.Source.V85_ASSEMBLY,
                                           tuple(str(p.output_id) for p in parts)),)
                    else:
                        served = tuple(L.Served(str(p.output_id), p.key, 1000, 'e', p.sha256, files[str(p.output_id)]['path'],
                                                L.Source.ORIGINAL, (str(p.output_id),)) for p in parts)
                    self.put(rid, date, h + 1, rec, served)

    def put(self, rid, date, dh, rec, served):
        """Serve rec's hour with served, named as the ledger names them."""
        served = tuple(dataclasses.replace(x, path=N.delivery_path(FX_NAMES, rid, date, dh, k, len(served))) for k, x in enumerate(served, 1))
        self.records[(rid, date, dh)] = [rec]
        self.hours[(rid, date, dh)] = L.Hour(rid, '1', date, dh, True, rec, served, True, True)
        for x in served:
            self.listing[x.key] = (x.size_bytes, x.etag)

    def new_part(self, rid, date, dh, oid, short_us=0):
        """A re-stitched one-part hour from a recovery batch, in place of the two originals and
        spanning them (short_us microseconds less)."""
        ps = self.hours[(rid, date, dh)].record.parts
        end = (datetime.datetime.fromisoformat(ps[-1].end_at) - datetime.timedelta(microseconds=short_us)).isoformat()
        return self.new_parts(rid, date, dh, oid, [(ps[0].start_at, end)])[0]

    def new_parts(self, rid, date, dh, oid, spans):
        """A re-stitched hour from a recovery batch, in place of the originals: one part per (start, end)."""
        n = len(spans)
        ps = tuple(L.Part(oid + k, k + 1, n, f'joined/recovery-x/objects/{hashlib.sha256(b"new%d" % (oid + k)).hexdigest()}.mp4', 2000,
                          hashlib.sha256(b'new%d' % (oid + k)).hexdigest(), a, b_,
                          f'{rid}_Folder/July/11-Saturday/{rid}_x_hour_09_080000-085000_{k}.mp4', L.Source.NEW_STITCH)
                   for k, (a, b_) in enumerate(spans))
        rec = L.Record(oid, f'r-{oid}', 'recovery-x', 'collated', 'r2', ps, 3, 3)
        live = self.records[(rid, date, dh)]
        self.put(rid, date, dh, rec, tuple(L.Served(str(p.output_id), p.key, 2000, 'f' * 32, p.sha256, p.nas_path, L.Source.NEW_STITCH,
                                                    (str(p.output_id),)) for p in ps))
        self.records[(rid, date, dh)] = live + [rec]  # the extract still holds the live record
        return ps

    def clock_join(self, rid, date, dh):
        """The hour's two parts served by one new clock-join assembly (not in the parent)."""
        rec = self.hours[(rid, date, dh)].record
        sha = hashlib.sha256(b'clock%d' % rec.row_id).hexdigest()
        a = L.Served('sha256:' + sha, f'joined/clock-prestitch-20261127/objects/{sha}.mp4', 3000, 'c' * 32, sha, None,
                     L.Source.CLOCK_ASSEMBLY, tuple(str(p.output_id) for p in rec.parts))
        self.put(rid, date, dh, rec, (a,))
        return a

    def inputs(self):
        return L.Inputs({rid: ('1', [(d, 'R' * 12) for d in DAYS]) for rid in RIDS}, self.records, [], self.listing, self.fx.parent, {},
                        0, FX_NAMES)

    def hour_list(self):
        return [self.hours[k] for k in sorted(self.hours)]

    def generation(self, store, grades=None):
        isa = lambda x: x.source in L.ASSEMBLY_SOURCES
        hours = self.hour_list()
        windows = {rid: b.Window.BEST14 for rid in RIDS}
        # best14-grades.tsv grades every day; default to the parent's grades, overridden per test.
        parent = {(rid, d['date']): d['grade'] for rid in RIDS for d in store.load(f'/public/streams/{rid}.json')['days']}
        overlay, present, added, file_holds = b.ledger_generation(self.inputs(), hours, store, {**parent, **(grades or {})}, isa, windows)
        best14 = {}
        for d in L.day_rows(hours):
            best14.setdefault(d['recording_id'], set()).add((d['local_date'], d['day_stitched']))
        lost = b.regressions(b.live_coverage(self.inputs(), store), b.new_coverage(hours, self.records))
        return b.OverlayStore(store, overlay), present, added, file_holds, best14, lost


class LedgerBuildTests(unittest.TestCase):
    setUp, tearDown, out, object = SyntheticBuildTests.setUp, SyntheticBuildTests.tearDown, SyntheticBuildTests.out, SyntheticBuildTests.object

    def build_ledger(self, world, name, grades=None):
        store, present, added, file_holds, best14, lost = world.generation(self.store, grades)
        out = self.out(name)
        summary = b.build(self.fx.parent, store, present, self.fx.holds, GEN, NOW, 'note', out, best14, added, file_holds,
                          refresh_paths=True)
        return out, b.read_registry(os.path.join(out, 'registry.json.gz')), summary, lost

    def test_corrected_grade_replaces_the_parents(self):
        rid = RIDS[0]
        store, *_ = LedgerWorld(self.fx).generation(self.store, {(rid, DAYS[0]): 'E'})
        self.assertEqual(store.load(f'/public/streams/{rid}.json')['days'][0]['grade'], 'E')
        self.assertEqual({s['id']: s for s in store.load('/public/metadata.json')['streams']}[rid]['grades'], 'E' + 'A' * 13)

    def test_a_day_without_a_grade_fails(self):
        w = LedgerWorld(self.fx)
        parent = {(rid, d): 'A' for rid in RIDS for d in DAYS}
        del parent[(RIDS[0], DAYS[3])]
        with self.assertRaises(KeyError):
            b.ledger_generation(w.inputs(), w.hour_list(), self.store, parent, lambda x: x.source in L.ASSEMBLY_SOURCES,
                                {rid: b.Window.BEST14 for rid in RIDS})

    def test_same_selection_republishes_the_parent(self):
        out, reg, summary, lost = self.build_ledger(LedgerWorld(self.fx), 'same')
        parent = self.fx.parent['files']
        # Same files, renamed to their delivery names (the fixture's own paths are not delivery names).
        self.assertEqual((set(reg['files']), lost, summary['added_files'], summary['holds']), (set(parent), {}, len(parent), summary['objects']))
        self.assertEqual({k: dict(v, path=None) for k, v in reg['files'].items()}, {k: dict(v, path=None) for k, v in parent.items()})
        self.assertEqual(reg['files'][str(RIDS[0] * 1000 + 2)]['path'], N.delivery_path(FX_NAMES, RIDS[0], DAYS[0], 2, 1, 2))
        self.assertEqual(reg['files'][assembly_id(RIDS[0])]['path'], N.delivery_path(FX_NAMES, RIDS[0], DAYS[0], 1, 1, 1))
        gr = self.object(out, reg, '/public/growth.json')
        self.assertEqual({r['path'] for r in gr['repairs'] if r['recording_id'] == RIDS[0]}, {reg['files'][assembly_id(RIDS[0])]['path']})
        stream = self.object(out, reg, f'/public/streams/{RIDS[1]}.json')
        self.assertEqual((stream['current_download_generation'], len(stream['current_download_paths'])), (GEN, OUTPUTS))
        self.assertEqual(summary['availability'], {'available': len(RIDS), 'partial': 0})
        go_validate(self, os.path.join(out, 'registry.json.gz'))

    def test_new_part_is_added_with_its_hold(self):
        w = LedgerWorld(self.fx)
        rid = RIDS[4]
        p = w.new_part(rid, DAYS[2], 2, 9_000_001)
        name = N.delivery_path(FX_NAMES, rid, DAYS[2], 2, 1, 1)
        out, reg, summary, lost = self.build_ledger(w, 'new')
        self.assertEqual(lost, {})
        f = reg['files']['9000001']
        self.assertEqual((f['key'], f['path'], f['etag'], f['sha256'], f['size_bytes'], f['recording_id']),
                         (p.key, name, '"' + 'f' * 32 + '"', p.sha256, 2000, rid))
        self.assertNotIn(str(rid * 1000 + 2 * 4 + 2), reg['files'])  # the originals it replaces are gone
        holds = {h['object_key']: h for h in b.read_tsv(os.path.join(out, 'holds.tsv'), b.HOLD_COLUMNS)}
        self.assertEqual(holds[p.key], {'bucket': 'stoarama', 'object_key': p.key, 'etag': 'f' * 32, 'size_bytes': '2000',
                                        'recording_id': str(rid), 'kind': 'video_collated', 'sha256': p.sha256, 'relative_path': name})
        stream = self.object(out, reg, f'/public/streams/{rid}.json')
        hour = stream['days'][2]['hours'][1]
        self.assertEqual((hour[0], [q[0] for q in hour[9]], hour[9][0][8]), ('collated', [9000001], name.rsplit('/', 1)[1]))
        man = self.object(out, reg, f'/public/manifests/{rid}.json')
        self.assertIn(9000001, [o['id'] for o in man['outputs']])
        self.assertEqual(stream['current_download_paths']['9000001'], name)
        md = {s['id']: s for s in self.object(out, reg, '/public/metadata.json')['streams']}
        self.assertEqual(md[rid]['availability'], 'available')  # every hour is complete in R2
        go_validate(self, os.path.join(out, 'registry.json.gz'))

    def test_unservable_part_is_not_published(self):
        w = LedgerWorld(self.fx)
        rid = RIDS[9]
        p = w.new_part(rid, DAYS[2], 2, 9_200_001)
        h = w.hours[(rid, DAYS[2], 2)]
        w.hours[(rid, DAYS[2], 2)] = dataclasses.replace(h, served=tuple(dataclasses.replace(x, live=False) for x in h.served), in_r2=False)
        store, present, added, file_holds, best14, lost = w.generation(self.store)
        self.assertNotIn('9200001', present)
        self.assertNotIn(p.key, {x['object_key'] for x in file_holds})

    def test_serving_an_assembly_as_its_parts_is_not_a_regression(self):
        w = LedgerWorld(self.fx)
        rid = RIDS[5]
        h = w.hours[(rid, DAYS[0], 1)]
        w.put(rid, DAYS[0], 1, h.record, tuple(L.Served(str(p.output_id), p.key, 1000, 'e', p.sha256, p.nas_path, L.Source.ORIGINAL,
                                                        (str(p.output_id),)) for p in h.record.parts))
        *_, lost = w.generation(self.store)
        self.assertEqual(lost, {})

    def test_serving_a_vetoed_assemblys_parts_is_no_regression(self):
        w = LedgerWorld(self.fx)
        rid = RIDS[5]
        h = w.hours[(rid, DAYS[0], 1)]
        w.put(rid, DAYS[0], 1, h.record, tuple(L.Served(str(p.output_id), p.key, 1000, 'e', p.sha256, p.nas_path, L.Source.ORIGINAL,
                                                        (str(p.output_id),)) for p in h.record.parts))
        with mock.patch.object(L, 'VETOED', frozenset({assembly_id(rid)})):
            store, present, *_, lost = w.generation(self.store)
        self.assertEqual(lost, {})
        self.assertNotIn(assembly_id(rid), present)
        self.assertEqual([o['path'] for o in store.load(f'/public/manifests/{rid}.json')['outputs'][:2]],
                         [N.delivery_path(FX_NAMES, rid, DAYS[0], 1, k, 2) for k in (1, 2)])

    def test_fewer_complete_hours_is_a_regression(self):
        w = LedgerWorld(self.fx)
        rid = RIDS[6]
        w.hours[(rid, DAYS[3], 2)] = dataclasses.replace(w.hours[(rid, DAYS[3], 2)], in_r2=False)
        *_, lost = w.generation(self.store)
        self.assertEqual(lost, {(rid, DAYS[3], 2): ['no longer complete']})

    def test_one_lost_microsecond_is_a_regression(self):
        rid = RIDS[6]
        w = LedgerWorld(self.fx)
        w.new_part(rid, DAYS[3], 2, 9_300_001, short_us=1)
        *_, lost = w.generation(self.store)
        self.assertEqual(lost, {(rid, DAYS[3], 2): ['loses served time']})
        w = LedgerWorld(self.fx)
        w.new_part(rid, DAYS[3], 2, 9_300_002)  # covers both originals and the 100 s between them
        *_, lost = w.generation(self.store)
        self.assertEqual(lost, {})

    def test_a_dropped_date_is_a_regression(self):
        w = LedgerWorld(self.fx)
        rid = RIDS[6]
        for dh in (1, 2):
            del w.hours[(rid, DAYS[5], dh)]
        *_, lost = w.generation(self.store)
        self.assertEqual(lost, {(rid, DAYS[5], dh): ['no longer complete', 'loses served time'] for dh in (1, 2)})

    def test_an_equal_duration_hour_swap_is_a_regression(self):
        w = LedgerWorld(self.fx)
        rid = RIDS[6]
        h = w.hours.pop((rid, DAYS[5], 1))  # an hour of 3400 s served dropped ...
        day = datetime.timedelta(days=1)
        ps = tuple(dataclasses.replace(p, output_id=p.output_id + 50_000, key=p.key + '.swap',
                                       start_at=(datetime.datetime.fromisoformat(p.start_at) + 9 * day).isoformat(),
                                       end_at=(datetime.datetime.fromisoformat(p.end_at) + 9 * day).isoformat()) for p in h.record.parts)
        rec = dataclasses.replace(h.record, row_id=99_999, hour_id='swap', parts=ps)
        w.records[(rid, '2026-07-24', 1)] = [rec]  # ... for 3400 s of other footage on another slot
        w.put(rid, '2026-07-24', 1, rec, tuple(L.Served(str(p.output_id), p.key, 1000, 'e', p.sha256, p.nas_path, L.Source.ORIGINAL,
                                                        (str(p.output_id),)) for p in ps))
        *_, lost = w.generation(self.store, {(rid, '2026-07-24'): 'A'})
        self.assertEqual(lost, {(rid, DAYS[5], 1): ['no longer complete', 'loses served time']})

    def test_overlapping_parts_under_new_ids_are_a_regression(self):
        w = LedgerWorld(self.fx)
        rid = RIDS[6]
        ps = w.hours[(rid, DAYS[3], 2)].record.parts  # live: [t0, t0+1700) and [t0+1800, t0+3500)
        t0 = datetime.datetime.fromisoformat(ps[0].start_at)
        at = lambda s: (t0 + datetime.timedelta(seconds=s)).isoformat()
        w.new_parts(rid, DAYS[3], 2, 9_400_000, [(at(0), at(2000)), (at(1000), at(3400))])  # 4400 s in total, 100 s short at the end
        *_, lost = w.generation(self.store)
        self.assertEqual(lost, {(rid, DAYS[3], 2): ['loses served time']})

    def test_new_clock_join_assembly_is_published_with_its_hold(self):
        w = LedgerWorld(self.fx)
        rid = RIDS[3]
        a = w.clock_join(rid, DAYS[1], 2)
        name = N.delivery_path(FX_NAMES, rid, DAYS[1], 2, 1, 1)
        out, reg, summary, lost = self.build_ledger(w, 'clock')
        self.assertEqual(lost, {})
        f = reg['files'][a.file_id]
        self.assertEqual((f['key'], f['path'], f['etag'], f['sha256'], f['size_bytes'], f['recording_id']),
                         (a.key, name, '"' + 'c' * 32 + '"', a.sha256, 3000, rid))
        self.assertFalse(set(a.registry_ids) & set(reg['files']))  # its parts leave the file list
        holds = {h['object_key']: h for h in b.read_tsv(os.path.join(out, 'holds.tsv'), b.HOLD_COLUMNS)}
        self.assertEqual((holds[a.key]['kind'], holds[a.key]['etag'], holds[a.key]['relative_path']), ('video_assembly', 'c' * 32, name))
        man = self.object(out, reg, f'/public/manifests/{rid}.json')
        o = next(o for o in man['outputs'] if o['id'] == a.file_id)
        self.assertEqual((o['replacement_inputs'], o['path'], o['production_version']), ([int(i) for i in a.registry_ids], name, 'clock-prestitched'))
        gr = self.object(out, reg, '/public/growth.json')
        r = next(r for r in gr['repairs'] if r['sha256'] == a.sha256)
        self.assertEqual((r['kind'], r['input_ids'], r['seconds'], r['hour']), ('modelclock-prestitched', o['replacement_inputs'], 3400.0, 2))
        stream = self.object(out, reg, f'/public/streams/{rid}.json')
        self.assertEqual([q[0] for q in stream['days'][1]['hours'][1][9]], o['replacement_inputs'])  # its parts stay on the timeline
        go_validate(self, os.path.join(out, 'registry.json.gz'))

    def test_clock_join_replacing_a_live_assembly(self):
        w = LedgerWorld(self.fx)
        rid = RIDS[2]
        a = w.clock_join(rid, DAYS[0], 1)  # the hour the fixture's V85 assembly serves
        out, reg, summary, lost = self.build_ledger(w, 'replace')
        self.assertEqual(lost, {})
        self.assertIn(a.file_id, reg['files'])
        self.assertNotIn(assembly_id(rid), reg['files'])
        gr = self.object(out, reg, '/public/growth.json')
        self.assertEqual({r['sha256'] for r in gr['repairs'] if r['recording_id'] == rid}, {a.sha256})
        holds = {h['object_key'] for h in b.read_tsv(os.path.join(out, 'holds.tsv'), b.HOLD_COLUMNS)}
        self.assertIn(a.key, holds)  # the V85's own hold is untouched in the database: rollback stays possible
        go_validate(self, os.path.join(out, 'registry.json.gz'))

    def test_new_assembly_of_another_kind_fails(self):
        w = LedgerWorld(self.fx)
        a = w.clock_join(RIDS[3], DAYS[1], 2)
        w.put(RIDS[3], DAYS[1], 2, w.hours[(RIDS[3], DAYS[1], 2)].record, (dataclasses.replace(a, source=L.Source.V85_ASSEMBLY),))
        with self.assertRaisesRegex(SystemExit, 'only a clock-join assembly can be new'):
            w.generation(self.store)

    def test_moving_the_window_drops_live_days(self):
        w = LedgerWorld(self.fx)
        rid = RIDS[7]
        new_day = '2026-07-24'
        for dh in (1, 2):
            del w.hours[(rid, DAYS[-1], dh)]
        for dh in (1, 2):
            w.new_part(rid, DAYS[0], dh, 9_100_000 + dh)  # then moved to the new day
            live, new = w.records[(rid, DAYS[0], dh)]
            w.records[(rid, DAYS[0], dh)], w.records[(rid, new_day, dh)] = [live], [new]
            h = w.hours.pop((rid, DAYS[0], dh))
            w.put(rid, new_day, dh, h.record, h.served)
        # A complete best-14 window that drops live days fails the gate on every dropped slot ...
        *_, lost = w.generation(self.store, {(rid, new_day): 'B'})
        self.assertEqual(sorted(lost), [(rid, DAYS[0], 1), (rid, DAYS[0], 2), (rid, DAYS[-1], 1), (rid, DAYS[-1], 2)])
        # ... and the stream keeps its live window.
        live = b.live_coverage(w.inputs(), self.store)
        windows = b.choose_windows(w.hour_list(), live, w.records)
        self.assertEqual((windows[rid], windows[RIDS[0]]), (b.Window.ORIGINAL, b.Window.BEST14))

    def test_complete_best14_window_switches_with_fewer_assemblies(self):
        # Streams 428 and 431: every best-14 hour complete, but the live window has more assemblies.
        live_world, w = LedgerWorld(self.fx), LedgerWorld(self.fx)
        rid = RIDS[8]
        h = w.hours[(rid, DAYS[0], 1)]
        w.put(rid, DAYS[0], 1, h.record, tuple(L.Served(str(p.output_id), p.key, 1000, 'e', p.sha256, p.nas_path, L.Source.ORIGINAL,
                                                        (str(p.output_id),)) for p in h.record.parts))
        live = b.live_coverage(w.inputs(), self.store)
        self.assertEqual(b.choose_windows(w.hour_list(), live, w.records)[rid], b.Window.BEST14)
        # One incomplete best-14 hour serves fewer complete hours than the live window.
        w.hours[(rid, DAYS[2], 2)] = dataclasses.replace(w.hours[(rid, DAYS[2], 2)], in_r2=False)
        self.assertEqual(b.choose_windows(w.hour_list(), live, w.records)[rid], b.Window.ORIGINAL)

    def test_stream_published_empty_gains_its_hours(self):
        # Stream 420: published in its best-14 window before any hour was registered (every
        # hour unregistered, captured 0), then every hour stitched and registered.
        rid = RIDS[10]
        w = LedgerWorld(self.fx)
        for k in [k for k in self.fx.parent['files'] if self.fx.parent['files'][k]['recording_id'] == rid]:
            del self.fx.parent['files'][k]
        load = self.store.load
        stream = load(f'/public/streams/{rid}.json')
        for d in stream['days']:
            d.update(captured_scheduled_seconds=0, captured_scheduled_coverage_pct=0.0)
            d['hours'] = [['unregistered', 0, 0, 0.0, 0, 0, 0, h[7], h[8], [], [], h[11]] for h in d['hours']]
        stream['current_download_paths'] = {}
        man = dict(load(f'/public/manifests/{rid}.json'), outputs=[], original_count=0, replaced_original_count=0, replacement_count=0)
        md, rd = load('/public/metadata.json'), load('/public/readiness.json')
        s = next(s for s in md['streams'] if s['id'] == rid)
        s.update(captured_scheduled_seconds=0, registered_hours=0, missing_registration_hours=2 * len(DAYS))
        s['state_counts'].update(registered=0, parts=0, multi=0, collated=0)
        rd['by_recording_id'][str(rid)].update(captured_scheduled_seconds=0, manifest_present_slots=0, delivery_state='awaiting_verified_outputs')
        self.store = b.OverlayStore(self.store, {
            f'/public/streams/{rid}.json': stream, f'/public/manifests/{rid}.json': man,
            f'/api/coverage-delivery/manifest?stream={rid}&scope=available': man,
            f'/public/ranges/{rid}.json': dict(load(f'/public/ranges/{rid}.json'), by_output_id={}),
            '/public/metadata.json': md, '/public/readiness.json': rd})
        for d, date in enumerate(DAYS):
            for dh in (1, 2):
                w.new_part(rid, date, dh, 9_300_000 + d * 2 + dh)
        out, reg, summary, lost = self.build_ledger(w, 'empty')
        self.assertEqual(lost, {})
        span = 3500.0  # each new part spans its hour's two originals and the gap between them
        md = {s['id']: s for s in self.object(out, reg, '/public/metadata.json')['streams']}
        R = self.object(out, reg, '/public/readiness.json')['by_recording_id'][str(rid)]
        days = self.object(out, reg, f'/public/streams/{rid}.json')['days']
        self.assertEqual([(d['captured_scheduled_seconds'], d['captured_scheduled_coverage_pct']) for d in days],
                         [(2 * span, 100 * 2 * span / b.DAY_SCHEDULED_SECONDS)] * len(DAYS))
        self.assertEqual((md[rid]['captured_scheduled_seconds'], R['captured_scheduled_seconds']), (2 * span * len(DAYS),) * 2)
        self.assertEqual((md[rid]['registered_hours'], md[rid]['availability'], md[rid]['best14_days_ready']), (2 * len(DAYS), 'available', 14))
        self.assertEqual(R['delivery_state'], 'all_scheduled_manifests_present')
        U = R['represented_scheduled_union_seconds']
        self.assertGreater(U, 0)
        self.assertEqual(R['represented_pct_of_captured_timeline'], 100 * U / R['captured_scheduled_seconds'])
        self.assertEqual(R['length_thresholds']['15']['pct_of_captured_timeline'], 100 * U / R['captured_scheduled_seconds'])
        # A parent day with source accounting keeps it.
        self.assertEqual(self.object(out, reg, f'/public/streams/{RIDS[0]}.json')['days'][0]['captured_scheduled_seconds'], 7000.0)
        go_validate(self, os.path.join(out, 'registry.json.gz'))

    def test_cli_fails_closed_and_dry_runs(self):
        r = subprocess.run([sys.executable, '-I', os.path.join(BACKEND, 'scripts', 'gss', 'build_generation.py'), '--ledger',
                            '--parent', 'x', '--assets', 'a', '--base-holds', 'h', '--best14', 'b', '--note', 'n', '--dry-run'],
                           capture_output=True, text=True)
        self.assertNotEqual(r.returncode, 0)
        self.assertIn('--ledger takes --registry', r.stderr)



def go_validate(test, registry):
    env = dict(os.environ, STOARAMA_GSS_BUILT_REGISTRY=registry)
    r = subprocess.run(['go', 'test', './internal/api', '-run', '^TestGlobalDeliveryBuiltRegistry$', '-count=1', '-v'],
                       cwd=BACKEND, env=env, capture_output=True, text=True)
    test.assertEqual(r.returncode, 0, r.stdout + r.stderr)
    test.assertIn('--- PASS: TestGlobalDeliveryBuiltRegistry', r.stdout)


def close(a, c, path=''):
    """Structural equality with float tolerance; returns the differing paths."""
    if isinstance(a, float) or isinstance(c, float):
        return [] if math.isclose(a, c, rel_tol=1e-9, abs_tol=1e-6) else [f'{path}: {a} != {c}']
    if isinstance(a, dict) and isinstance(c, dict):
        if set(a) != set(c):
            return [f'{path}: keys {set(a) ^ set(c)}']
        return [d for k in a for d in close(a[k], c[k], f'{path}.{k}')]
    if isinstance(a, list) and isinstance(c, list):
        if len(a) != len(c):
            return [f'{path}: len {len(a)} != {len(c)}']
        return [d for i, (x, y) in enumerate(zip(a, c)) for d in close(x, y, f'{path}[{i}]')]
    return [] if a == c else [f'{path}: {str(a)[:80]} != {str(c)[:80]}']


REGRESSION = os.environ.get('STOARAMA_GSS_REGRESSION_DIR')


@unittest.skipUnless(REGRESSION, 'set STOARAMA_GSS_REGRESSION_DIR to the Nov 25 GSS build inputs and outputs')
class RegressionTests(unittest.TestCase):
    """Generation 782959ab345c5e3dce666d42ac93ecf6 (live Nov 25) was built by hand from
    cb33e28c (gen.json.gz) with its present files. The directory holds gen.json.gz,
    gen2.json.gz, current.json (c4049f6d), assets/ and gen2/objects/."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp)

    @staticmethod
    def holds(parent):
        return [{'object_key': o['key'], 'kind': 'asset', 'recording_id': None, 'relative_path': ''} for o in parent['assets'].values()]

    def test_reproduces_live_generation_bytes(self):
        parent = b.read_registry(os.path.join(REGRESSION, 'gen.json.gz'))
        live = b.read_registry(os.path.join(REGRESSION, 'gen2.json.gz'))
        store = b.AssetStore(parent, os.path.join(REGRESSION, 'assets'))
        out = os.path.join(self.tmp, 'gen')
        b.build(parent, store, b.select_files(parent, list(parent['files'])), self.holds(parent),
                live['generation'], live['created_at'], live['publication_note'], out)
        reg = b.read_registry(os.path.join(out, 'registry.json.gz'))
        # The hand build left etag PENDING for the controller; the builder writes the body MD5.
        strip = lambda o: {k: v for k, v in o.items() if k != 'etag'}  # noqa: E731
        self.assertEqual({k: v for k, v in reg.items() if k != 'assets'}, {k: v for k, v in live.items() if k != 'assets'})
        self.assertEqual({p: strip(o) for p, o in reg['assets'].items()}, {p: strip(o) for p, o in live['assets'].items()})
        replaced = [p for p, o in live['assets'].items() if o['etag'] == 'PENDING']
        self.assertEqual(len(replaced), 184)
        for p in replaced:
            ours = Path(os.path.join(out, 'objects', reg['assets'][p]['key'])).read_bytes()
            theirs = Path(os.path.join(REGRESSION, 'gen2', 'objects', live['assets'][p]['key'])).read_bytes()
            self.assertEqual(ours, theirs, p)
            self.assertEqual(reg['assets'][p]['etag'], '"' + hashlib.md5(ours).hexdigest() + '"')
        go_validate(self, os.path.join(out, 'registry.json.gz'))

    def test_full_file_set_rebuilds_parent(self):
        """With every file of c4049f6d and its own id, each recomputed field equals the published one."""
        parent = b.read_registry(os.path.join(REGRESSION, 'current.json'))
        store = b.AssetStore(parent, os.path.join(REGRESSION, 'assets'))
        gr = store.load('/public/growth.json')
        out, changed = b.rebuild(store, parent['recording_ids'], set(parent['files']), gr['generation'], gr['published_at'])
        self.assertEqual(changed, set())
        diffs = [d for p, o in out.items() for d in close(o, store.load(p), p)]
        self.assertEqual(diffs, [])


if __name__ == '__main__':
    unittest.main()
