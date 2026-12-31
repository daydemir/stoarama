"""Real PostgreSQL: the fenced Python route really moves the pin with the ledger.

#705's Go tests prove the cutover CLI's transaction. They do not exercise this
repository's publisher calling it, which is where the pin used to move *after*
`current.json` had already moved. This drives `gss_gen.swap` / `gss_gen.rollback`
against a disposable schema built from the repo's own migrations, with 0290's
publication guard live, and object storage in memory.

Needs both of these, so a plain `unittest` run skips it:

    STOARAMA_TEST_DATABASE_URL   a scratch database (scripts/test-db create)
    STOARAMA_TEST_STOARAMACTL    a stoaramactl built from this tree

Run it the way README.md's "Local tests" describes:

    scripts/test-db run -- env STOARAMA_TEST_STOARAMACTL=/path/to/stoaramactl \
        python3 -I -B ops/jelly/gss-generation/test_cutover_db.py -v
"""
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
import urllib.parse

HERE = Path(__file__).resolve().parent
MIGRATIONS = HERE.parent.parent.parent / 'infra/sql/migrations'
spec = importlib.util.spec_from_file_location('gss_gen', HERE / 'gss_gen.py')
gss = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gss)

DATABASE_URL = os.environ.get('STOARAMA_TEST_DATABASE_URL')
STOARAMACTL = os.environ.get('STOARAMA_TEST_STOARAMACTL')
if STOARAMACTL:
    gss.CTL = STOARAMACTL
PSQL = next((p for p in ('psql', str(Path('/opt/homebrew/opt/postgresql@17/bin/psql')),
                         str(Path('/usr/local/opt/postgresql@17/bin/psql')))
             if shutil.which(p) or Path(p).is_file()), None)
PARENT, CANDIDATE, OTHER, ATTEMPT = ('1' * 32, '2' * 32, '3' * 32, '4' * 32)
SEED = '549402679c9d5f158cece1c4f77bad16'  # 0268's seed pin, what a fresh migrate serves
RECORDINGS = (335, 419)
WINDOWS = {335: ('2026-07-23', '2026-08-05'), 419: ('2026-09-01', '2026-09-14')}


def ledger_bytes(windows=WINDOWS):
    import datetime
    rows = ['recording_id\tstream_id\tlocal_date']
    for rec, (first, _) in sorted(windows.items()):
        start = datetime.date.fromisoformat(first)
        rows += ['%d\t%d\t%s' % (rec, rec, start + datetime.timedelta(days=n)) for n in range(14)]
    return ('\n'.join(rows) + '\n').encode()


def registry_bytes(gen, parent, windows=WINDOWS):
    metadata = gzip.compress(json.dumps({'streams': [
        {'id': r, 'best14_start': w[0], 'best14_end': w[1]} for r, w in sorted(windows.items())]}).encode(), mtime=0)
    key = 'assets/%s/metadata.json' % hashlib.sha256(metadata).hexdigest()
    asset = {'key': key, 'etag': '"' + hashlib.md5(metadata).hexdigest() + '"',
             'sha256': hashlib.sha256(metadata).hexdigest(), 'size_bytes': len(metadata)}
    body = gzip.compress(json.dumps({
        'generation': gen, 'parent_generation': parent, 'recording_ids': sorted(windows),
        'files': {}, 'assets': {'/public/metadata.json': asset}}).encode(), mtime=0)
    return body, {key: metadata}


class Store:
    """In-memory R2; the pin is the real database through gss.pg."""

    def __init__(self):
        self.objects, self.metadata = {}, {}
        for gen, parent in ((PARENT, None), (CANDIDATE, PARENT), (OTHER, PARENT)):
            body, assets = registry_bytes(gen, parent)
            self.objects[gss.P + '/generations/%s.json' % gen] = body
            self.metadata.update(assets)
        self.objects[gss.CURRENT] = registry_bytes(PARENT, None)[0]
        self.cutovers = []

    def state(self):
        return gss.registry(self.objects[gss.CURRENT])['generation'], gss.pin_state()[0]

    def etag(self, key):
        return '"' + hashlib.md5(self.objects[key]).hexdigest() + '"'

    def s3(self, command, *args, check=True, single_attempt=False):
        def arg(flag):
            return args[args.index(flag) + 1]
        key = arg('--key')
        if command == 'head-object':
            if key not in self.objects and key not in self.metadata:
                return subprocess.CompletedProcess([], 1, '', 'not found')
        elif command == 'get-object':
            Path(args[-1]).write_bytes(self.objects.get(key) or self.metadata[key])
        elif command == 'copy-object':
            assert arg('--copy-source-if-match') == self.etag(gss.CURRENT)
            assert arg('--if-none-match') == '*' and key not in self.objects
            self.objects[key] = self.objects[gss.CURRENT]
        elif command == 'put-object':
            assert single_attempt, 'a live pointer PUT must not be retried'
            if arg('--if-match') != self.etag(key):
                raise SystemExit('conditional PUT failed')
            self.objects[key] = Path(arg('--body')).read_bytes()
        else:
            raise AssertionError(command)
        blob = self.objects.get(key) or self.metadata[key]
        return subprocess.CompletedProcess([], 0, json.dumps({'ETag': '"' + hashlib.md5(blob).hexdigest() + '"',
                                                              'ContentLength': len(blob)}), '')


@unittest.skipUnless(DATABASE_URL and STOARAMACTL and PSQL,
                     'set STOARAMA_TEST_DATABASE_URL and STOARAMA_TEST_STOARAMACTL; needs psql')
class CutoverRouteTests(unittest.TestCase):
    def setUp(self):
        self.schema = 'gss_cutover_%d' % os.getpid()
        admin = self.dsn()
        self.sql(admin, 'DROP SCHEMA IF EXISTS %s CASCADE; CREATE SCHEMA %s' % (self.schema, self.schema))
        self.addCleanup(self.sql, admin, 'DROP SCHEMA IF EXISTS %s CASCADE' % self.schema)
        self.scoped = self.dsn(search_path=self.schema)
        subprocess.run([STOARAMACTL, 'migrate', 'up', '--dir', str(MIGRATIONS)],
                       env=dict(os.environ, DATABASE_URL=self.scoped), check=True,
                       capture_output=True, text=True)
        # Two catalogued recordings, so the cutover's per-row proof passes.
        self.sql(self.scoped, ';'.join([
            "INSERT INTO accounts(id,email) VALUES(47,'cutover@test.invalid')",
            "INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(1,47,'c','f')",
            "INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',1)",
            ] + ["INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,"
                 "capture_type,source_family,execution_class,capture_family,expected_fps) VALUES(%d,'t','%d',"
                 "'s%d','s%d','https://t.invalid','off','Europe/Amsterdam','hls','video_manifest','video_live',"
                 "'continuous_video',30)" % (r, r, r, r) for r in RECORDINGS] + [
            "INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,"
            "secret_access_key_enc) VALUES(1,47,'t','https://t.invalid','auto','stoarama','f',decode('00','hex'))",
            ] + ["INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,"
                 "cron_timezone,status,stream_id,paused_at) VALUES(%d,47,1,'r%d','https://t.invalid','* * * * *',"
                 "'Europe/Amsterdam','paused',%d,now())" % (r, r, r) for r in RECORDINGS]))
        # The activation: the parent already serves its ledger, as a real
        # post-#705 database does once the reviewed cutover has run.
        self.days = tempfile.NamedTemporaryFile(suffix='.tsv', delete=False)
        self.days.write(ledger_bytes())
        self.days.close()
        self.addCleanup(os.unlink, self.days.name)
        self.sha = hashlib.sha256(ledger_bytes()).hexdigest()
        self.run_ctl('cutover', '--from', SEED, '--to', PARENT)
        self.store = Store()
        self.home = tempfile.mkdtemp()
        # Never touch the production env files: every SQL read is the scratch
        # schema, and every object read is in memory.
        patcher = mock.patch.multiple(gss, s3=self.store.s3, pg=self.scoped_pg, r2env=self.no_env,
                                      database_url=lambda: self.scoped, B='fake-bucket', H=self.home)
        patcher.start()
        self.addCleanup(patcher.stop)

    def no_env(self):
        raise AssertionError('this test must not read local/*.env')

    def scoped_pg(self, query, write=False):
        p = subprocess.run([PSQL, self.scoped, '-XqAt', '-F', '\t', '-v', 'ON_ERROR_STOP=1', '-f', '-'],
                           input=query, capture_output=True, text=True)
        if p.returncode:
            raise SystemExit('psql failed: ' + p.stderr[-400:])
        return p.stdout

    def refused(self, body, message):
        p = subprocess.run([PSQL, self.scoped, '-XqAt', '-v', 'ON_ERROR_STOP=1', '-c', body], capture_output=True, text=True)
        self.assertNotEqual(p.returncode, 0, body)
        self.assertIn(message, p.stderr)

    def dsn(self, search_path=None):
        url = urllib.parse.urlsplit(DATABASE_URL)
        pairs = [(k, v) for k, v in urllib.parse.parse_qsl(url.query) if k != 'options']
        if search_path:
            pairs.append(('options', '-c search_path=' + search_path))
        return urllib.parse.urlunsplit(url._replace(
            query=urllib.parse.urlencode(pairs, quote_via=urllib.parse.quote)))

    def sql(self, dsn, body):
        p = subprocess.run([PSQL, dsn, '-XqAt', '-F', '\t', '-v', 'ON_ERROR_STOP=1', '-f', '-'],
                           input=body, capture_output=True, text=True)
        self.assertEqual(p.returncode, 0, p.stderr)
        return p.stdout

    def run_ctl(self, *args):
        p = subprocess.run([STOARAMACTL, 'nas-best14-days', *args, '--days', self.days.name,
                            '--expected-sha256', self.sha, '--json'],
                           env=dict(os.environ, DATABASE_URL=self.scoped), capture_output=True, text=True)
        self.assertEqual(p.returncode, 0, p.stderr)
        return json.loads(p.stdout)

    def swap(self):
        return gss.swap(ATTEMPT, PARENT, CANDIDATE, ledger=self.days.name, digest=self.sha)

    def pin(self):
        return self.sql(self.scoped, 'SELECT generation FROM gss_public_generation_pin').strip()

    def served(self):
        return self.sql(self.scoped, 'SELECT nas_cleanup_best14_current()').strip()

    def test_the_old_bare_update_is_refused(self):
        p = subprocess.run([PSQL, self.scoped, '-XqAt', '-v', 'ON_ERROR_STOP=1', '-c',
                            "UPDATE gss_public_generation_pin SET generation='%s'" % OTHER],
                           capture_output=True, text=True)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn('publication refused', p.stderr)
        self.assertEqual(self.pin(), PARENT)

    def test_swap_moves_both_pointers_and_records_the_ledger(self):
        self.assertEqual(self.swap(), 0)
        self.assertEqual(self.store.state(), (CANDIDATE, CANDIDATE))
        self.assertEqual(self.served(), self.sql(
            self.scoped, "SELECT id FROM nas_cleanup_best14_loads WHERE generation='%s'" % CANDIDATE).strip())
        # 28 days for the two recordings of the candidate's own load.
        self.assertEqual(self.sql(self.scoped,
            "SELECT count(*), count(DISTINCT stream_id) FROM nas_cleanup_best14_days WHERE load_id=%s"
            % self.served()).strip(), '28\t2')

    def test_rollback_restores_the_parent_with_its_served_ledger(self):
        self.assertEqual(self.swap(), 0)
        self.assertEqual(gss.rollback(ATTEMPT, CANDIDATE, PARENT), 0)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.assertEqual(self.served(), self.sql(
            self.scoped, "SELECT id FROM nas_cleanup_best14_loads WHERE generation='%s'" % PARENT).strip())

    def test_additive_roster_and_rollback_use_distinct_ledgers(self):
        # The existing conditional pointer/ledger primitive supports a
        # larger roster. Production additive transition holds are separately
        # required by the publisher; this is a disposable primitive test.
        new=351
        self.sql(self.scoped,"INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,"
            "capture_type,source_family,execution_class,capture_family,expected_fps) VALUES(351,'t','351','s351','s351','https://t.invalid','off','Asia/Tokyo','hls','video_manifest','video_live','continuous_video',30);"
            "INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)"
            " VALUES(351,47,1,'r351','https://t.invalid','* * * * *','Asia/Tokyo','paused',351,now());")
        windows=dict(WINDOWS);windows[new]=('2026-10-01','2026-10-14')
        body,assets=registry_bytes(CANDIDATE,PARENT,windows)
        self.store.objects[gss.P+'/generations/%s.json'%CANDIDATE]=body
        self.store.metadata.update(assets)
        raw=ledger_bytes(windows)
        with tempfile.NamedTemporaryFile(suffix='.tsv',delete=False) as f:
            f.write(raw)
        self.addCleanup(os.unlink,f.name)
        self.assertEqual(gss.swap(ATTEMPT,PARENT,CANDIDATE,ledger=f.name,digest=hashlib.sha256(raw).hexdigest()),0)
        self.assertEqual(self.store.state(),(CANDIDATE,CANDIDATE))
        self.assertEqual(self.sql(self.scoped,"SELECT count(*),count(DISTINCT stream_id) FROM nas_cleanup_best14_days WHERE load_id="+self.served()).strip(),'42	3')
        self.assertEqual(gss.rollback(ATTEMPT,CANDIDATE,PARENT),0)
        self.assertEqual(self.store.state(),(PARENT,PARENT))
        self.assertEqual(self.sql(self.scoped,"SELECT count(*),count(DISTINCT stream_id) FROM nas_cleanup_best14_days WHERE load_id="+self.served()).strip(),'28	2')

    def test_a_different_ledger_under_a_known_digest_is_refused(self):
        altered = ledger_bytes({335: ('2026-07-24', '2026-08-06'), 419: WINDOWS[419]})
        with tempfile.NamedTemporaryFile(suffix='.tsv', delete=False) as f:
            f.write(altered)
        self.addCleanup(os.unlink, f.name)
        rc = gss.swap(ATTEMPT, PARENT, CANDIDATE, ledger=f.name, digest=hashlib.sha256(altered).hexdigest())
        self.assertEqual(rc, 3)
        self.assertEqual(self.store.state(), (PARENT, PARENT))


    # 0337's publication freeze, end to end on the real schema: the publisher's flag read, `freeze`'s one guarded
    # statement, and the pin and freeze-row triggers.
    def freeze(self):
        Path(self.home, 'last-stage.json').write_text(json.dumps({'directory': 'gen', 'generation': PARENT, 'outcome': 'ok'}))
        with mock.patch.multiple(gss, initialize_clients=lambda: None, no_orphans=lambda: {},
                                 feeder_off=lambda prefix, service: {'service': service}):
            return gss.main(['freeze', '--sunny-host', 'sunny', '--sunny-feeder', 'gui/1/a.b', '--jelly-feeder', 'gui/1/c.d'])

    def publish_swap(self):
        with mock.patch.object(gss, 'initialize_clients', lambda: None):
            return gss.main(['swap', ATTEMPT, PARENT, CANDIDATE, '--ledger', self.days.name, '--ledger-sha256', self.sha])

    def freeze_row(self):
        return self.sql(self.scoped, 'SELECT frozen, current_etag, generation FROM publication_freeze').rstrip('\n')

    def test_freeze_sets_the_row_and_the_pin_cannot_move(self):
        self.assertEqual(self.freeze_row(), 'f\t\t')
        self.assertEqual(self.freeze(), 0)
        self.assertEqual(self.freeze_row(), 't\t%s\t%s' % (self.store.etag(gss.CURRENT).strip('"'), PARENT))
        self.assertEqual(self.publish_swap(), gss.FROZEN)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        frozen = 'publication is frozen for KE V3 retirement'
        self.refused("UPDATE gss_public_generation_pin SET generation='%s'" % OTHER, frozen)
        self.refused('DELETE FROM gss_public_generation_pin', frozen)
        self.refused("INSERT INTO gss_public_generation_pin(singleton, generation) VALUES (false, '%s')" % OTHER, frozen)
        self.refused('TRUNCATE gss_public_generation_pin', frozen)
        self.sql(self.scoped, 'UPDATE gss_public_generation_pin SET generation=generation')  # a no-op passes
        self.assertEqual(self.pin(), PARENT)
        # The row: never deleted, truncated or inserted; a frozen tuple never changes; freezing again is refused.
        self.refused('DELETE FROM publication_freeze', 'publication_freeze is one seeded row: DELETE refused')
        self.refused('TRUNCATE publication_freeze', 'publication_freeze is one seeded row: TRUNCATE refused')
        self.refused('INSERT INTO publication_freeze(singleton, frozen) VALUES (true, false)', 'INSERT refused')
        self.refused("UPDATE publication_freeze SET current_etag='%s'" % ('0' * 32), 'a frozen publication tuple never changes')
        with self.assertRaisesRegex(RuntimeError, 'was not set'):
            self.freeze()

    def test_freeze_must_name_the_pinned_generation(self):
        self.refused("UPDATE publication_freeze SET frozen=true, frozen_at=now(), current_etag='%s', generation='%s'"
                     % ('0' * 32, OTHER), 'publication freeze must name the pinned generation')
        self.refused("UPDATE publication_freeze SET frozen=true, generation='%s'" % PARENT, 'violates check constraint')

    def test_a_missing_freeze_row_freezes_the_publisher_and_the_pin(self):
        self.sql(self.scoped, 'ALTER TABLE publication_freeze DISABLE TRIGGER publication_freeze_rows; DELETE FROM publication_freeze;'
                 ' ALTER TABLE publication_freeze ENABLE ALWAYS TRIGGER publication_freeze_rows')
        self.assertEqual(self.publish_swap(), gss.FROZEN)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.refused("UPDATE gss_public_generation_pin SET generation='%s'" % OTHER, 'freeze row is missing')

    def test_an_unreadable_freeze_row_freezes_the_publisher_and_the_pin(self):
        self.sql(self.scoped, 'ALTER TABLE publication_freeze RENAME TO publication_freeze_gone')
        self.assertEqual(self.publish_swap(), gss.FROZEN)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.refused("UPDATE gss_public_generation_pin SET generation='%s'" % OTHER, 'publication_freeze')

    def test_an_unfrozen_row_admits_the_publisher(self):
        self.assertEqual(self.publish_swap(), 0)
        self.assertEqual(self.store.state(), (CANDIDATE, CANDIDATE))


if __name__ == '__main__':
    unittest.main()
