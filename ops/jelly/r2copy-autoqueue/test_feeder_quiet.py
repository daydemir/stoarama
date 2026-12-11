# /usr/bin/python3 -B ops/jelly/r2copy-autoqueue/test_feeder_quiet.py
# Offline tests for the read-only pause proof. launchctl, lsof, pgrep and every
# file are replaced by fakes: nothing here touches a live service, a process or
# the real finish lane.
import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import plistlib
import tempfile
import unittest
import unittest.mock

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('feeder_quiet', HERE / 'feeder_quiet.py')
fq = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fq)

RAW_LABEL = 'com.stoarama.r2copy-autoqueue'
SERVED_LABEL = 'com.stoarama.served-autoqueue'
DOMAIN = 'gui/501'

RAW_ARGS = ['/Users/jelly/stoarama-finish-eae77803-v5-v3/install/with-env', '/usr/bin/python3',
            '-I', '-B', '/Users/jelly/stoarama-r2copy-autoqueue/autoqueue.py',
            '/Users/jelly/stoarama-r2copy-autoqueue']
SERVED_ARGS = ['/Users/jelly/stoarama-finish-eae77803-v5-v3/install/with-env',
               '/Users/jelly/stoarama-served-autoqueue/stoaramactl',
               'nas-r2-copy', 'queue-served', '--apply']


def plist_bytes(label, arguments, interval):
    return plistlib.dumps({'Label': label, 'ProgramArguments': arguments,
                           'StartInterval': interval, 'RunAtLoad': False,
                           'WorkingDirectory': '/Users/jelly/x'})


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)
        self.raw_plist = self.dir / 'raw.plist'
        self.served_plist = self.dir / 'served.plist'
        self.raw_script = self.dir / 'autoqueue.py'
        self.raw_bin = self.dir / 'stoaramactl'
        self.served_bin = self.dir / 'stoaramactl-served'
        install = self.dir / 'install'
        install.mkdir()
        self.with_env = install / 'with-env'
        raw_args = [str(self.with_env)] + RAW_ARGS[1:]
        served_args = [str(self.with_env)] + SERVED_ARGS[1:]
        self.raw_args, self.served_args = raw_args, served_args
        self.raw_plist.write_bytes(plist_bytes(RAW_LABEL, raw_args, 300))
        self.served_plist.write_bytes(plist_bytes(SERVED_LABEL, served_args, 3600))
        self.raw_script.write_text('# raw feeder\n')
        self.raw_bin.write_text('# cli\n')
        self.served_bin.write_text('# served cli\n')
        self.with_env.write_text('# shim\n')
        self.lock = self.dir / 'autoqueue.lock'
        self.lock.write_text('')
        self.finish = self.dir / 'finish-state'
        self.finish.mkdir()
        (self.finish / 'admission.json').write_text(json.dumps(
            {'failed': True, 'recovery_required': False, 'active': {}}))
        (self.finish / 'recovery.json').write_text(json.dumps({'problems': 1}))
        (self.finish / 'status.json').write_text(json.dumps(
            {'schema': 'stoarama.finish-status.v1', 'stop_reason': 'copy_mismatch_latched'}))
        self.log = self.finish / 'recovery.log'
        self.log.write_text('starting\nfinish admission_latched\n')
        self.binding = {
            'schema': fq.SCHEMA,
            'domain': DOMAIN,
            'labels': [self.label(RAW_LABEL, self.raw_plist, 300, self.raw_args,
                                  [self.with_env, self.raw_script, self.raw_bin]),
                       self.label(SERVED_LABEL, self.served_plist, 3600, self.served_args,
                                  [self.with_env, self.served_bin])],
            'lock': {'path': str(self.lock)},
            'finish_state': {
                'path': str(self.finish),
                'files': [self.finish_file('admission.json'),
                          self.finish_file('recovery.json'),
                          self.finish_file('status.json')],
                'recovery_log': {'path': str(self.log), 'last_line': fq.FINISH_LATCH_LINE},
            },
        }
        self.binding_path = self.dir / 'pause-binding.json'
        self.binding_path.write_text(json.dumps(self.binding))
        self.calls = []

    def label(self, name, plist, interval, arguments, artifacts):
        return {'label': name, 'plist': str(plist),
                'plist_sha256': hashlib.sha256(plist.read_bytes()).hexdigest(),
                'interval': interval, 'run_at_load': False, 'program_arguments': arguments,
                'artifacts': [{'path': str(path),
                               'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}
                              for path in artifacts]}

    def finish_file(self, name):
        path = self.finish / name
        return {'name': name, 'sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
                'mtime_ns': path.stat().st_mtime_ns}

    # A fake launchd: exact absent label text, disabled overrides, no holders.
    def fake_run(self, failures=None):
        failures = failures or {}

        def fake(argv, timeout=15):
            self.calls.append(list(argv))
            key = ' '.join(argv)
            if key in failures:
                return failures[key]
            for prefix, outcome in failures.items():
                if prefix.split() == argv[:len(prefix.split())]:
                    return outcome
            if argv[0].endswith('pgrep'):
                return result(argv, 1, '', '')
            if argv[:2] == ['/bin/launchctl', 'print']:
                label = argv[2].split('/')[-1]
                return result(argv, 113, '', 'Bad request.\n'
                              f'Could not find service "{label}" in domain for user gui: 501\n')
            if argv[:2] == ['/bin/launchctl', 'print-disabled']:
                lines = '\n'.join(f'\t"{name}" => disabled'
                                   for name in (RAW_LABEL, SERVED_LABEL))
                return result(argv, 0, 'disabled services = {\n' + lines + '\n}\n', '')
            if argv[0].endswith('lsof'):
                return result(argv, 1, '', '')
            raise AssertionError('unexpected command: ' + key)
        def run(argv, timeout=15, text=True):
            answer = fake(argv, timeout)
            if not text:
                return result(argv, answer.returncode, answer.stdout.encode(), answer.stderr.encode())
            return answer
        return run

    def patch(self, **over):
        patches = {'run': self.fake_run(over.pop('failures', None))}
        patches.update(over)
        for name, value in patches.items():
            patch = unittest.mock.patch.object(fq, name, value)
            patch.start()
            self.addCleanup(patch.stop)


def result(argv, code, stdout, stderr):
    return unittest.mock.Mock(returncode=code, stdout=stdout, stderr=stderr, args=argv)


class Binding(Base):
    def test_binding_loads_with_exact_fact(self):
        loaded = fq.load_binding(str(self.binding_path))
        self.assertEqual(loaded['raw'], RAW_LABEL)
        self.assertEqual(loaded['served'], SERVED_LABEL)
        self.assertEqual(len(loaded['sha256']), 64)

    def test_missing_binding_refuses(self):
        with self.assertRaises(fq.Refused) as caught:
            fq.load_binding(str(self.dir / 'nope.json'))
        self.assertEqual(caught.exception.code, 'binding_unavailable')

    def refused(self, mutate):
        data = json.loads(json.dumps(self.binding))
        mutate(data)
        (self.binding_path).write_text(json.dumps(data))
        with self.assertRaises(fq.Refused) as caught:
            fq.load_binding(str(self.binding_path))
        return caught.exception.code

    def test_malformed_bindings_refuse(self):
        cases = [
            lambda d: d.update(schema='x'),
            lambda d: d.update(domain='user/501'),
            lambda d: d.update(labels=d['labels'][:1]),
            lambda d: d['labels'][0].update(plist='relative.plist'),
            lambda d: d['labels'][0].update(plist_sha256='0' * 63),
            lambda d: d['labels'][0].update(run_at_load=True),
            lambda d: d['labels'][0].update(program_arguments=[]),
            lambda d: d['labels'][0]['program_arguments'].__setitem__(0, '/bin/sh'),
            lambda d: d['labels'][0].update(artifacts=[]),
            lambda d: d['labels'][0]['artifacts'][0].update(sha256='nope'),
            lambda d: d.update(lock={'path': 'relative'}),
            lambda d: d['finish_state'].update(files=d['finish_state']['files'][:2]),
            lambda d: d['finish_state']['files'][0].update(name='other.json'),
            lambda d: d['finish_state']['files'][0].update(mtime_ns=0),
            lambda d: d['finish_state']['recovery_log'].update(last_line='finish open'),
            # The exact two labels only: no rename and no third/duplicate name.
            lambda d: d['labels'][0].update(label='com.stoarama.other'),
        ]
        for n, mutate in enumerate(cases):
            with self.subTest(case=n):
                self.assertEqual(self.refused(mutate), 'binding_invalid')

    def test_each_label_refuses_a_wrong_interval(self):
        # Every interval is fixed by its own label, never by list order.
        for mutate in (
                lambda d: d['labels'][0].update(interval=600),
                lambda d: d['labels'][0].update(interval=3600),
                lambda d: d['labels'][1].update(interval=300),
                lambda d: [label.update(interval=300) for label in d['labels']],
                lambda d: [label.update(interval=3600) for label in d['labels']]):
            with self.subTest():
                self.assertEqual(self.refused(mutate), 'binding_interval')

    def test_duplicate_label_refuses(self):
        data = json.loads(json.dumps(self.binding))
        data['labels'][1]['label'] = data['labels'][0]['label']
        (self.binding_path).write_text(json.dumps(data))
        with self.assertRaises(fq.Refused) as caught:
            fq.load_binding(str(self.binding_path))
        self.assertEqual(caught.exception.code, 'binding_duplicate_label')

    def test_both_documented_intervals_are_required(self):
        data = json.loads(json.dumps(self.binding))
        for label in data['labels']:
            label['interval'] = 300
        self.binding_path.write_text(json.dumps(data))
        with self.assertRaises(fq.Refused) as caught:
            fq.load_binding(str(self.binding_path))
        self.assertEqual(caught.exception.code, 'binding_interval')


class ProcessCheck(Base):
    def test_pgrep_exact_name_absent_is_the_only_pass(self):
        self.patch()
        self.assertEqual(fq.process_absent(), {'rc': 1, 'absent': True})
        self.assertEqual(self.calls, [['/usr/bin/pgrep', '-x', 'stoaramactl']])

    def test_no_pgrep_f_or_l_or_command_line_reads(self):
        self.patch()
        fq.process_absent()
        joined = ' '.join(' '.join(call) for call in self.calls)
        self.assertNotIn(' -f', joined)
        self.assertNotIn(' -l', joined)
        self.assertNotIn('ps', joined)
        self.assertNotIn('command', joined)

    def test_running_process_refuses(self):
        self.patch(failures={'/usr/bin/pgrep -x stoaramactl':
                             result([], 0, '12345\n', '')})
        with self.assertRaises(fq.Refused) as caught:
            fq.process_absent()
        self.assertEqual(caught.exception.code, 'proc_still_running')

    def test_unexpected_pgrep_code_refuses(self):
        self.patch(failures={'/usr/bin/pgrep -x stoaramactl':
                             result([], 3, '', 'permission denied')})
        with self.assertRaises(fq.Refused) as caught:
            fq.process_absent()
        self.assertEqual(caught.exception.code, 'proc_check_failed')


class Labels(Base):
    def test_absent_label_requires_exact_code_and_text(self):
        self.patch()
        self.assertEqual(fq.label_absent(RAW_LABEL, DOMAIN, 501), {'rc': 113, 'absent': True})

    def test_loaded_label_refuses(self):
        self.patch(failures={f'/bin/launchctl print {DOMAIN}/{RAW_LABEL}':
                             result([], 0, 'path = ...\n', '')})
        with self.assertRaises(fq.Refused) as caught:
            fq.label_absent(RAW_LABEL, DOMAIN, 501)
        self.assertEqual(caught.exception.code, 'label_still_loaded')

    def test_permission_failure_is_never_treated_as_absent(self):
        self.patch(failures={f'/bin/launchctl print {DOMAIN}/{RAW_LABEL}':
                             result([], 113, '', 'Operation not permitted\n')})
        with self.assertRaises(fq.Refused) as caught:
            fq.label_absent(RAW_LABEL, DOMAIN, 501)
        self.assertEqual(caught.exception.code, 'label_absent_text_differs')

    def test_wrong_exact_absent_text_refuses(self):
        self.patch(failures={f'/bin/launchctl print {DOMAIN}/{RAW_LABEL}':
                             result([], 113, '', 'Could not find service "' + RAW_LABEL
                                    + '" in domain for user gui: 502\n')})
        with self.assertRaises(fq.Refused) as caught:
            fq.label_absent(RAW_LABEL, DOMAIN, 501)
        self.assertEqual(caught.exception.code, 'label_absent_text_differs')

    def test_single_line_absent_answer_without_prefix_also_passes(self):
        self.patch(failures={f'/bin/launchctl print {DOMAIN}/{RAW_LABEL}':
                             result([], 113, '', 'Could not find service "' + RAW_LABEL
                                    + '" in domain for user gui: 501\n')})
        self.assertEqual(fq.label_absent(RAW_LABEL, DOMAIN, 501), {'rc': 113, 'absent': True})

    def test_absent_crlf_is_not_the_exact_native_bytes(self):
        self.patch(failures={f'/bin/launchctl print {DOMAIN}/{RAW_LABEL}':
                             result([], 113, '', 'Could not find service "' + RAW_LABEL
                                    + '" in domain for user gui: 501\r\n')})
        with self.assertRaises(fq.Refused) as caught:
            fq.label_absent(RAW_LABEL, DOMAIN, 501)
        self.assertEqual(caught.exception.code, 'label_absent_text_differs')

    def test_other_stderr_prefix_refuses(self):
        self.patch(failures={f'/bin/launchctl print {DOMAIN}/{RAW_LABEL}':
                             result([], 113, '', 'Bootstrap failed: 5: Input/output error\n'
                                    'Could not find service "' + RAW_LABEL
                                    + '" in domain for user gui: 501\n')})
        with self.assertRaises(fq.Refused) as caught:
            fq.label_absent(RAW_LABEL, DOMAIN, 501)
        self.assertEqual(caught.exception.code, 'label_absent_text_differs')

    def test_nonempty_stdout_on_absent_code_refuses(self):
        self.patch(failures={f'/bin/launchctl print {DOMAIN}/{RAW_LABEL}':
                             result([], 113, 'leak\n', '')})
        with self.assertRaises(fq.Refused) as caught:
            fq.label_absent(RAW_LABEL, DOMAIN, 501)
        self.assertEqual(caught.exception.code, 'label_output_unexpected')

    def test_duplicate_disabled_lines_refuse_instead_of_last_wins(self):
        lines = (f'\t"{RAW_LABEL}" => disabled\n\t"{RAW_LABEL}" => enabled\n'
                 f'\t"{SERVED_LABEL}" => disabled')
        output = 'disabled services = {\n' + lines + '\n}\n'
        self.patch(failures={'/bin/launchctl print-disabled gui/501':
                             result([], 0, output, '')})
        with self.assertRaises(fq.Refused) as caught:
            fq.labels_disabled({RAW_LABEL, SERVED_LABEL}, DOMAIN)
        self.assertEqual(caught.exception.code, 'label_disabled_duplicate')

    def test_duplicate_lines_both_disabled_still_refuse(self):
        lines = (f'\t"{RAW_LABEL}" => disabled\n\t"{RAW_LABEL}" => disabled\n'
                 f'\t"{SERVED_LABEL}" => disabled')
        output = 'disabled services = {\n' + lines + '\n}\n'
        self.patch(failures={'/bin/launchctl print-disabled gui/501':
                             result([], 0, output, '')})
        with self.assertRaises(fq.Refused) as caught:
            fq.labels_disabled({RAW_LABEL, SERVED_LABEL}, DOMAIN)
        self.assertEqual(caught.exception.code, 'label_disabled_duplicate')

    def test_label_output_must_be_exact_bytes_and_one_final_newline(self):
        exact = ('Bad request.\nCould not find service "' + RAW_LABEL
                 + '" in domain for user gui: 501\n')
        for stderr, ok in (
                (exact, True),
                ('Could not find service "' + RAW_LABEL + '" in domain for user gui: 501\n', True),
                # No final newline, an extra blank line, or extra chatty text.
                ('Could not find service "' + RAW_LABEL + '" in domain for user gui: 501', False),
                (exact + '\n', False),
                ('\n' + exact, False),
                ('Bad request.\n\nCould not find service "' + RAW_LABEL
                 + '" in domain for user gui: 501\n', False),
                (exact + 'extra text\n', False)):
            with self.subTest(stderr=stderr):
                self.patch(failures={f'/bin/launchctl print {DOMAIN}/{RAW_LABEL}':
                                     result([], 113, '', stderr)})
                if ok:
                    self.assertEqual(fq.label_absent(RAW_LABEL, DOMAIN, 501),
                                     {'rc': 113, 'absent': True})
                else:
                    with self.assertRaises(fq.Refused) as caught:
                        fq.label_absent(RAW_LABEL, DOMAIN, 501)
                    self.assertEqual(caught.exception.code, 'label_absent_text_differs')
        self.patch()
        self.assertEqual(fq.labels_disabled({RAW_LABEL, SERVED_LABEL}, DOMAIN),
                         {RAW_LABEL: 'disabled', SERVED_LABEL: 'disabled'})

    def test_enabled_or_missing_flag_refuses(self):
        output = 'disabled services = {\n\t"' + RAW_LABEL + '" => enabled\n}\n'
        self.patch(failures={'/bin/launchctl print-disabled gui/501':
                             result([], 0, output, '')})
        with self.assertRaises(fq.Refused) as caught:
            fq.labels_disabled({RAW_LABEL, SERVED_LABEL}, DOMAIN)
        self.assertEqual(caught.exception.code, 'label_not_disabled')


class Plists(Base):
    def bound(self, name=RAW_LABEL):
        return fq.load_binding(str(self.binding_path))['labels'][name]

    def test_exact_original_plist_passes(self):
        self.assertEqual(fq.plist_facts(self.bound())['interval'], 300)
        self.assertEqual(fq.plist_facts(self.bound(SERVED_LABEL))['interval'], 3600)

    def test_plist_hash_drift_refuses(self):
        self.raw_plist.write_bytes(plist_bytes(RAW_LABEL, self.raw_args, 300) + b'\n')
        with self.assertRaises(fq.Refused) as caught:
            fq.plist_facts(self.bound())
        self.assertEqual(caught.exception.code, 'plist_digest_differs')

    def test_arguments_label_and_interval_must_match(self):
        cases = [
            plist_bytes(RAW_LABEL, self.raw_args[:-1], 300),
            plist_bytes('com.stoarama.other', self.raw_args, 300),
            plist_bytes(RAW_LABEL, self.raw_args, 600),
        ]
        for body in cases:
            with self.subTest(body=body):
                self.raw_plist.write_bytes(body)
                data = json.loads(json.dumps(self.binding))
                data['labels'][0]['plist_sha256'] = hashlib.sha256(body).hexdigest()
                self.binding_path.write_text(json.dumps(data))
                with self.assertRaises(fq.Refused):
                    fq.plist_facts(self.bound())

    def test_run_at_load_true_refuses(self):
        body = plistlib.dumps({'Label': RAW_LABEL, 'ProgramArguments': self.raw_args,
                               'StartInterval': 300, 'RunAtLoad': True})
        self.raw_plist.write_bytes(body)
        data = json.loads(json.dumps(self.binding))
        data['labels'][0]['plist_sha256'] = hashlib.sha256(body).hexdigest()
        self.binding_path.write_text(json.dumps(data))
        with self.assertRaises(fq.Refused) as caught:
            fq.plist_facts(self.bound())
        self.assertEqual(caught.exception.code, 'plist_run_at_load')

    def test_artifact_digest_drift_refuses(self):
        self.raw_script.write_text('# changed\n')
        with self.assertRaises(fq.Refused) as caught:
            fq.artifact_facts(self.bound())
        self.assertEqual(caught.exception.code, 'artifact_digest_differs')

    def test_missing_artifact_refuses(self):
        self.raw_bin.unlink()
        with self.assertRaises(fq.Refused) as caught:
            fq.artifact_facts(self.bound())
        self.assertEqual(caught.exception.code, 'artifact_unavailable')


class Lock(Base):
    def test_no_holder_and_available_flock_passes(self):
        self.patch()
        self.assertEqual(fq.lock_free({'path': str(self.lock)}),
                         {'path': str(self.lock), 'holder_free': True})

    def test_absent_lock_file_also_passes(self):
        self.patch()
        self.lock.unlink()
        self.assertEqual(fq.lock_free({'path': str(self.lock)})['holder_free'], True)

    def test_reported_holder_refuses(self):
        self.patch(failures={f'/usr/sbin/lsof -t {self.lock}': result([], 0, '4242\n', '')})
        with self.assertRaises(fq.Refused) as caught:
            fq.lock_free({'path': str(self.lock)})
        self.assertEqual(caught.exception.code, 'lock_held')

    def test_actual_flock_holder_refuses(self):
        self.patch()
        with open(self.lock, 'a') as held:
            fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaises(fq.Refused) as caught:
                fq.lock_free({'path': str(self.lock)})
        self.assertEqual(caught.exception.code, 'lock_held')

    def test_lock_probe_is_read_only(self):
        self.patch()
        before = self.lock.stat()
        fq.lock_free({'path': str(self.lock)})
        after = self.lock.stat()
        self.assertEqual((before.st_size, before.st_mtime_ns),
                         (after.st_size, after.st_mtime_ns))


class Finish(Base):
    def facts(self):
        return fq.load_binding(str(self.binding_path))['finish_state']

    def test_known_latch_passes(self):
        result = fq.finish_latch(self.facts())
        self.assertEqual(result['recovery_log_last'], fq.FINISH_LATCH_LINE)
        self.assertTrue(result['active_empty'])

    def test_unlatched_admission_refuses(self):
        (self.finish / 'admission.json').write_text(json.dumps(
            {'failed': False, 'recovery_required': False, 'active': {}}))
        with self.assertRaises(fq.Refused) as caught:
            fq.finish_latch(self.facts())
        self.assertEqual(caught.exception.code, 'finish_digest_differs')

    def test_recovery_required_and_live_attempt_refuse(self):
        for body, code in (
                ({'failed': True, 'recovery_required': True, 'active': {}},
                 'finish_recovery_required'),
                ({'failed': True, 'recovery_required': False, 'active': {'tick': 'tick-1'}},
                 'finish_active_shape'),
                ({'failed': True, 'recovery_required': False,
                  'active': {'recovery': ''}}, 'finish_active_shape'),
                ({'failed': True, 'recovery_required': False,
                  'active': {'recovery': 'x', 'tick': 'y'}}, 'finish_active_shape')):
            with self.subTest(code=code):
                raw = json.dumps(body).encode()
                (self.finish / 'admission.json').write_bytes(raw)
                data = json.loads(json.dumps(self.binding))
                data['finish_state']['files'][0]['sha256'] = hashlib.sha256(raw).hexdigest()
                data['finish_state']['files'][0]['mtime_ns'] = (
                    self.finish / 'admission.json').stat().st_mtime_ns
                self.binding_path.write_text(json.dumps(data))
                with self.assertRaises(fq.Refused) as caught:
                    fq.finish_latch(self.facts())
                self.assertEqual(caught.exception.code, code)

    def test_actual_stale_recovery_marker_is_accepted_not_repaired(self):
        # The real Jelly admission keeps one old `recovery` marker string and
        # failed=true. The checker accepts and reports it; it never clears it.
        marker = 'old recovery marker 2026-11-18T19:11:22Z'
        raw = json.dumps({'failed': True, 'recovery_required': False,
                          'active': {'recovery': marker}}).encode()
        (self.finish / 'admission.json').write_bytes(raw)
        data = json.loads(json.dumps(self.binding))
        data['finish_state']['files'][0]['sha256'] = hashlib.sha256(raw).hexdigest()
        data['finish_state']['files'][0]['mtime_ns'] = 1795864977316926188
        os.utime(self.finish / 'admission.json',
                 ns=(1795864977316926188, 1795864977316926188))
        data['finish_state']['files'][0]['mtime_ns'] = (
            self.finish / 'admission.json').stat().st_mtime_ns
        self.binding_path.write_text(json.dumps(data))
        facts = fq.finish_latch(self.facts())
        self.assertTrue(facts['failed'])
        self.assertFalse(facts['active_empty'])
        self.assertEqual(facts['active_count'], 1)
        self.assertTrue(facts['active_recovery'])
        self.assertNotIn(marker, json.dumps(facts))
        self.assertEqual((self.finish / 'admission.json').read_bytes(), raw)

    def test_log_last_line_and_mtime_drift_refuse(self):
        self.log.write_text('finish admission_latched\nfinish still running\n')
        with self.assertRaises(fq.Refused) as caught:
            fq.finish_latch(self.facts())
        self.assertEqual(caught.exception.code, 'finish_log_line_differs')

    def test_mtime_drift_refuses(self):
        data = json.loads(json.dumps(self.binding))
        data['finish_state']['files'][1]['mtime_ns'] += 1
        self.binding_path.write_text(json.dumps(data))
        with self.assertRaises(fq.Refused) as caught:
            fq.finish_latch(self.facts())
        self.assertEqual(caught.exception.code, 'finish_mtime_differs')

    def test_no_loaded_job_output_is_read(self):
        # The finish lane's own tick results are never opened; only the three
        # named state files and the recovery log are.
        opened = []
        real_open = open

        def tracking_open(path, *args, **kwargs):
            opened.append(str(path))
            return real_open(path, *args, **kwargs)
        with unittest.mock.patch('builtins.open', tracking_open):
            fq.finish_latch(self.facts())
        self.assertTrue(all('tick-' not in path for path in opened))


class Proof(Base):
    def setUp(self):
        super().setUp()
        self.patch()

    def check(self, output=None):
        return fq.check_paused(str(self.binding_path), output or str(self.dir / 'proof.json'))

    def test_check_paused_publishes_exact_typed_proof(self):
        result = self.check()
        self.assertTrue(result['paused'])
        proof = json.loads((self.dir / 'proof.json').read_text())
        self.assertEqual(proof['schema'], fq.PROOF_SCHEMA)
        self.assertEqual(proof['binding_sha256'], result['binding_sha256'])
        self.assertEqual(sorted(proof['state']),
                         ['artifacts', 'disabled', 'finish', 'labels', 'lock', 'plists', 'process'])
        self.assertEqual(hashlib.sha256((self.dir / 'proof.json').read_bytes()).hexdigest(),
                         result['proof_sha256'])

    def test_proof_is_never_overwritten(self):
        self.check()
        with self.assertRaises(FileExistsError):
            self.check()

    def test_verify_proof_rechecks_the_same_state(self):
        result = self.check()
        again = fq.verify_proof(str(self.dir / 'proof.json'), result['proof_sha256'],
                                str(self.binding_path))
        self.assertTrue(again['verified'])

    def test_verify_proof_detects_a_changed_fact(self):
        result = self.check()
        self.raw_script.write_text('# changed\n')
        data = json.loads(json.dumps(self.binding))
        data['labels'][0]['artifacts'][1]['sha256'] = hashlib.sha256(b'# changed\n').hexdigest()
        self.binding_path.write_text(json.dumps(data))
        with self.assertRaises(fq.Refused) as caught:
            fq.verify_proof(str(self.dir / 'proof.json'), result['proof_sha256'],
                            str(self.binding_path))
        self.assertIn(caught.exception.code, ('proof_binding_differs', 'artifact_digest_differs'))

    def test_verify_proof_detects_drift_with_the_same_binding(self):
        result = self.check()
        self.raw_bin.write_text('# tampered\n')
        data = json.loads(json.dumps(self.binding))
        # Bump only the recorded artifact hash so the binding digest itself is
        # what changed; the proof is still bound to the old binding.
        with self.assertRaises(fq.Refused) as caught:
            data['labels'][0]['artifacts'][2]['sha256'] = hashlib.sha256(
                self.raw_bin.read_bytes()).hexdigest()
            self.binding_path.write_text(json.dumps(data))
            fq.verify_proof(str(self.dir / 'proof.json'), result['proof_sha256'],
                            str(self.binding_path))
        self.assertEqual(caught.exception.code, 'proof_binding_differs')

    def test_parent_fsync_failure_refuses_instead_of_ignoring(self):
        real_open = os.open

        def fake_open(path, flags, *args):
            if flags == os.O_RDONLY:
                raise OSError('dir gone')
            return real_open(path, flags, *args)
        with unittest.mock.patch.object(fq.os, 'open', fake_open):
            with self.assertRaises(fq.Refused) as caught:
                fq.publish(str(self.dir / 'proof.json'), b'{}\n')
        self.assertEqual(caught.exception.code, 'proof_parent_unavailable')

    def test_parent_fsync_error_refuses(self):
        real_open, real_fsync = os.open, os.fsync
        seen = []

        def fake_fsync(fd):
            real_fsync(fd)
            seen.append(fd)
            if len(seen) > 1:  # the directory fsync, not the file's own
                raise OSError('fsync failed')
        with unittest.mock.patch.object(fq.os, 'open', real_open), \
             unittest.mock.patch.object(fq.os, 'fsync', fake_fsync):
            with self.assertRaises(fq.Refused) as caught:
                fq.publish(str(self.dir / 'proof.json'), b'{}\n')
        self.assertEqual(caught.exception.code, 'proof_parent_fsync_failed')

    def test_wrong_proof_digest_refuses(self):
        result = self.check()
        with self.assertRaises(fq.Refused) as caught:
            fq.verify_proof(str(self.dir / 'proof.json'), '0' * 64, str(self.binding_path))
        self.assertEqual(caught.exception.code, 'proof_digest_differs')

    def cli(self, argv):
        with unittest.mock.patch('sys.stdout'):
            return fq.main(argv)

    def test_cli_success_and_refusal_exit_codes(self):
        out = str(self.dir / 'cli-proof.json')
        self.assertEqual(self.cli(['--check-paused', '--binding', str(self.binding_path),
                                   '--output', out]), 0)
        digest = hashlib.sha256(Path(out).read_bytes()).hexdigest()
        self.assertEqual(self.cli(['--verify-proof', out, '--sha256', digest,
                                   '--binding', str(self.binding_path)]), 0)
        self.assertEqual(self.cli(['--verify-proof', out, '--sha256', '0' * 64,
                                   '--binding', str(self.binding_path)]), 1)
        self.assertEqual(self.cli([]), 1)
        self.assertEqual(self.cli(['--check-paused', '--binding', str(self.binding_path)]), 1)

    def test_arguments_are_exclusive(self):
        self.assertEqual(self.cli(['--check-paused', '--verify-proof', 'x', '--binding', 'b',
                                   '--output', 'o']), 1)

    def test_checker_never_mutates_launchd_or_signals(self):
        source = (HERE / 'feeder_quiet.py').read_text()
        for verb in ('launchctl bootout', 'launchctl bootstrap', 'launchctl enable',
                     'launchctl disable', 'kill', 'os.unlink', 'pgrep -f', 'pgrep -l'):
            self.assertNotIn(verb, source)
        self.cli(['--check-paused', '--binding', str(self.binding_path),
                  '--output', str(self.dir / 'verbs.json')])
        disabled = [call for call in self.calls if call[1:2] in (['enable'], ['disable'])]
        self.assertEqual(disabled, [])


if __name__ == '__main__':
    unittest.main()
