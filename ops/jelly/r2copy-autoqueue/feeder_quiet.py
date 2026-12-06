#!/usr/bin/env python3
"""Read-only proof that both NAS feeder jobs are paused, then recheck it.

This file never enables, disables, bootstraps or boots out a service, never
signals a process and never writes into a running job's directory. It only
reads: launchd's own labels and disabled flags, the installed plists and
artifacts, the feeder's advisory-lock file, and the finish lane's latch.

    feeder_quiet.py --check-paused --binding FILE --output PROOF
    feeder_quiet.py --verify-proof PROOF --sha256 HEX --binding FILE

The operator boundary is manual and reviewed: a human stops the two launchd
jobs and disables them, then this checker records the typed facts and prints
only a state. Any unexpected launchd/permission answer, a loaded job, a live
stoaramactl, a held lock, a drifted artifact or an unlatched finish lane
refuses the proof: it never guesses and never repairs.

Process checks never use process names, filters or command lines. The only
process-identity read is `pgrep -x stoaramactl`, whose empty stdout and exit 1
prove that no executable of exactly that name is running.
"""
import argparse
import datetime
import fcntl
import hashlib
import json
import os
import plistlib
import re
import subprocess

SCHEMA = 'stoarama.feeder-pause.v1'
PROOF_SCHEMA = 'stoarama.feeder-pause-proof.v1'
HEX64 = re.compile(r'[a-f0-9]{64}')
ABSENT_RC = 113
NO_PROCESS_RC = 1
NO_HOLDER_RC = 1
FINISH_LATCH_LINE = 'finish admission_latched'
FINISH_FILES = ['admission.json', 'recovery.json', 'status.json']
# The two exact labels and their exact intervals. Nothing is inferred by
# position, digest or interval ordering.
RAW_LABEL = 'com.stoarama.r2copy-autoqueue'
SERVED_LABEL = 'com.stoarama.served-autoqueue'
LABELS = {RAW_LABEL: 300, SERVED_LABEL: 3600}


class Refused(Exception):
    """One typed refusal. Nothing free-form is ever emitted."""

    def __init__(self, code, detail=None):
        super().__init__(code)
        self.code = code
        self.detail = detail or {}

    def record(self):
        record = {'paused': False, 'code': self.code}
        for key in sorted(self.detail):
            value = self.detail[key]
            if type(value) in (bool, int):
                record[key] = value
        return record


def digest_bytes(raw):
    return hashlib.sha256(raw).hexdigest()


def digest_file(path):
    value = hashlib.sha256()
    with open(path, 'rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            value.update(block)
    return value.hexdigest()


def require(ok, code, detail=None):
    if not ok:
        raise Refused(code, detail)


def run(argv, timeout=15, text=True):
    return subprocess.run(argv, capture_output=True, text=text, timeout=timeout)


# --- the operator-supplied binding --------------------------------------

def load_binding(path):
    """Read the exact reviewed pause binding and refuse anything malformed."""
    try:
        with open(path, 'rb') as source:
            raw = source.read()
    except OSError:
        raise Refused('binding_unavailable') from None
    require(len(raw) <= 64 * 1024, 'binding_oversize')
    try:
        data = json.loads(raw)
    except ValueError:
        raise Refused('binding_invalid') from None
    record = validate_binding(data)
    record['sha256'] = digest_bytes(raw)
    record['path'] = os.path.abspath(path)
    return record


def artifact_record(data):
    require(isinstance(data, dict), 'binding_invalid')
    require(isinstance(data.get('path'), str) and os.path.isabs(data['path']), 'binding_invalid')
    require(isinstance(data.get('sha256'), str) and bool(HEX64.fullmatch(data['sha256'])),
            'binding_invalid')
    return {'path': data['path'], 'sha256': data['sha256']}


def active_is_empty(admission):
    return admission.get('active') == {}


def active_is_recovery(admission):
    active = admission.get('active')
    return (isinstance(active, dict) and set(active) == {'recovery'}
            and isinstance(active['recovery'], str) and bool(active['recovery']))


def active_admission_shape(active):
    """`{}` or exactly {'recovery': <nonempty str>}; nothing else."""
    if active == {}:
        return True
    return (isinstance(active, dict) and set(active) == {'recovery'}
            and isinstance(active['recovery'], str) and bool(active['recovery']))


def validate_binding(data):
    require(isinstance(data, dict), 'binding_invalid')
    require(data.get('schema') == SCHEMA, 'binding_invalid')
    domain = data.get('domain')
    require(isinstance(domain, str) and bool(re.fullmatch(r'gui/[1-9]\d*', domain)), 'binding_invalid')
    labels = data.get('labels')
    require(isinstance(labels, list) and len(labels) == 2, 'binding_invalid')
    bound = {}
    for label in labels:
        require(isinstance(label, dict), 'binding_invalid')
        name = label.get('label')
        # The exact two reviewed labels, each with its own exact interval.
        require(name in LABELS, 'binding_invalid')
        require(name not in bound, 'binding_duplicate_label')
        require(isinstance(label.get('plist'), str) and os.path.isabs(label['plist']), 'binding_invalid')
        require(isinstance(label.get('plist_sha256'), str) and bool(HEX64.fullmatch(label['plist_sha256'])),
                'binding_invalid')
        require(label.get('interval') == LABELS[name], 'binding_interval')
        require(label.get('run_at_load') is False, 'binding_invalid')
        arguments = label.get('program_arguments')
        require(isinstance(arguments, list) and arguments
                and all(isinstance(a, str) and a for a in arguments), 'binding_invalid')
        require(arguments[0].endswith('/install/with-env'), 'binding_invalid')
        artifacts = label.get('artifacts')
        require(isinstance(artifacts, list) and artifacts, 'binding_invalid')
        bound[name] = {'label': name, 'plist': label['plist'], 'plist_sha256': label['plist_sha256'],
                       'interval': label['interval'], 'run_at_load': False,
                       'program_arguments': list(arguments),
                       'artifacts': [artifact_record(item) for item in artifacts]}
    require(set(bound) == set(LABELS), 'binding_invalid')
    raw_label = bound[RAW_LABEL]
    served_label = bound[SERVED_LABEL]
    require(any(arg.endswith('/autoqueue.py') for arg in raw_label['program_arguments']),
            'binding_invalid')
    tail = served_label['program_arguments']
    require(tail[-3:] == ['nas-r2-copy', 'queue-served', '--apply'], 'binding_invalid')
    require(tail[1].endswith('/stoaramactl'), 'binding_invalid')
    lock = data.get('lock')
    require(isinstance(lock, dict) and isinstance(lock.get('path'), str)
            and os.path.isabs(lock['path']), 'binding_invalid')
    finish = data.get('finish_state')
    require(isinstance(finish, dict) and isinstance(finish.get('path'), str)
            and os.path.isabs(finish['path']), 'binding_invalid')
    files = finish.get('files')
    require(isinstance(files, list) and len(files) == 3, 'binding_invalid')
    checked = []
    for item in files:
        require(isinstance(item, dict), 'binding_invalid')
        require(item.get('name') in FINISH_FILES, 'binding_invalid')
        require(isinstance(item.get('sha256'), str) and bool(HEX64.fullmatch(item['sha256'])),
                'binding_invalid')
        require(type(item.get('mtime_ns')) is int and item['mtime_ns'] > 0, 'binding_invalid')
        checked.append({'name': item['name'], 'sha256': item['sha256'], 'mtime_ns': item['mtime_ns']})
    require(sorted(item['name'] for item in checked) == sorted(FINISH_FILES), 'binding_invalid')
    log = finish.get('recovery_log')
    require(isinstance(log, dict) and isinstance(log.get('path'), str)
            and os.path.isabs(log['path']), 'binding_invalid')
    require(log.get('last_line') == FINISH_LATCH_LINE, 'binding_invalid')
    return {'schema': SCHEMA, 'domain': domain, 'uid': int(domain.split('/')[1]),
            'labels': bound, 'raw': raw_label['label'], 'served': served_label['label'],
            'lock': {'path': lock['path']},
            'finish_state': {'path': finish['path'], 'files': checked,
                             'recovery_log': {'path': log['path'],
                                              'last_line': FINISH_LATCH_LINE}}}


# --- read-only live facts -----------------------------------------------

def process_absent():
    """No executable named exactly stoaramactl may be running."""
    try:
        result = run(['/usr/bin/pgrep', '-x', 'stoaramactl'])
    except (OSError, subprocess.SubprocessError):
        raise Refused('proc_check_unavailable') from None
    require(result.returncode == NO_PROCESS_RC and result.stdout == '',
            'proc_still_running' if result.returncode == 0 else 'proc_check_failed',
            {'rc': int(result.returncode)})
    return {'rc': NO_PROCESS_RC, 'absent': True}


def label_absent(label, domain, uid):
    """The unloaded label answers exactly code 113, no stdout, and one exact
    stderr message (optionally behind launchctl's own 'Bad request.' line),
    ending in one newline and nothing else.

    A permission error, a loaded label, extra blank text or another exit code
    refuses: absence is proven by that exact answer, never inferred.
    """
    try:
        result = run(['/bin/launchctl', 'print', f'{domain}/{label}'], text=False)
    except (OSError, subprocess.SubprocessError):
        raise Refused('label_check_unavailable') from None
    require(result.returncode == ABSENT_RC,
            'label_still_loaded' if result.returncode == 0 else 'label_check_failed',
            {'rc': int(result.returncode)})
    require(result.stdout == b'', 'label_output_unexpected')
    expected = f'Could not find service "{label}" in domain for user gui: {uid}\n'.encode()
    require(result.stderr in (expected, b'Bad request.\n' + expected), 'label_absent_text_differs')
    return {'rc': ABSENT_RC, 'absent': True}


def labels_disabled(labels, domain):
    """Both exact labels must each read back exactly one `disabled` line.

    Any duplicate line for either label refuses instead of letting the last
    one win.
    """
    try:
        result = run(['/bin/launchctl', 'print-disabled', domain])
    except (OSError, subprocess.SubprocessError):
        raise Refused('disabled_check_unavailable') from None
    require(result.returncode == 0, 'disabled_check_failed', {'rc': int(result.returncode)})
    require(len(result.stdout) <= 1024 * 1024, 'disabled_output_oversize')
    seen = {}
    for line in result.stdout.splitlines():
        match = re.fullmatch(r'\s*"([^"]+)"\s*=>\s*(\w+)\s*', line)
        if match and match.group(1) in labels:
            seen.setdefault(match.group(1), []).append(match.group(2))
    for label in labels:
        entries = seen.get(label, [])
        require(len(entries) == 1, 'label_disabled_duplicate' if entries
                else 'label_not_disabled')
        require(entries[0] == 'disabled', 'label_not_disabled')
    return {label: 'disabled' for label in sorted(labels)}


def plist_facts(bound):
    try:
        with open(bound['plist'], 'rb') as source:
            raw = source.read()
    except OSError:
        raise Refused('plist_unavailable') from None
    actual = digest_bytes(raw)
    require(actual == bound['plist_sha256'], 'plist_digest_differs', {'plist_sha256': actual})
    try:
        parsed = plistlib.loads(raw)
    except Exception:
        raise Refused('plist_invalid') from None
    require(isinstance(parsed, dict), 'plist_invalid')
    require(parsed.get('Label') == bound['label'], 'plist_label_differs')
    require(parsed.get('ProgramArguments') == bound['program_arguments'], 'plist_arguments_differ')
    require(parsed.get('StartInterval') == bound['interval'], 'plist_interval_differs')
    require(parsed.get('RunAtLoad', False) is False, 'plist_run_at_load')
    return {'plist_sha256': actual, 'label': bound['label'],
            'interval': bound['interval'], 'run_at_load': False}


def artifact_facts(bound):
    facts = {}
    for artifact in bound['artifacts']:
        try:
            actual = digest_file(artifact['path'])
        except OSError:
            raise Refused('artifact_unavailable') from None
        require(actual == artifact['sha256'], 'artifact_digest_differs', {'artifact_sha256': actual})
        facts[artifact['path']] = actual
    return facts


def lock_free(lock):
    """No holder, and an exclusive lock is free right now; read-only handle."""
    path = lock['path']
    try:
        probe = run(['/usr/sbin/lsof', '-t', path])
    except (OSError, subprocess.SubprocessError):
        raise Refused('lock_probe_unavailable') from None
    # lsof prints one PID per holder and exits 1 when none match. Exit 0 with a
    # PID is a holder; anything else is an unproven probe, never a pass.
    require(probe.returncode in (0, NO_HOLDER_RC), 'lock_probe_failed', {'rc': int(probe.returncode)})
    require(probe.stdout.strip() == '', 'lock_held')
    require(probe.returncode == NO_HOLDER_RC, 'lock_probe_failed', {'rc': int(probe.returncode)})
    try:
        handle = os.open(path, os.O_RDONLY)
    except FileNotFoundError:
        return {'path': path, 'holder_free': True}
    except OSError:
        raise Refused('lock_unavailable') from None
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Refused('lock_held') from None
    finally:
        os.close(handle)
    return {'path': path, 'holder_free': True}


def finish_latch(finish):
    base = finish['path']
    facts = {}
    contents = {}
    for item in finish['files']:
        path = os.path.join(base, item['name'])
        try:
            stat = os.stat(path)
            with open(path, 'rb') as source:
                raw = source.read()
        except OSError:
            raise Refused('finish_state_unavailable') from None
        actual = digest_bytes(raw)
        require(actual == item['sha256'], 'finish_digest_differs', {'finish_sha256': actual})
        require(stat.st_mtime_ns == item['mtime_ns'], 'finish_mtime_differs')
        contents[item['name']] = raw
        facts[item['name']] = {'sha256': actual, 'mtime_ns': stat.st_mtime_ns, 'size': stat.st_size}
    try:
        admission = json.loads(contents['admission.json'])
    except ValueError:
        raise Refused('finish_admission_invalid') from None
    require(isinstance(admission, dict), 'finish_admission_invalid')
    require(admission.get('failed') is True, 'finish_not_latched')
    require(admission.get('recovery_required') is False, 'finish_recovery_required')
    # The old accepted latch keeps `active` as `{}` or exactly one stale
    # `recovery` marker string. It is never cleared or repaired here.
    require(active_admission_shape(admission.get('active')), 'finish_active_shape')
    log = finish['recovery_log']
    try:
        with open(log['path'], 'rb') as source:
            raw = source.read()
    except OSError:
        raise Refused('finish_log_unavailable') from None
    last = b''
    for line in raw.splitlines():
        if line.strip():
            last = line.strip()
    require(last.decode('utf-8', 'replace') == FINISH_LATCH_LINE, 'finish_log_line_differs')
    empty = active_is_empty(admission)
    return {'files': facts, 'failed': True, 'recovery_required': False,
            'active_empty': empty, 'active_count': len(admission['active']),
            'active_recovery': not empty,
            'active_sha256': digest_bytes(json.dumps(admission['active'], sort_keys=True).encode()),
            'recovery_log_last': FINISH_LATCH_LINE}


def state(binding):
    names = sorted(binding['labels'])
    return {
        'process': process_absent(),
        'labels': {name: label_absent(name, binding['domain'], binding['uid']) for name in names},
        'disabled': labels_disabled(set(names), binding['domain']),
        'plists': {name: plist_facts(binding['labels'][name]) for name in names},
        'artifacts': {name: artifact_facts(binding['labels'][name]) for name in names},
        'lock': lock_free(binding['lock']),
        'finish': finish_latch(binding['finish_state']),
    }


# --- proof publication and recheck --------------------------------------

def encode(record):
    return (json.dumps(record, sort_keys=True, separators=(',', ':')) + '\n').encode()


def publish(path, payload):
    """Exclusive create, fsync the file and its directory: never overwrite.
    A parent-directory fsync failure refuses instead of pretending the proof
    is durable."""
    folder = os.path.dirname(os.path.abspath(path))
    handle = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        view = memoryview(payload)
        while view:
            written = os.write(handle, view)
            view = view[written:]
        os.fsync(handle)
    finally:
        os.close(handle)
    try:
        fd = os.open(folder, os.O_RDONLY)
    except OSError:
        raise Refused('proof_parent_unavailable') from None
    try:
        os.fsync(fd)
    except OSError:
        raise Refused('proof_parent_fsync_failed') from None
    finally:
        os.close(fd)


def timestamp():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def check_paused(binding_path, output):
    binding = load_binding(binding_path)
    observed = state(binding)
    proof = {'schema': PROOF_SCHEMA, 'paused': True, 'at': timestamp(),
             'binding_sha256': binding['sha256'], 'binding': binding['path'],
             'state': observed}
    payload = encode(proof)
    # The published bytes are exactly what --verify-proof re-hashes; the digest
    # is printed for the operator and never embedded in its own file.
    publish(output, payload)
    return {'paused': True, 'proof_sha256': digest_bytes(payload),
            'binding_sha256': binding['sha256']}


def verify_proof(proof_path, proof_sha256, binding_path):
    require(isinstance(proof_sha256, str) and bool(HEX64.fullmatch(proof_sha256)),
            'arguments_invalid')
    try:
        with open(proof_path, 'rb') as source:
            raw = source.read()
    except OSError:
        raise Refused('proof_unavailable') from None
    require(digest_bytes(raw) == proof_sha256, 'proof_digest_differs')
    try:
        proof = json.loads(raw)
    except ValueError:
        raise Refused('proof_invalid') from None
    require(isinstance(proof, dict) and proof.get('schema') == PROOF_SCHEMA, 'proof_invalid')
    require(proof.get('paused') is True, 'proof_not_paused')
    binding = load_binding(binding_path)
    require(proof.get('binding_sha256') == binding['sha256'], 'proof_binding_differs')
    require(state(binding) == proof.get('state'), 'proof_state_drift')
    return {'paused': True, 'verified': True, 'proof_sha256': proof_sha256,
            'binding_sha256': binding['sha256']}


def main(argv=None):
    parser = argparse.ArgumentParser(description='read-only paused feeder proof')
    parser.add_argument('--check-paused', action='store_true')
    parser.add_argument('--verify-proof')
    parser.add_argument('--sha256')
    parser.add_argument('--binding')
    parser.add_argument('--output')
    args = parser.parse_args(argv)
    try:
        if args.check_paused:
            require(args.binding and args.output and not args.verify_proof
                    and not args.sha256, 'arguments_invalid')
            print(json.dumps(check_paused(args.binding, args.output), sort_keys=True))
            return 0
        if args.verify_proof:
            require(args.binding and args.sha256 and not args.output
                    and not args.check_paused, 'arguments_invalid')
            print(json.dumps(verify_proof(args.verify_proof, args.sha256, args.binding),
                             sort_keys=True))
            return 0
    except Refused as refusal:
        print(json.dumps(refusal.record(), sort_keys=True))
        return 1
    print(json.dumps({'paused': False, 'code': 'arguments_invalid'}, sort_keys=True))
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
