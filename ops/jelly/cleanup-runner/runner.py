#!/usr/bin/env python3
"""Supervise the standing NAS cleanup approval on the active 20-day policy.

No third-party Python packages. The owner widened the approval from keep28 to
the reviewed 20-day window (verbatim: "lets do window 20, just ekep cleaning
and reducing"); every sweep re-reads the pinned 20-day manifest from origin/main.
"""
import argparse
import base64
import errno
import fcntl
import hashlib
import html
import http.client
import importlib.util
import ipaddress
import json
import os
from pathlib import Path
import re
import signal
import socket
import ssl
import subprocess
import sys
import time
import threading
import tempfile
from contextlib import contextmanager
from collections import defaultdict
from enum import Enum
from fractions import Fraction
from datetime import date, datetime, timedelta, timezone
import urllib.error
import urllib.request
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent))
from cli_binding import bound_launcher, ContractError as CLIBindingError

API = 'https://stoarama-api.onrender.com'
POLICY = 'backend/internal/api/nas_cleanup_keep20_policy.json'
POLICY_SHA = 'bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393'
# The superseded 28-day selection keeps each stream's pinned Best-14 winner;
# the active keep-20 manifest is derived from it, so Best-14 comes from here.
LEGACY_POLICY = 'backend/internal/api/nas_cleanup_keep28_policy.json'
LEGACY_POLICY_SHA = '060aa7070c7909d78013415f83b76bd0c027a885caf91c67c8b709ac1f4b5811'
# Mirrors the server's nasCleanupMaxPlanBytes; the server re-checks every plan.
PLAN_CAP = 2_000_000_000_000
# Client-aborted execution groups tolerated without a new settled item. A
# deterministic abort (e.g. a proof shape the executing release cannot match)
# otherwise re-leases and aborts the same files every minute until approval ends.
ABORT_LIMIT = 3
RECOVERY = {'r2_sha_verified', 'r2_md5_etag_matched', 'r2_name_size_matched'}
# Day-directory NAS-only cleanup (--day-plans). Owner decision (Deniz, Nov 29,
# verbatim: "Yes, restart it"): days outside keep 20 and outside the stream's
# actual Best-14 ledger days restart, with small trial bounds.
# Keep Everything (verbatim: "nas shoul dnot have any of the keep everything
# (except the keep 20)"; "keep everything stitched (on r2)"; "stitched copy is
# enough"): a KE day unit is prepared only under --ke-day, and only when every
# NAS-present clip of the day is covered by a live stitched survivor (0286) the
# server proves. Unknown keeps.
# Redundancy gate (Deniz, 2026-11-27, verbatim: "yuea double check everything be
# 100% sure redundancy before deleting"): a NAS file leaves only against another
# verified copy of the same content. Non-Keep-Everything day units have none, so
# they are only admitted outside keep 20 and Best-14, with no survivor proof
# required for that class. A GSS delivery source stays only while it feeds a
# live or rollback stitched output that is not present in R2 ("Live + 1
# rollback"); the roster (0261) must be loaded (fail closed), older-generation
# sources are released, and the release of a live/rollback source is the
# server's live HEAD proof (0281), which the day catalog asks for read-only.
R2PRUNE = Path.home() / 'stoarama-r2prune-lane' / 'r2prune'
# First plans are small trials; the server re-checks every unit regardless.
TRIAL_MAX_UNITS = 5
TRIAL_MAX_BYTES = 10 * 10**9
DAY_PLAN_DIR = re.compile(r'k(?:day|swap)-([0-9]{8}-[0-9]{6})-s([0-9]+)')
SWAP_RECHECK_SEC = 3600  # A stream's swap pass that found nothing is retried after this; stitched copies land continuously.
# A running day plan with no unfinished permitted unit and no change for this
# long holds units the server will not permit now (a halted swap lane, a swap
# whose re-check keeps retrying, a lane check): it is closed, its never-permitted
# units are replanned. When it left a swap open, that stream's swaps pause until
# its next full walk (saved across restarts): its swap pass is skipped and that
# walk plans no swaps, so its collated and KE units get a turn before its swaps.
DAY_STALL_SEC = 1800
# The server's refusal of a swap at its permit-time re-check (0306): it halts the
# swap lane only, durably, whatever happens to its plan.
DAY_SWAP_HALT_REFUSAL = 'keep-20 swap failed its permit-time re-check; the swap lane halts: '
AWS = Path.home() / 'aws-cli' / 'aws'
RESTORE_SAMPLE = 20
# Bound the entire sample, not just reads which produce output.
RESTORE_TIMEOUT_SEC = 900
FOLDERS = 'backend/internal/api/nas_cleanup_folder_streams.json'
FOLDERS_SHA = '94efc6fe9f0b83db55be31d4c2fad7f47cff781fd01d88bc33c4c90cae0e7ab8'
DAY_MAX_UNITS = 1000
# Streams skipped after an evidenced atomic admission 409, kept per mode: a per-file
# refusal (e.g. a source hold) never skips a stream's day plans, nor the reverse.
FILE_EXCLUSIONS, DAY_EXCLUSIONS = 'excluded_streams', 'day_excluded_streams'
# Partial day units an operator named for reconciliation (reconcile_day_unit.py); see day_accounted_sql.
DAY_RECONCILED = 'day_reconciled_units'
DAY_INVENTORY_LABEL = re.compile('[a-z0-9][a-z0-9._-]{0,79}')  # nas_day_inventory_units.label's CHECK
EXCLUSIONS = (FILE_EXCLUSIONS, DAY_EXCLUSIONS)
DAY_TERMINAL = {'deleted', 'refused', 'client_refused', 'retired', 'accounted'}
# SQL CTEs over u (dir, d, sid, names): n, one row per Keep Everything name; k, each name's catalogued clips of
# that path and size, whether the clip's own raw R2 object is live (the preparer's r2_live_raw on alias rc), and
# the catalogued and present NAS inventory sha256 (null when unrecorded).
KE_NAME_COPIES = """n AS (SELECT u.dir,u.d,u.sid,x->>'name' name,(x->>'size_bytes')::bigint size
            FROM u CROSS JOIN jsonb_array_elements(u.names) x),
          k AS (SELECT n.dir,n.d,n.name,rc.object_key,rc.size_bytes,trim(both '"' from rc.etag) etag,
              (__RAW_LIVE__ AND f.size_bytes=n.size AND rc.etag<>'') live,
              lower(nullif(rc.sha256,'')) cat_sha,lower(nullif(f.sha256,'')) nas_sha
            FROM n JOIN recordings r ON r.account_id=47 AND r.stream_id=n.sid
            JOIN recording_clips rc ON rc.recording_id=r.id AND rc.display_path=n.dir||'/'||n.name AND rc.size_bytes=n.size
            LEFT JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=rc.id AND f.state='present'
              AND f.relative_path=rc.display_path
              AND NOT nas_cleanup_day_receipted_absent(13,rc.display_path,f.size_bytes,f.verified_at))"""
_MONTHS = ('January', 'February', 'March', 'April', 'May', 'June', 'July',
           'August', 'September', 'October', 'November', 'December')
_WEEKDAYS = ('Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday')
DAY_PLAZA_DIR = re.compile(r'(?:[^/]+/)+(%s)/(0[1-9]|[12][0-9]|3[01])-(%s)' % ('|'.join(_MONTHS), '|'.join(_WEEKDAYS)))
DAY_FLAT_DIR = re.compile(r'(?:[^/]+/)+[1-9][0-9]*/(continuous|[1-9][0-9]*)')
# A collated delivery day: exactly joined/<folder>/<Month>/<DD-Weekday> (server cleanupDayCollated*).
DAY_COLLATED_DIR = re.compile(r'joined/([^/]+)/(%s)/(0[1-9]|[12][0-9]|3[01])-(%s)' % ('|'.join(_MONTHS), '|'.join(_WEEKDAYS)))
DAY_COLLATED_FILE = re.compile(r'[^/]*_(20[0-9]{2})_(%s)_W([1-6])_(%s)_hour_(?:[01][0-9]|2[0-3])(?:_dst2)?(?:_part_[0-9]{2})?_[0-9]{6}-[0-9]{6}\.mp4' % ('|'.join(_MONTHS), '|'.join(_WEEKDAYS)))
DAY_PLAZA_FILE = re.compile(r'[^/]*_(20[0-9]{2})_(%s)_W([1-6])_(%s)_hour_(?:[0-9]{2}|[0-9]{6})\.mp4' % ('|'.join(_MONTHS), '|'.join(_WEEKDAYS)))
DAY_SECONDS = re.compile(r'([1-9][0-9]{9})\.mp4')
DAY_MILLIS = re.compile(r'([1-9][0-9]{12})\.mp4')
STOP_SCHEMA = 'stoarama.cleanup-stop.v1'
# Read-only finish recovery, kicked once per unlatched hold, never on the first hold.
RECOVERY_LABEL = 'com.stoarama.finish-recovery'


class StopReason(str, Enum):
    """Owner-bound STOP reasons; values mirror ops/jelly/finish/ownership.py."""
    NATURAL_BOUNDARY = 'natural_boundary'
    FAILURE = 'failure'
    # Owner, verbatim: a refusal "latched only because recovery failed on the
    # network" must "not write a failure STOP that blocks recovery; it should
    # hold with a distinct reason the collector accepts".
    FINISH_ADMISSION_HOLD = 'finish_admission_hold'
    # The small day-cleanup pilot finished inside its cumulative trial bound. The
    # runner stops itself here and an operator clears the STOP with an explicit,
    # larger bound before any further day unit is prepared or admitted.
    PILOT_COMPLETE_AWAITING_REVIEW = 'pilot_complete_awaiting_review'


IDLE_STOPS = frozenset((StopReason.NATURAL_BOUNDARY, StopReason.FINISH_ADMISSION_HOLD,
                        StopReason.PILOT_COMPLETE_AWAITING_REVIEW))
REASON = ('Deniz standing approval (window 20): NAS files outside the pinned 20-day window only; '
          'server dry run + independent verification PASS; verified R2 copies retained; '
          'one owned plan; controller-managed global master.')
DAY_REASON = ('Deniz approval (verbatim: "Yes, restart it", Nov 29): NAS day directories outside the pinned 20-day window and '
              'outside the stream\'s actual Best-14 ledger days; server and independent folder/window/Best-14/hold check PASS; '
              'Keep Everything day units only against a live stitched survivor ("stitched copy is enough"); all GSS delivery '
              'generations stay; small trial bounds.')


class Halt(Exception):
    """Only fixed, credential-free messages may enter the log or owner email."""


class ReadFailure(Halt):
    """A transient failure of an idempotent read, with a fixed, credential-free reason. read() retries it."""


class CommandFailed(Halt):
    """A local command failed; returncode is None for a timeout or OS error."""

    def __init__(self, returncode):
        super().__init__('local command failed; inspect privately')
        self.returncode = returncode


class RequestConflict(Halt):
    """The server refused a mutation with HTTP 409."""


class MutationUnconfirmed(Halt):
    """A mutation's outcome is unknown (transport failure or HTTP 408/429/5xx): the server may have committed it."""


class LockHeld(Exception):
    """Another runner owns the master switch; leave it alone."""


class FinishHold(Exception):
    """Startup finish health refused with no owned plan: idle behind an owner STOP, exit 0."""

    def __init__(self, alert, kick):
        super().__init__('finish admission hold')
        self.alert, self.kick = alert, kick


def require(ok, message):
    if not ok:
        raise Halt(message)


def critical(message):
    try:
        print('CRITICAL: ' + message, file=sys.stderr, flush=True)
    except OSError:
        pass  # A broken log sink must not prevent shutdown or email.


def utcnow():
    return datetime.now(timezone.utc)


def timestamp(value):
    match = re.fullmatch(r'(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})', value)
    require(match is not None, 'invalid timestamp')
    d = datetime.fromisoformat(match[1] + '.' + (match[2] or '').ljust(6, '0')[:6] + match[3].replace('Z', '+00:00'))
    require(d.tzinfo is not None, 'timestamp has no timezone')
    return d


def outside(sid, start, end, windows):
    require(sid in windows, 'stream has no pinned window')
    a, b = timestamp(start), timestamp(end)
    ws, we = windows[sid]
    require(2020 <= a.year and b.year < 2028 and b > a, 'uncertain media interval')
    return b <= ws or a >= we


def results(plan):
    items, rows = plan['items'], plan['results']
    require(items and len(items) == len(rows), 'incomplete plan report')
    require(sorted(r['ordinal'] for r in rows) == list(range(1, len(items) + 1)),
            'duplicate or missing result ordinal')
    return sorted(rows, key=lambda r: r['ordinal'])


def dry_state(plan):
    require(plan['mode'] == 'dry_run', 'dry run left dry_run mode')
    rows = results(plan)
    require(not any(r['delete_ever_issued'] for r in rows), 'dry run has issued deletions')
    require(all(r['state'] in {'pending', 'leased', 'would_delete'} for r in rows),
            'dry run contains a non-permitting item')
    complete = all(r['state'] == 'would_delete' for r in rows)
    require(all(r['recovery'] in RECOVERY or
                (not complete and r['recovery'] == 'r2_present_unverified')
                for r in rows if r['state'] == 'would_delete'),
            'dry run recovery is not verified')
    return complete


def verify(plan, catalog, windows, now):
    require(dry_state(plan), 'dry run is incomplete')
    require(plan['policy_current'] is True and plan['policy_sha256'] == POLICY_SHA,
            'plan policy differs from pinned policy')
    require(plan['allow_nas_only'] is False, 'NAS-only deletion forbidden')
    require(catalog['protected_overlap'] == 0, 'protected identity overlap')
    require(catalog['delivery_keep_overlap'] == 0, 'delivery keep hold overlap')
    identities = {(c['kind'], c['source_id']): c for c in catalog['items']}
    require(len(identities) == len(plan['items']), 'catalog row missing or duplicated')
    streams, seen = set(), set()
    for item, row in zip(plan['items'], results(plan)):
        identity = (item['kind'], item['source_id'])
        require(identity not in seen and identity in identities, 'uncertain source identity')
        seen.add(identity)
        current = identities[identity]
        for key in ('stream_id', 'size_bytes', 'sha256', 'start_at', 'end_at', 'object_key', 'bucket', 'relative_path'):
            a, b = item[key], current[key]
            require(timestamp(a) == timestamp(b) if key in {'start_at', 'end_at'} else a == b,
                    'catalog identity mismatch')
        require(item['size_bytes'] > 0 and re.fullmatch('[a-f0-9]{64}', item['sha256'])
                and item['object_key'] and item['bucket'], 'incomplete file identity')
        sid = item['stream_id']
        streams.add(sid)
        require(outside(sid, current['start_at'], current['end_at'], windows), 'file intersects the pinned keep window')
        sources = current['sources']
        expected = set(item['source_ids']) | set(current['source_ids'])
        resolved = [c['source_id'] for c in sources or []]
        require(expected and sorted(resolved) == sorted(expected)
                and sorted(item['source_ids']) == sorted(current['source_ids']),
                'source catalog incomplete or duplicated')
        for clip in sources:
            require(clip['stream_id'] == sid and clip['bucket'] == item['bucket']
                    and outside(sid, clip['start_at'], clip['end_at'], windows), 'source intersects the pinned keep window or is uncertain')
        require(0 <= (now - timestamp(row['updated_at'])).total_seconds() < 20 * 3600,
                'observation is stale or in the future')
    size = sum(i['size_bytes'] for i in plan['items'])
    require(len(streams) == 1 and 0 < size <= PLAN_CAP, 'plan must be <=2 TB and one stream')
    return size


def certified_refusal(row):
    receipt = row.get('outcome')
    return (row['state'] == 'keep' and row['delete_ever_issued']
            and isinstance(receipt, dict) and receipt.get('outcome') == 'unverified'
            and receipt.get('refusal_protocol') == 1 and receipt.get('unlink_attempted') is False
            and receipt.get('refusal_reason') in {'deadline_exceeded', 'proof_mismatch', 'permit_expired',
                                                 'execution_disabled', 'local_guard', 'pre_unlink_failure'})


def require_certain_receipts(plan):
    require(not any(row['state'] in {'unverified', 'media_deleted_sidecar_failed', 'conflict', 'missing'}
                    or (row['delete_ever_issued'] and row['state'] != 'deleted' and not certified_refusal(row))
                    or (row['state'] == 'keep' and not certified_refusal(row))
                    or (isinstance(row.get('outcome'), dict)
                        and ('contradictory_receipt' in row['outcome'] or 'certified_refusal' in row['outcome']))
                    for row in results(plan)), 'uncertain execution receipt requires owner')


def execution_state(plan):
    rows = results(plan)
    reason = plan['approval_reason']
    expired = (reason.startswith('auto-paused: approval expired; ')
               or reason == 'auto-paused: execution lease expired without a report')
    if all((r['state'] == 'deleted' and r['delete_ever_issued']) or certified_refusal(r) for r in rows):
        require(plan['mode'] in {'enabled', 'paused'}, 'unexpected completed plan mode')
        if plan['mode'] == 'paused' and not (expired or reason in {
                'completed: all items deleted', 'completed: all items deleted or kept'}
                or reason.startswith('batch-completed: ')):
            return 'anomaly'
        return 'done'
    if plan['mode'] == 'paused':
        return 'expired' if expired else 'anomaly'
    require(plan['mode'] == 'enabled', 'execution left enabled mode unexpectedly')
    require(all(r['state'] in {'pending', 'leased', 'would_delete', 'delete_issued', 'deleted'}
                or certified_refusal(r) for r in rows),
            'execution contains an anomalous item')
    return 'running'


def day_digest(units):
    """The backend's cleanupDayDigest, computed here independently."""
    text = 'stoarama-nas-cleanup-day-v1\npolicy %s\n' % POLICY_SHA
    for u in units:
        text += 'unit %d %s %d %d %s\n' % (u['stream_id'], u['local_date'], u['files'], u['bytes'], u['relative_dir'])
        text += ''.join('name %d %s\n' % (n['size_bytes'], n['name']) for n in u.get('names') or ())
    return hashlib.sha256(text.encode()).hexdigest()


def day_folder_key(directory):
    parts = directory.split('/')
    if DAY_COLLATED_DIR.fullmatch(directory):
        return parts[1]
    if parts[0] == 'joined':
        return None
    return 'recordings/' + parts[1] if parts[0] == 'recordings' and len(parts) > 1 else parts[0]


def day_outside(window, tz, day):
    """Whole local day outside the pinned window, a full guard day from it each side."""
    zone = ZoneInfo(tz)
    first, last = window[0].astimezone(zone).date(), (window[1] - timedelta(microseconds=1)).astimezone(zone).date()
    return day <= first - timedelta(days=2) or day >= last + timedelta(days=2)


def day_outside_best14(day, best14):
    """The day is not one of the stream's actual Best-14 ledger days (0287).

    The ledger is the authority: the pinned keep-20 derivation is about three
    weeks off the live ledger for 12 streams. An unloaded set refuses every day,
    so an unknown Best-14 never releases one. KE and non-KE alike."""
    return day.isoformat() not in set(best14 or ())


def day_file_date(directory, name, zone):
    """Local date a raw media name in directory names, or None (server and client share the rule)."""
    plaza = DAY_PLAZA_DIR.fullmatch(directory)
    if plaza:
        named = (DAY_COLLATED_FILE if DAY_COLLATED_DIR.fullmatch(directory) else DAY_PLAZA_FILE).fullmatch(name)
        if not named or named.group(2) != plaza.group(1) or named.group(4) != plaza.group(3):
            return None
        day = int(plaza.group(2))
        try:
            date_value = date(int(named.group(1)), _MONTHS.index(plaza.group(1)) + 1, day)
        except ValueError:
            return None
        return date_value if _WEEKDAYS[date_value.weekday()] == plaza.group(3) and (day - 1) // 7 + 1 == int(named.group(3)) else None
    flat = DAY_FLAT_DIR.fullmatch(directory)
    named = flat and (DAY_SECONDS if flat.group(1) == 'continuous' else DAY_MILLIS).fullmatch(name)
    if not named:
        return None
    return datetime.fromtimestamp(int(named.group(1)) / (1 if flat.group(1) == 'continuous' else 1000), zone).date()


def day_names_ok(directory, day, tz, names, files, size):
    """A names-mode unit names its exact media: ascending, distinct, of the day, summing to the totals."""
    zone = ZoneInfo(tz)
    total = 0
    for n, entry in enumerate(names):
        name, size_bytes = entry.get('name'), entry.get('size_bytes')
        if not isinstance(name, str) or type(size_bytes) is not int or size_bytes <= 0:
            return False
        if day_file_date(directory, name, zone) != day:
            return False
        if n and not name > names[n - 1]['name']:
            return False
        total += size_bytes
    return len(names) == files and total == size


def day_swap(window, tz, directory, day):
    """A keep-20 swap (the server's cleanupDaySwap): a raw day inside or adjacent to the window. Owner,
    Dec 1: keep-20 on the NAS should be stitched, "we dont need both"; such a unit names only raw clips
    whose stitched copy verifiably stays on the NAS."""
    return not DAY_COLLATED_DIR.fullmatch(directory) and not day_outside(window, tz, day)


def day_mode(directory, keep_everything, swap=False):
    """The permit mode the NAS client requires (cleanup_day_refusal): a non-Keep-Everything plaza
    day directory outside keep 20 is directory mode; every other unit is an exact-names list."""
    return ('dir' if not keep_everything and not swap and DAY_PLAZA_DIR.fullmatch(directory)
            and not DAY_COLLATED_DIR.fullmatch(directory) else 'names')


def day_verify(plan, windows, timezones, keep_everything, best14, folders, catalog, best14_loaded=None):
    """Independent per-directory check of an admitted, never-started day plan.

    best14 maps a stream to the local dates the latest completed Best-14 ledger
    load names (0287); best14_loaded names the streams that load covers. A
    stream it does not name has no provable set, so every one of its days is
    refused. An explicit best14_loaded=None means every stream in best14 counts
    as loaded, which is only what a fixture that supplies the set itself means."""
    if best14_loaded is None:
        best14_loaded = set(best14)
    require(plan['mode'] == 'dry_run' and plan['policy_sha256'] == POLICY_SHA, 'day plan mode or policy differs')
    units = plan['units']
    require(0 < len(units) <= DAY_MAX_UNITS and [u['ordinal'] for u in units] == list(range(1, len(units) + 1)),
            'day plan units incomplete')
    require(day_digest(units) == plan['plan_sha256'], 'day plan digest differs')
    require(all(type(u['files']) is int and u['files'] > 0 and type(u['bytes']) is int and u['bytes'] > 0 for u in units)
            and sum(u['files'] for u in units) == plan['files'] and sum(u['bytes'] for u in units) == plan['bytes'],
            'day plan totals differ from its units')
    rows = {(c['relative_dir'], c['local_date']): c for c in catalog}
    require(len(rows) == len(catalog) == len(units), 'day catalog row missing or duplicated')
    for u in units:
        require(u['state'] == 'pending' and u['attempt'] == 0 and u['receipts'] == [], 'day unit already started')
        sid, directory = u['stream_id'], u['relative_dir']
        require(sid in windows, 'day unit stream is unpinned')
        # A Keep Everything unit is admissible only when its stream has a
        # completed survivor load and every clip's stitched cover is live; the
        # catalog below proves that per day. A non-Keep-Everything unit needs no
        # survivor (owner, 2026-11-27).
        names = u.get('names') or []
        require(folders.get(day_folder_key(directory)) == sid, 'reviewed folder map does not assign the directory')
        day = date.fromisoformat(u['local_date'])
        plaza = DAY_PLAZA_DIR.fullmatch(directory)
        require(bool(plaza) or bool(DAY_FLAT_DIR.fullmatch(directory)), 'directory is not a dated raw NAS layout')
        require(not plaza or (plaza[1], int(plaza[2]), plaza[3]) == (_MONTHS[day.month - 1], day.day, _WEEKDAYS[day.weekday()]),
                'directory does not name the local date')
        # Inside or adjacent to keep 20 only a swap is admissible: it names its
        # raw clips, and the catalog proves each one's stitched copy on the NAS.
        swap = day_swap(windows[sid], timezones[sid], directory, day)
        require(not swap or names, 'directory-day is inside or adjacent to the pinned keep window')
        require(swap or sid in set(best14_loaded), 'the stream\'s Best-14 ledger days are not loaded')
        require(swap or day_outside_best14(day, best14.get(sid)),
                'directory-day is one of the stream\'s Best-14 ledger days')
        # A unit's names follow the permit mode the NAS client requires: a
        # non-Keep-Everything plaza day outside keep 20 is directory mode and
        # names none; every other unit names its exact inventoried media.
        require((day_mode(directory, sid in keep_everything, swap) == 'names') == bool(names),
                'a names-mode unit names its exact media; a directory-mode unit names none')
        if names:
            require(day_names_ok(directory, day, timezones[sid], names, u['files'], u['bytes']),
                    'day unit names differ from its exact media')
        row = rows.get((directory, u['local_date']))
        require(row is not None and row['held'] == 0 and (swap or row['overlap'] == 0) and row['dir_held'] is False,
                'directory-day has a held or in-window catalogued clip')
        require(not swap or (row['named'] == len(names) and row['uncovered'] == 0),
                'a keep-20 swap names a raw clip with no stitched copy verifiably on the NAS')
        require(row.get('gss', 0) == 0, 'directory-day has a GSS delivery source clip')
        # A Keep Everything day needs a live stitched survivor for every
        # NAS-present clip; the catalog's ke count is the server-proved hold.
        if sid in keep_everything:
            require(row.get('ke', 0) == 0, 'Keep Everything day has a clip without a live stitched survivor')
    require(len({u['stream_id'] for u in units}) == 1, 'day plan must be one stream')
    return plan['bytes']


# The NAS client's refusals (clients/nas-pull cleanup_day_unlink and
# cleanup_day_select) that say only that the permitted directory, or one
# permitted name, is not on the NAS. A refusal unlinks nothing.
DAY_ABSENT_REFUSAL = re.compile(r'''permitted directory is absent|permitted name (?:'[^'\\]*'|"[^"\\]*") is absent''')


def day_absent(u):
    """A unit the NAS client refused on its first and only attempt solely because the
    permitted directory or a permitted name is absent, with nothing unlinked."""
    receipts = u.get('receipts') or []
    return (u['attempt'] == 1 and DAY_ABSENT_REFUSAL.fullmatch(u.get('refusal') or '') is not None
            and len(receipts) == 1 and receipts[0].get('outcome') == 'refused'
            and all(receipts[0].get(k) == 0 for k in ('media_files', 'media_bytes', 'sidecar_files', 'sidecar_bytes')))


def day_accounted_sql(unit_id, plan_id, plan_sha256, label):
    """True only while a names-mode partial unit is accounted for file by file: the plan still has this
    digest; the unit had exactly one permit and its one receipt is a partial with no refusal (a names
    receipt counts every permitted name absent at that time, cumulative across attempts, so one attempt
    keeps the arithmetic exact); and the completed day inventory `label` of the unit's stream-day, leased
    by the server after the receipt (updated_at, server clocks on both sides), lists every permitted name
    the receipt did not count at its permitted size (at least one, so the directory was read) and lacks
    the rest, whose count and bytes equal the receipt's media exactly. A listed name at another size, a
    directory-mode unit (no names) or any other mismatch is False. The inventory sees media only, never
    sidecars; closing deletes nothing. Closing retires the unit and moves updated_at, so after a close
    the proof no longer holds and an interrupted close STOPs for review. Read-only; the inputs are
    validated ownership state (initialize)."""
    return f"""SELECT to_json(EXISTS(SELECT 1 FROM nas_cleanup_day_units d
 JOIN nas_cleanup_day_plans p ON p.id=d.plan_id AND p.plan_sha256='{plan_sha256}'
 JOIN recordings r ON r.stream_id=d.stream_id
 JOIN nas_day_inventory_units i ON i.recording_id=r.id AND i.local_date=d.local_date AND i.connection_id=p.connection_id
  AND i.label='{label}' AND i.state='completed' AND i.leased_at>d.updated_at
 CROSS JOIN LATERAL (SELECT count(*) n, count(f.relative_path) listed,
   count(*) FILTER (WHERE f.size_bytes=(x->>'size_bytes')::bigint) present,
   count(*) FILTER (WHERE f.relative_path IS NULL) absent,
   coalesce(sum((x->>'size_bytes')::bigint) FILTER (WHERE f.relative_path IS NULL),0) absent_bytes
  FROM jsonb_array_elements(d.names) x
  LEFT JOIN nas_day_inventory_files f ON f.unit_id=i.id AND f.kind='raw' AND f.relative_path=d.relative_dir||'/'||(x->>'name')) a
 CROSS JOIN LATERAL (SELECT count(*) n, sum((rc->>'media_files')::bigint) files, sum((rc->>'media_bytes')::bigint) bytes,
   bool_and(rc->>'outcome'='partial' AND rc->>'refusal'='') partial
  FROM jsonb_array_elements(d.receipts) rc) c
 WHERE d.id={int(unit_id)} AND d.plan_id={int(plan_id)} AND d.state IN ('pending','retired')
  AND d.attempt=1 AND c.n=1 AND c.partial
  AND a.n=d.files AND a.listed=a.present AND a.present>0 AND a.present+a.absent=a.n
  AND a.absent=c.files AND a.absent_bytes=c.bytes))"""


def day_reconciled(u, reconciled):
    """A partial unit an operator reconciled (DAY_RECONCILED) and whose evidence holds (Runner.day_reconciled,
    day_accounted_sql): every receipt is a partial with no refusal. A refusal or an unreceipted permit never is."""
    receipts = u.get('receipts') or []
    return (u['unit_id'] in reconciled and u['state'] in ('pending', 'retired') and len(receipts) > 0
            and all(rc.get('outcome') == 'partial' and rc.get('refusal') == '' for rc in receipts))


def day_unfinished(u, reconciled):
    """A permitted unit whose receipts leave the server's day-lane halt standing (nasCleanupDayHaltSQL):
    not deleted, not an absent refusal, not a swap refused at its re-check (the swap lane's own halt),
    and not a partial an operator reconciled. Closing its plan would lift that halt, so no plan holding
    one is ever closed."""
    return u['attempt'] > 0 and not (u['state'] in ('deleted', 'accounted') or u['state'] == 'client_refused' and day_absent(u)
                                     or u['state'] == 'refused' and (u.get('refusal') or '').startswith(DAY_SWAP_HALT_REFUSAL)
                                     or day_reconciled(u, reconciled))


def day_state(plan, now, reconciled):
    units = plan['units']
    if any(u['state'] == 'client_refused' for u in units):
        # The NAS client disagreed with a server permit: an anomaly, unless every
        # unit ever permitted either finished deleting or was refused only for an
        # absent directory or name (nothing to delete). A partial, in-flight or
        # otherwise refused unit beside it keeps the anomaly.
        return 'absent' if all(day_absent(u) if u['state'] == 'client_refused' else not day_unfinished(u, reconciled)
                               for u in units) else 'anomaly'
    if plan['mode'] == 'retired' or all(u['state'] in DAY_TERMINAL for u in units):
        return 'done'
    if plan['mode'] == 'paused':
        return 'stopped'
    require(plan['mode'] == 'enabled', 'day plan left enabled mode unexpectedly')
    return 'expired' if timestamp(plan['approved_until']) <= now else 'running'


def human_size(value):
    value = int(value or 0)
    return '{:,.1f} {}'.format(value / (10**12 if value >= 10**12 else 10**9),
                               'TB' if value >= 10**12 else 'GB')


def render_email(status, reason, now):
    """Render only owner-facing fields; never dump internal status or errors."""
    daily = reason.startswith('daily progress ')
    files = '{:,}'.format(int(status.get('deleted_files') or 0))
    size = human_size(status.get('deleted_bytes'))
    plan = status.get('current_plan')
    plan = str(int(plan)) if plan is not None else 'none'
    phases = {
        'dry_run': 'checking the next batch (no deletion)',
        'dry_run_pass': 'next batch checked (no deletion)',
        'master_false': 'idle, deletion switched off',
        'monitoring': 'deleting batch ' + plan,
        'enabling': 'starting batch ' + plan,
        'master_true': 'deletion switch enabled',
        'master_true_requested': 'preparing the deletion switch',
        'batch_complete': 'batch finished',
        'recovery_verified': 'R2 recovery copies verified',
        'complete': 'cleanup complete', 'stopped': 'cleanup stopped',
        'failed': 'cleanup stopped for owner review',
        'starting': 'starting cleanup checks',
    }
    phase = phases.get(status.get('phase'), 'checking cleanup status')
    subject = ('Stoarama NAS cleanup — {} {}: {} files ({}) deleted so far'.format(
        now.strftime('%b'), now.day, files, size) if daily
        else 'ACTION NEEDED: ' + reason)
    lines = ['The runner is ' + phase + '. Current plan: ' + plan + '.',
             'Deleted so far: ' + files + ' files (' + size + ').']
    if status.get('deleted_24h_files') is not None:
        lines.append('Deleted in the last 24 hours: {:,} files ({}).'.format(
            int(status['deleted_24h_files']), human_size(status.get('deleted_24h_bytes'))))
    if not daily:
        # OFF may still be retrying; do not claim a confirmed shutdown in that case.
        lines.append('What to do: reply or ask Claude to review. ' + (
            'Deletion is off.' if status.get('phase') == 'master_false'
            else 'Deletion is being switched off; check shutdown confirmation.'))
        if status.get('last_error'):
            lines.append('Last error: ' + status['last_error'])  # Fixed, sanitized by caller.
    rows = []
    for row in status.get('per_stream') or []:
        sid = str(int(row['stream_id']))
        name = row.get('stream_name')
        # Stream names are catalog text, not diagnostic output. Omit URL-like names.
        name = name if isinstance(name, str) and not re.search(r'[:/\\\r\n]', name) else None
        rows.append((sid + (' — ' + name if name else ''),
                     '{:,}'.format(int(row['files'])), human_size(row['bytes'])))
    text = '\n\n'.join(lines)
    text += '\n\nPer stream (stream, files, size):\n' + ('\n'.join(
        ' | '.join(row) for row in rows) if rows else 'No deleted files reported yet.')
    footer = 'Sent by the Jelly cleanup runner. R2 copies are kept.'
    text += '\n\n' + footer
    esc = html.escape
    body = '<!doctype html><html><head><meta name="viewport" content="width=device-width, initial-scale=1"></head>'
    body += '<body style="margin:0;padding:16px;background:#f5f6f8;color:#202532;font-family:Arial,sans-serif;line-height:1.5">'
    body += '<div style="max-width:640px;margin:auto;padding:20px;background:#fff;border-radius:8px">'
    body += '<h1 style="font-size:22px;line-height:1.3">' + esc(subject) + '</h1>'
    body += ''.join('<p>' + esc(line) + '</p>' for line in lines)
    body += '<h2 style="font-size:18px">Per stream</h2><table style="width:100%;border-collapse:collapse;font-size:14px">'
    body += '<tr>' + ''.join('<th scope="col" style="text-align:left;padding:8px;border-bottom:2px solid #ddd">' + label + '</th>' for label in ('Stream', 'Files', 'Size')) + '</tr>'
    body += ''.join('<tr>' + ''.join('<td style="padding:8px;border-bottom:1px solid #eee;overflow-wrap:anywhere">' + esc(cell) + '</td>' for cell in row) + '</tr>' for row in rows)
    body += '</table>' + ('' if rows else '<p>No deleted files reported yet.</p>')
    body += '<p style="font-size:12px;color:#576174">' + esc(footer) + '</p></div></body></html>'
    return subject, text, body


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        raise Halt('HTTP redirect refused')


HTTP_TIMEOUT_SEC = 120
# A directory-mode day needs a completed exact stream-day NAS inventory from the
# last 24 h at enable and at every permit (server cleanupDayInventoryCheck). The
# runner queues it and waits before enabling, so a missing inventory is never a
# refused enable or a STOP. The scans are read-only; scope rows queue no restore.
DAY_INVENTORY_FRESH = '20 hours'
DAY_INVENTORY_WAIT_SEC = 60 * 60
DAY_INVENTORY_POLL_SEC = 30
PSQL_TIMEOUT_SEC = 330  # subprocess.run's wall clock over the whole psql process, its DNS and connect included
TRANSIENT_HTTP = {408, 429, 500, 502, 503, 504}
UNREACHABLE = {errno.ENETUNREACH, errno.EHOSTUNREACH, errno.ENETDOWN, errno.EHOSTDOWN}


def network_transient(error):
    """True for a failure that returned no data; mirrors ops/jelly/finish/collector.network_kind
    except that a 4xx (429 included) never retries. TLS failures stop."""
    if isinstance(error, urllib.error.HTTPError):
        return 500 <= error.code <= 599
    if isinstance(error, urllib.error.URLError):
        error = error.reason
    if isinstance(error, ssl.SSLError):
        return False
    return isinstance(error, (socket.gaierror, socket.timeout, TimeoutError, ConnectionError, http.client.IncompleteRead)) or (
        isinstance(error, OSError) and error.errno in UNREACHABLE)


def request(url, token, method='GET', body=None):
    """One HTTP_TIMEOUT_SEC wall-clock deadline covers resolve, connect and the whole body:
    urlopen's timeout bounds each socket operation, not DNS or a slowly dripping body.
    An expired request is abandoned to its daemon thread and fails as transient."""
    outcome = []

    def run():
        try:
            outcome.append((True, _request(url, token, method, body)))
        except BaseException as exc:
            outcome.append((False, exc))
    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(HTTP_TIMEOUT_SEC)
    if not outcome:
        raise (ReadFailure if method == 'GET' else MutationUnconfirmed)('HTTP request deadline exceeded (' + method + ')')
    ok, value = outcome[0]
    if ok:
        return value
    raise value


def _request(url, token, method, body):
    req = urllib.request.Request(url, method=method,
        data=None if body is None else json.dumps(body).encode(), headers={
            'Authorization': 'Bearer ' + token, 'User-Agent': 'stoarama-operator/1',
            'Content-Type': 'application/json'})
    try:
        with urllib.request.build_opener(NoRedirect()).open(req, timeout=HTTP_TIMEOUT_SEC) as response:
            # One plan-status payload is ~2.8 KB per completed item; the
            # server caps a plan at 20000 items, so 64 MiB covers the worst case.
            raw = response.read(64 << 20)
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        exc.close()
        if method == 'GET':
            error = ReadFailure if network_transient(exc) else Halt
        else:
            error = RequestConflict if exc.code == 409 else MutationUnconfirmed if exc.code in TRANSIENT_HTTP else Halt
        raise error('HTTP request failed (' + method + ')') from None
    except (urllib.error.URLError, TimeoutError, ConnectionError, http.client.IncompleteRead) as exc:
        error = (ReadFailure if network_transient(exc) else Halt) if method == 'GET' else MutationUnconfirmed
        raise error('HTTP transport failed (' + method + ')') from None
    except Exception:
        # HTTP bodies, subprocess stderr and exception strings can contain credentials.
        raise Halt('HTTP request failed (' + method + ')') from None


SHORT_READ_RETRY_DELAYS = (5, 10, 20, 30, 30, 25, None)  # 120 s; day_control's mutation confirmation only
# Idempotent reads: up to six attempts, 345 s of backoff. A Render API OOM restart
# flaps 502 for about four minutes. A retry runs only if its delay and its own
# timeout end within READ_RETRY_CAP_SEC of the first attempt, so a read returns or
# halts within the cap (all six fast HTTP attempts fit: 345 + 120 <= 480).
READ_RETRY_DELAYS = (15, 30, 60, 120, 120, None)
READ_RETRY_CAP_SEC = 480
COMMAND_TIMEOUT_SEC = 360
PREPARE_TIMEOUT_SEC = 1800  # keep-window preparation on large streams exceeds six minutes
STREAM_SUMMARY_TTL_SEC = 7 * 24 * 3600  # Ranking hints only; refreshes run with master OFF.
PREPARER = 'backend/scripts/nas-cleanup/prepare_keep28_plans.py'
COMMAND_FAILURE_LOG = Path.home() / 'stoarama-cleanup-runner' / 'command-failures.log'


# Diagnostic only: an owner-approved external IPv4, not deletion authority.
# Probe on the existing failure/alert path, never while issuing a permit.
def db_egress_change():
    expected = os.environ.get('STOARAMA_DB_EXPECTED_IPV4')
    if not expected:
        return ''
    try:
        expected = ipaddress.IPv4Address(expected)
        seen = []
        for url in ('https://api.ipify.org', 'https://checkip.amazonaws.com'):
            response = subprocess.run(['/usr/bin/curl', '-q', '--fail', '--silent', '--max-time', '3',
                                       '--max-filesize', '64', '--proto', '=https', url],
                                      capture_output=True, check=True, timeout=4, env={})
            seen.append(ipaddress.IPv4Address(response.stdout.decode('ascii').strip()))
        if seen[0] == seen[1] and seen[0] != expected:
            return ' — DB external egress changed: expected %s, observed %s; review Render allow-list' % (expected, seen[0])
    except Exception:
        pass  # An unavailable or inconsistent IP probe must not mask the original failure.
    return ''


def command(argv, timeout=COMMAND_TIMEOUT_SEC, **kwargs):
    try:
        return subprocess.run(argv, capture_output=True, check=True, timeout=timeout, **kwargs).stdout
    except Exception as exc:
        # Private diagnostics only (mode 600, never emailed/printed): which command, how it
        # failed, and the stderr tail. Credentials are passed via env, never argv.
        try:
            tail = getattr(exc, 'stderr', None) or b''
            if isinstance(tail, str):
                tail = tail.encode()
            entry = json.dumps({'at': utcnow().isoformat(), 'command': os.path.basename(str(argv[1] if len(argv) > 1 and argv[0] == sys.executable else argv[0])),
                                'error': type(exc).__name__, 'returncode': getattr(exc, 'returncode', None),
                                'stderr_tail': tail[-2000:].decode('utf-8', 'replace')}) + '\n'
            fd = os.open(COMMAND_FAILURE_LOG, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
            try:
                os.write(fd, entry.encode())
            finally:
                os.close(fd)
        except Exception:
            pass
        raise CommandFailed(getattr(exc, 'returncode', None)) from None


class Runner:
    def __init__(self, repo, state, dry_run=False, ke_day=False):
        self.repo, self.root, self.dry_run = repo, state, dry_run
        # --ke-day: this owner also prepares and deletes Keep Everything day
        # units, each only against a live stitched survivor. Off by default.
        self.ke_day = ke_day
        self.stopping = False
        self.lock = None
        self.ownership_unreadable = False
        self.owner_validated = False
        self.windows = {}
        self.best14 = {}
        self.best14_loaded = set()
        self.status = {'current_plan': None, 'last_error': None}
        self.abort_base = None

    def start(self, day=False):
        # Collection sees either the old idle state or the new flock+PID, never
        # an acquired execution lock paired with the previous process identity.
        self.root = self.root.expanduser()
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        with (self.root / 'ownership.lock').open('a') as snapshot:
            fcntl.flock(snapshot, fcntl.LOCK_EX)
            self.initialize()
            self.check_restart()
            self.validate_owner()
            # D's admission gate, its hold and the recovery kickstart are the
            # per-file lane's. A day start never waits on or restarts the finish
            # verifier (its per-file switch is hard-off, so a refresh can never
            # clear it); per_file_closed() stands in for it. A STOP refuses a new
            # day plan and is never released here; an owned day plan that may be
            # enabled still runs run_day, which drains it under the STOP.
            if day:
                if self.stopped() and not self.status.get('current_day_plan'):
                    return False
            else:
                self.admit_finish()
            self._save(self.status.get('phase', 'stopped'))
        return True

    def check_restart(self):
        require(not self.status.get('last_error') and not self.status.get('recovery_error')
                and not self.status.get('shutdown_or_recovery_failed'),
                'failure is latched; owner must review before restart')

    def initialize(self):
        # Keep all startup I/O inside main's fail-safe, with usable in-memory state.
        self.repo = self.repo.resolve()
        self.root = self.root.expanduser()
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.lock = (self.root / 'lock').open('a')
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise LockHeld from None
        path = self.root / 'status.json'
        self.ownership_unreadable = True
        try:
            try:
                raw = path.read_text()
            except FileNotFoundError:
                self.ownership_unreadable = False
                return
            status = json.loads(raw)
            require(isinstance(status, dict)
                    and (status['current_plan'] is None or type(status['current_plan']) is int and status['current_plan'] > 0)
                    and (status.get('next_plan') is None or type(status['next_plan']) is int
                         and status['next_plan'] > 0 and status['next_plan'] != status['current_plan'])
                    and (status['last_error'] is None or isinstance(status['last_error'], str))
                    and all(isinstance(status.get(key, {}), dict)
                            and all(re.fullmatch('[1-9][0-9]*', k) and isinstance(v, dict)
                                    and (v.get('http_status') == 409 or key == DAY_EXCLUSIONS and v.get('client_refused') is True)
                                    and v.get('stream_id') == int(k)
                                    and isinstance(v.get('reason'), str) and len(v['reason']) <= 2048
                                    and isinstance(v.get('label'), str)
                                    for k, v in status.get(key, {}).items())
                            for key in EXCLUSIONS)
                    and isinstance(status.get('deferred_streams', {}), dict)
                    and isinstance(status.get(DAY_RECONCILED, {}), dict)
                    and all(re.fullmatch('[1-9][0-9]*', k) and isinstance(v, dict) and v.get('unit_id') == int(k)
                            and type(v.get('plan_id')) is int and v['plan_id'] > 0
                            and isinstance(v.get('plan_sha256'), str) and re.fullmatch('[0-9a-f]{64}', v['plan_sha256'])
                            and isinstance(v.get('inventory_label'), str) and DAY_INVENTORY_LABEL.fullmatch(v['inventory_label'])
                            and all(isinstance(v.get(f), str) and v[f].strip() and len(v[f]) <= 2048 for f in ('reason', 'operator', 'at'))
                            for k, v in status.get(DAY_RECONCILED, {}).items()),
                    'invalid ownership state')
        except Exception:
            raise Halt('execution ownership unreadable; unknown enabled plan; owner review required') from None
        self.status = status
        self.ownership_unreadable = False

    def load_policy(self):
        repo = self.repo
        raw = command(['git', '-C', str(repo), 'show', 'origin/main:' + POLICY])
        require(hashlib.sha256(raw).hexdigest() == POLICY_SHA, 'origin/main keep20 policy differs')
        rows = json.loads(raw)
        require(len(rows) == 109, 'incomplete pinned policy')
        # Keep-everything streams stay whole in R2; their NAS copies use the same
        # live window and, like every file here, leave only with a verified R2
        # copy. The pin supplies identity (timezone, keep_everything) only; the
        # window edges come from the live ledger authority (load_day_windows).
        self.pinned_timezones = {r['stream_id']: r['timezone'] for r in rows}
        self.pinned_rows = {r['stream_id']: r for r in rows}
        self.keep_everything = {r['stream_id'] for r in rows if r['keep_everything'] is True}
        require(len(self.pinned_timezones) == 109, 'incomplete pinned policy')
        require((repo / POLICY).read_bytes() == raw, 'checkout keep20 policy differs from origin/main')
        # The Best-14 winner rides in the retained 28-day selection the active
        # window is derived from; the server validates exactly that provenance.
        legacy = command(['git', '-C', str(repo), 'show', 'origin/main:' + LEGACY_POLICY])
        require(hashlib.sha256(legacy).hexdigest() == LEGACY_POLICY_SHA, 'origin/main keep28 policy differs')
        legacy_rows = json.loads(legacy)
        require(len(legacy_rows) == 109, 'incomplete retained policy')
        # The pinned winner stays provenance; the day lane's window and its
        # Best-14 refusal use the live ledger load instead (load_day_windows).
        self.best14_pin = {r['stream_id']: r['best_start'] for r in legacy_rows}
        require(set(self.best14_pin) == set(self.pinned_timezones), 'Best-14 pin covers different streams than keep 20')
        folders = command(['git', '-C', str(repo), 'show', 'origin/main:' + FOLDERS])
        require(hashlib.sha256(folders).hexdigest() == FOLDERS_SHA, 'origin/main reviewed folder map differs')
        self.folders = json.loads(folders)

    def load_day_windows(self):
        """The live keep window authority (0290): the served generation's Best-14
        days plus three local days on each end, read straight from the database.

        Both the per-file lane and the day lane read these, so both windows are
        the same function of the same ledger. The frozen pin is not the window: it
        only says which stream is Keep Everything. An empty authority (no load for
        the served generation) means no stream is in-window, so nothing is
        planned - the fail-closed direction."""
        body = self.query("""SELECT coalesce(json_object_agg(stream_id::text,
 json_build_object('start_at',start_at,'end_at',end_at,'timezone',timezone,'keep_everything',keep_everything)),'{}'::json)
 FROM (SELECT stream_id,timezone,start_at,end_at,keep_everything FROM nas_cleanup_day_window_all()) w""",
                          'keep window authority query')
        require(isinstance(body, dict), 'keep window authority is invalid')
        windows, timezones, keep_everything = {}, {}, set()
        for sid, w in body.items():
            require(isinstance(w, dict) and isinstance(w.get('timezone'), str) and w['timezone']
                    and isinstance(w.get('start_at'), str) and isinstance(w.get('end_at'), str)
                    and type(w.get('keep_everything')) is bool, 'keep window authority is invalid')
            windows[int(sid)] = (timestamp(w['start_at']), timestamp(w['end_at']))
            timezones[int(sid)] = w['timezone']
            if w['keep_everything']:
                keep_everything.add(int(sid))
        require(set(keep_everything) <= set(windows), 'keep window authority is invalid')
        self.windows, self.timezones = windows, timezones
        # The keep-everything pin is a stream property from the authority row; the
        # frozen manifest only confirms it for streams the authority names.
        self.keep_everything = keep_everything
        return windows

    def load_best14_days(self):
        """The authoritative Best-14 ledger load (0287 + 0290): stream -> its local dates, and the
        streams it covers, read from the load the served generation's ledger defines. A stream it
        does not name has no provable set, so every one of its days stays; an unavailable read refuses
        the whole day run rather than letting a day through."""
        body = self.query("""SELECT json_build_object(
 'loaded',coalesce((SELECT json_agg(DISTINCT d.stream_id) FROM nas_cleanup_best14_days d
   WHERE d.load_id=nas_cleanup_best14_current()),'[]'),
 'days',coalesce((SELECT json_object_agg(s.stream_id::text,s.days) FROM (
   SELECT d.stream_id,json_agg(d.local_date::text ORDER BY d.local_date) days FROM nas_cleanup_best14_days d
   WHERE d.load_id=nas_cleanup_best14_current() GROUP BY d.stream_id) s),'{}'::json))""",
                         'Best-14 ledger query')
        require(isinstance(body, dict) and isinstance(body.get('loaded'), list) and isinstance(body.get('days'), dict),
                'Best-14 ledger is invalid')
        require(all(type(sid) is int and isinstance(days, list) and all(isinstance(d, str) for d in days)
                    for sid, days in ((int(k), v) for k, v in body['days'].items())),
                'Best-14 ledger is invalid')
        self.best14 = {int(k): v for k, v in body['days'].items()}
        self.best14_loaded = {int(s) for s in body['loaded']}
        return self.best14

    def ke_survivors_loaded(self):
        """A completed Keep Everything survivor load (0286) is required before any KE day unit is
        prepared or admitted: one row is not proof that the covers were imported completely."""
        return self.query("SELECT to_json(EXISTS(SELECT 1 FROM nas_cleanup_ke_survivor_loads))",
                          'KE survivor query') is True

    def save(self, phase, **values):
        require(not self.ownership_unreadable, 'unreadable ownership record must be preserved')
        with (self.root / 'ownership.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self._save(phase, **values)

    def _save(self, phase, **values):
        self.status.update(values, phase=phase, updated_at=utcnow().isoformat(), dry_run=self.dry_run)
        tmp = self.root / 'status.tmp'
        with tmp.open('w') as f:
            json.dump(self.status, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        tmp.replace(self.root / 'status.json')
        directory = os.open(self.root, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        with (self.root / 'runner.jsonl').open('a') as f:
            f.write(json.dumps({'at': self.status['updated_at'], 'phase': phase, **values}) + '\n')
            f.flush()
            os.fsync(f.fileno())

    @contextmanager
    def heartbeat(self):
        stop = threading.Event()
        def pulse():
            while not stop.wait(60):
                if not self.owner_validated:
                    continue
                try:
                    with (self.root / 'ownership.lock').open('a') as lock:
                        fcntl.flock(lock, fcntl.LOCK_EX)
                        self._save(self.status.get('phase', 'starting'))
                except Exception:
                    self.stopping = True
                    self.status['shutdown_or_recovery_failed'] = True
                    self.status['recovery_error'] = 'ownership heartbeat failed'
                    self.alert('Ownership heartbeat failed; owner review required')
                    return
        thread = threading.Thread(target=pulse, daemon=True)
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join()

    def preparer(self):
        if not hasattr(self, 'prepare'):
            folder = str(self.repo / Path(PREPARER).parent)
            sys.path.insert(0, folder)  # The preparer imports its reviewed_scope sibling.
            try:
                spec = importlib.util.spec_from_file_location('prepare_keep28', self.repo / PREPARER)
                module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module)
            finally:
                sys.path.remove(folder)
            self.prepare = module
        return self.prepare

    def prepare_stream(self, sid, args, exclusions=FILE_EXCLUSIONS):
        """Only an evidenced atomic admission 409 may skip a stream, in its own mode's exclusions."""
        try:
            command([sys.executable, str(self.repo / PREPARER), '--stream', str(sid),
                     '--scope-cache', str(self.root / 'reviewed-scope-cache'), *args],
                    env=os.environ.copy(), timeout=PREPARE_TIMEOUT_SEC)
        except CommandFailed as exc:
            if exc.returncode == self.preparer().EXIT_ADMISSION_REJECTED:
                require('--submit' in args and '--atomic-admission' in args,
                        'rejection outside atomic admission')
                out = Path(args[args.index('--out') + 1])
                evidence = json.loads((out / 'admission-rejected.json').read_text())
                prefix = args[args.index('--label-prefix') + 1] + '-s' + str(sid) + '-'
                require(evidence['http_status'] == 409 and evidence['stream_id'] == sid
                        and isinstance(evidence['label'], str) and evidence['label'].startswith(prefix)
                        and isinstance(evidence['reason'], str) and len(evidence['reason']) <= 2048,
                        'invalid atomic admission rejection evidence')
                excluded = dict(self.status.get(exclusions) or {})
                excluded[str(sid)] = evidence
                self.save(self.status.get('phase', 'dry_run'), **{exclusions: excluded})
                self.step_failed('stream excluded after atomic admission rejection', reason='stream ' + str(sid))
                return False
            raise
        return True

    def stream_ready(self, sid, exclusions=FILE_EXCLUSIONS):
        return str(sid) not in (self.status.get(exclusions) or {})

    def write(self, sql, step):
        """One idempotent write transaction. Never emits SQL, connection strings or stderr."""
        self.preparer()
        try:
            proc = subprocess.run(['psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=sqlstate'],
                input=('BEGIN READ WRITE;' + sql + ';COMMIT;').encode(),
                env=self.prepare.pg_env(), capture_output=True, timeout=PSQL_TIMEOUT_SEC)
        except subprocess.TimeoutExpired:
            raise Halt(step + ': psql process timeout') from None
        except OSError:
            raise Halt(step + ': psql unavailable') from None
        if proc.returncode:
            raise Halt(step + ': database write rejected')

    def day_inventories(self, plan):
        """Queue and await the exact stream-day NAS inventory each directory-mode unit needs.
        True when every one is fresh, False when a STOP arrives first."""
        # A keep-20 swap is names mode (it names its clips), so it needs none.
        units = [u for u in plan['units'] if day_mode(u['relative_dir'], u['stream_id'] in self.keep_everything) == 'dir'
                 and not u.get('names')]
        if not units:
            return True
        encoded = base64.b64encode(json.dumps([{'dir': u['relative_dir'], 'd': u['local_date'], 'sid': u['stream_id'],
                                                 'tz': self.timezones[u['stream_id']]} for u in units]).encode()).decode()
        days = """WITH u AS (SELECT x->>'dir' dir,(x->>'d')::date d,(x->>'sid')::bigint sid,x->>'tz' tz
          FROM jsonb_array_elements(convert_from(decode('""" + encoded + """','base64'),'UTF8')::jsonb) x),
          r AS (SELECT DISTINCT c.recording_id rid,u.d,u.dir,u.sid FROM u JOIN recordings rec ON rec.account_id=47 AND rec.stream_id=u.sid
            JOIN recording_clips c ON c.recording_id=rec.id
            WHERE c.clip_start_at>=u.d::timestamp AT TIME ZONE u.tz AND c.clip_start_at<(u.d+1)::timestamp AT TIME ZONE u.tz
              AND left(c.display_path,length(u.dir)+1)=u.dir||'/' AND strpos(substr(c.display_path,length(u.dir)+2),'/')=0),
          q AS (SELECT r.* FROM r WHERE NOT EXISTS(SELECT 1 FROM nas_day_inventory_units ub WHERE ub.connection_id=13
            AND ub.recording_id=r.rid AND ub.local_date=r.d AND ub.state='completed'
            AND ub.completed_at>now()-interval '""" + DAY_INVENTORY_FRESH + """'
            AND NOT EXISTS(SELECT 1 FROM nas_cleanup_day_units prior WHERE prior.state='accounted' AND prior.stream_id=r.sid
              AND prior.local_date=r.d AND prior.relative_dir=r.dir AND (ub.leased_at IS NULL OR prior.updated_at>=ub.leased_at))))"""
        label = 'runner-day-%d-%s' % (plan['id'], utcnow().strftime('%Y%m%dt%H%M%S'))
        reason = 'cleanup runner: exact NAS inventory before day plan %d enable (read-only; no restore queued)' % plan['id']
        self.write(days + " INSERT INTO nas_restore_day_scope(recording_id,local_date,reason) SELECT rid,d,'" + reason
                   + "' FROM q ON CONFLICT DO NOTHING;" + days + " INSERT INTO nas_day_inventory_units(connection_id,label,recording_id,local_date,max_attempts)"
                   " SELECT 13,'" + label + "',rid,d,3 FROM q ON CONFLICT DO NOTHING", 'day inventory request')
        deadline = time.monotonic() + DAY_INVENTORY_WAIT_SEC
        while True:
            left = self.query(days + """ SELECT json_build_object('missing',(SELECT count(*) FROM q),
              'failed',(SELECT count(*) FROM q WHERE EXISTS(SELECT 1 FROM nas_day_inventory_units ub WHERE ub.connection_id=13
                AND ub.recording_id=q.rid AND ub.local_date=q.d AND ub.label='""" + label + """' AND ub.state='failed')))""",
                              'day inventory query')
            if left['missing'] == 0:
                return True
            require(left['failed'] == 0, 'stream-day NAS inventory failed')
            require(time.monotonic() < deadline, 'stream-day NAS inventory did not complete within the hour')
            if self.stopped():
                return False
            self.save('day_inventory', current_day_plan=plan['id'])
            time.sleep(DAY_INVENTORY_POLL_SEC)

    def query(self, sql, step='catalog query'):
        self.preparer()

        def execute():
            try:
                proc = subprocess.run(['psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=sqlstate'],
                    input=('BEGIN READ ONLY;' + sql + ';ROLLBACK;').encode(),
                    env=self.prepare.pg_env(), capture_output=True, timeout=PSQL_TIMEOUT_SEC)
            except subprocess.TimeoutExpired:
                raise ReadFailure('psql process timeout') from None
            except OSError:
                raise Halt(step + ': psql unavailable') from None
            if proc.returncode:
                # Never emit SQL, connection strings, stderr, or exception text.
                reason = self.prepare.transient_sql_failure(proc.stderr.decode(errors='replace'))
                if reason:
                    raise ReadFailure(reason)
                raise Halt(step + ': database query rejected')
            try:
                return json.loads(proc.stdout)
            except (ValueError, UnicodeError):
                raise Halt(step + ': invalid database response') from None
        return self.read(step, execute, PSQL_TIMEOUT_SEC)

    def call(self, method, path, body=None):
        return request(API + '/api/v1/service/nas-cleanup/' + path, os.environ['SERVICE_TOKEN'], method, body)

    def api(self, method, path, body=None):
        return self.read('plan report GET', lambda: self.call('GET', path), HTTP_TIMEOUT_SEC) if method == 'GET' else self.call(method, path, body)

    def day_control(self, pid, action, body, target):
        """POST a day-plan mutation. A 5xx or transport failure may follow a commit (a slow
        request outlives the proxy), so before any retry or refusal decision read the plan back
        and accept only the target mode under the same digest."""
        for delay in SHORT_READ_RETRY_DELAYS:
            try:
                return self.api('POST', 'day-plans/%d/%s' % (pid, action), body)
            except (MutationUnconfirmed, RequestConflict) as exc:
                refused, error = isinstance(exc, RequestConflict), str(exc)
            try:
                p = self.call('GET', 'day-plans/%d' % pid)
            except ReadFailure:
                p = None
            if p and p['id'] == pid and p['plan_sha256'] == body['plan_sha256'] and p['mode'] == target:
                return p
            if refused or delay is None:
                self.step_failed('day plan ' + action + ' unconfirmed', error)
                raise Halt('day plan ' + action + ' not confirmed')
            time.sleep(delay)

    def plan(self, pid):
        p = self.api('GET', 'plans/' + str(int(pid)))
        require(p['id'] == pid, 'plan identity differs')
        results(p)
        return p

    def active(self):
        return self.query("SELECT json_build_object('plans', (SELECT coalesce(json_agg(id),'[]') FROM nas_cleanup_plans WHERE mode='enabled'), 'batches', (SELECT count(*) FROM nas_cleanup_batches WHERE mode='enabled'), 'day_plans', (SELECT coalesce(json_agg(id),'[]') FROM nas_cleanup_day_plans WHERE mode='enabled'))", 'active execution query')

    def idle(self):
        active = self.active()
        require(not active['plans'] and active['batches'] == 0 and not active.get('day_plans'), 'another plan or batch is enabled')

    def alert(self, subject):
        # Must work even when state storage or email delivery is broken.
        critical(subject)
        try:
            self.notify(subject)
        except Exception:
            self.status['owner_notification_failed'] = True
            critical('owner email failed; operator intervention required')

    def step_failed(self, step, reason=None):
        # Callers supply fixed step names, never URLs, SQL, or exception text.
        critical('STEP FAILED: ' + step)
        try:
            with (self.root / 'runner.jsonl').open('a') as f:
                f.write(json.dumps({'at': utcnow().isoformat(), 'phase': 'step_failed', 'step': step, **({'reason': reason} if reason else {})}) + '\n')
        except Exception:
            pass  # Diagnostics must never block shutdown, even before initialize().

    def containing(self):
        """A latched failure or ownership loss: reads stop at once so containment proceeds."""
        return any(self.status.get(key) for key in ('last_error', 'shutdown_or_recovery_failed', 'recovery_error'))

    def read(self, step, action, attempt_timeout=None):
        """Run an idempotent read; retry a ReadFailure with bounded backoff, never while containing.
        attempt_timeout bounds one attempt; None never retries. Exhaustion raises Halt, which
        enclosing reads never retry. Mutations never come here."""
        deadline = time.monotonic() + READ_RETRY_CAP_SEC
        for attempt, delay in enumerate(READ_RETRY_DELAYS, 1):
            if attempt > 1 and self.containing():
                break
            try:
                return action()
            except ReadFailure as exc:
                reason = str(exc)
            if (attempt_timeout is None or delay is None or self.containing()
                    or time.monotonic() + delay + attempt_timeout > deadline):
                break
            self.step_failed(step, '%s; retry %d in %d s' % (reason, attempt, delay))
            time.sleep(delay)
        self.step_failed(step, reason)
        raise Halt(step + ': ' + reason) from None

    def master(self, enabled, emergency=False):
        """The controller owns the global switch. OFF pauses only our plan."""
        pid = self.status['current_plan']
        active = self.active()
        require(active['batches'] == 0 and active['plans'] in ([], [pid]),
                'unknown enabled plan or batch; owner review required')
        day = self.status.get('current_day_plan')
        require(active.get('day_plans', []) in ([], [day]), 'unknown enabled day plan; owner review required')
        if not enabled and active.get('day_plans'):
            p = self.day_plan(day)
            require(self.status.get('started_day_plan_sha256') == p['plan_sha256'], 'day execution ownership digest differs')
            if p['mode'] == 'enabled':
                self.day_control(day, 'control', {'plan_sha256': p['plan_sha256'], 'mode': 'paused',
                                                  'reason': 'cleanup runner stopped; owner recovery required'}, 'paused')
                require(self.day_plan(day)['mode'] == 'paused', 'owned day pause not confirmed')
        if enabled:
            self.finish_health()
            require(not emergency and not active['plans'] and pid,
                    'execution cannot be enabled')
            require(self.plan(pid)['master_deletion_enabled'] is True,
                    'controller must enable the runtime master before activation')
            return
        if active['plans']:
            plan = self.plan(pid)
            require(self.status.get('started_plan_sha256') == plan['plan_sha256'],
                    'execution ownership digest differs')
            if plan['mode'] in {'paused', 'retired'}:
                return  # Preserve a server pause/expiry committed after active().
            require(plan['mode'] == 'enabled', 'owned execution mode differs')
            self.api('POST', 'plans/' + str(pid) + '/control', {
                'plan_sha256': plan['plan_sha256'], 'mode': 'paused',
                'reason': ('completed: all items deleted or kept'
                           if all((row['state'] == 'deleted' and row['delete_ever_issued']) or certified_refusal(row)
                                  for row in results(plan)) else 'cleanup runner stopped; owner recovery required')})
            require(self.plan(pid)['mode'] == 'paused', 'owned pause not confirmed')
        self.status['phase'] = 'execution_off'

    def finish_admission(self):
        if not hasattr(self, 'admission'):
            path = self.finish_state.parent / 'install/admission.py'
            spec = importlib.util.spec_from_file_location('finish_admission', path)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            self.admission = module
        return self.admission

    def enable(self, plan):
        """Per-file enable, under D's admission gate and tick lock. D's existing
        gate orders attempt journals with lane-lock ownership. Acquire the tick
        lock only after proving no abandoned attempt. Keep the gate through the
        POST so a new D tick cannot mistake our lock for its own live attempt or
        spuriously report lane contention."""
        admission = self.finish_admission()
        while True:
            with admission.gate(self.finish_state):
                record = self._finish_health(admission)
                with (self.finish_state / 'lock').open('a') as tick:
                    try:
                        fcntl.flock(tick, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        pass
                    else:
                        require('tick' not in record['active'], 'interrupted finish tick requires reconciliation')
                        if self.stopped():
                            return False
                        self.api('POST', 'plans/' + str(plan['id']) + '/control', {'mode': 'enabled',
                            'plan_sha256': plan['plan_sha256'], 'approval_hours': 24,
                            'allow_long_approval': True, 'reason': REASON})
                        return True
            # Wait outside the gate and snapshot lock, then revalidate before
            # acquiring it again. No active cleanup is waiting here.
            with (self.finish_state / 'lock').open('a') as tick:
                fcntl.flock(tick, fcntl.LOCK_EX)

    def day_enable(self, plan):
        """Enable a day plan with no finish-verifier handshake: the day lane never
        touches per-file plans, so D's gate, tick lock and recovery state are not
        consulted. per_file_closed() already proved per-file cleanup inert."""
        if self.stopped():
            return False
        self.day_control(plan['id'], 'control', {'mode': 'enabled',
            'plan_sha256': plan['plan_sha256'], 'approval_hours': 24,
            'reason': DAY_REASON}, 'enabled')
        return True

    def per_file_closed(self):
        """The day lane's own fail-closed proof that per-file cleanup is closed.

        Per-file deletion is hard-off (#682), so its finish verifier can never
        refresh again; gating the day lane on it would deadlock it forever. The
        server plan is authoritative instead: every plan this owner ever issued
        recovery for is retired, no plan reports the master deletion switch on,
        and no recovery/shutdown latches are set. Read once per day run."""
        require(self.status['current_plan'] is None and self.status.get('next_plan') is None,
                'per-file cleanup ownership must close before day cleanup')
        require(not self.status.get('recovery_error') and self.status.get('shutdown_or_recovery_failed') is not True,
                'per-file recovery failure requires owner review before day cleanup')
        history = self.status.get('recovery_history')
        require(isinstance(history, dict) and history
                and all(isinstance(k, str) and re.fullmatch('[1-9][0-9]*', k) for k in history)
                and str(self.status.get('recovery_plan_id')) in history,
                'per-file recovery history is not a closed plan record')
        for pid in sorted(history, key=int):
            p = self.plan(int(pid))
            require(p['mode'] == 'retired', 'per-file cleanup plan is not retired')
            require(p.get('master_deletion_enabled') is False,
                    'per-file cleanup deletion switch is enabled')

    def validate_owner(self):
        # Controller pins this immutable activation manifest in owner.env.
        path = self.root / 'cleanup-owner.json'
        raw = path.read_bytes()
        require(hashlib.sha256(raw).hexdigest() == os.environ['CLEANUP_OWNER_SHA256'],
                'cleanup ownership manifest differs')
        owner = json.loads(raw)
        require(owner['schema'] == 'stoarama.cleanup-owner.v1'
                and self.status['owner_id'] == owner['owner_id']
                and re.fullmatch('[a-f0-9-]{36}', owner['owner_id'])
                and self.status.get('recovery_plan_id') is not None,
                'cleanup ownership is not initialized')
        if self.status['recovery_plan_id'] == owner['baseline_plan_id']:
            pid = self.status['current_plan'] or self.status.get('next_plan')
            require(pid == owner['initial_plan_id'] and
                    self.plan(pid)['plan_sha256'] == owner['initial_plan_sha256'],
                    'initial cleanup plan differs')
        self.finish_state = Path(owner['finish_state'])
        require(self.finish_state.is_absolute(), 'finish state must be explicit and absolute')
        self.owner_validated = True
        self.status['runner_pid'] = os.getpid()

    def owned_stop(self, raw):
        """This owner's STOP reason, or None when STOP is empty, foreign or invalid."""
        try:
            stop = json.loads(raw)
            require(stop['schema'] == STOP_SCHEMA and stop['owner_id'] == self.status['owner_id'], 'foreign STOP')
            return StopReason(stop['reason'])
        except (ValueError, KeyError, TypeError, Halt):
            return None

    def admit_finish(self):
        """Startup finish health, under the snapshot lock. With no owned plan, any
        refusal holds behind an idle owner STOP instead of latching; D's admission
        latch remains the human gate. Only this runner's own hold is ever released."""
        present = (self.root / 'STOP').exists()
        raw = (self.root / 'STOP').read_bytes() if present else None
        stop = self.owned_stop(raw) if present else None
        try:
            self.finish_health()
        except Exception:
            # An owned plan may be enabled: keep failure containment and drain.
            if self.status['current_plan'] or self.status.get('current_day_plan') or present and stop not in IDLE_STOPS:
                raise
            raise self.hold(stop) from None
        # finish_health can wait on D's gate; release only the exact hold read above,
        # never a STOP someone wrote meanwhile.
        if stop is StopReason.FINISH_ADMISSION_HOLD and (self.root / 'STOP').read_bytes() == raw:
            (self.root / 'STOP').unlink()
            self.status.pop('finish_recovery_kicked', None)

    def hold(self, stop):
        # Idempotent and cheap: launchd restarts a successful exit every hour.
        alert = self.publish_stop(StopReason.FINISH_ADMISSION_HOLD)
        kick = False
        if stop is StopReason.FINISH_ADMISSION_HOLD:
            # Never at the first (boot-time) hold: recovery's plan source needs DNS,
            # API, DB and a fresh NAS report, and a failed refresh latches D.
            # Once per unlatched episode, so a human reconcile is picked up.
            if self.finish_latched():
                self.status['finish_recovery_kicked'] = False
            elif not self.status.get('finish_recovery_kicked'):
                kick = self.status['finish_recovery_kicked'] = True
        self._save('stopped')
        return FinishHold(alert, kick)

    def finish_latched(self):
        try:
            return self.finish_admission().load(self.finish_state)['failed'] is not False
        except Exception:
            return True

    def held(self, hold):
        if hold.alert:
            self.alert('HELD: finish admission refused at startup; cleanup idle until finish recovery is clean')
        if hold.kick:
            try:
                command(['/bin/launchctl', 'kickstart', 'gui/%d/%s' % (os.getuid(), RECOVERY_LABEL)], timeout=30)
            except CommandFailed:
                self.alert('Finish recovery kickstart failed; cleanup stays held')

    def finish_health(self):
        admission = self.finish_admission()
        with admission.gate(self.finish_state):
            self._finish_health(admission)

    def _finish_health(self, admission):
        record = admission.load(self.finish_state)
        require(record['failed'] is False and record['recovery_required'] is False,
                'finish admission requires owner reconciliation')
        require(not admission.interrupted(self.finish_state, record, None),
                'interrupted finish attempt requires reconciliation')
        report = json.loads((self.finish_state / 'recovery.json').read_bytes())
        require(all(type(report[key]) is int and report[key] >= 0 for key in ('plan_id', 'problems', 'verified', 'delete_ever_issued')),
                'invalid finish recovery counts')
        prior = self.status['recovery_history'][str(report['plan_id'])]
        require(prior['sha256'] == report['plan_sha256'] and prior['issued'] == report['delete_ever_issued'],
                'finish recovery identity differs')
        require('refresh_error' not in report and report['problems'] == 0
                and report['verified'] == report['delete_ever_issued'],
                'finish recovery failed; cleanup must stop')
        require(0 <= (utcnow() - timestamp(report['checked_at'])).total_seconds() <= 7 * 3600,
                'finish recovery evidence is stale or future')

        return record

    def failure_egress_hint(self):
        # Containment may retry forever when the DB itself is unreachable.
        # Probe once after the first unsuccessful OFF attempt, not on each retry.
        if not hasattr(self, '_failure_egress_hint'):
            self._failure_egress_hint = db_egress_change()
        return self._failure_egress_hint

    def contain(self):
        # A pause is monotonic and digest-bound. After a lost/failed response,
        # re-read active execution and the exact plan before any further pause.
        # Never abandon a possibly enabled plan just because the network failed.
        delay = 15
        while True:
            try:
                self.master(False, emergency=True)
                return
            except Exception:
                self.status['shutdown_or_recovery_failed'] = True
                self.status['recovery_error'] = 'owned execution stop not confirmed'
                self.step_failed('owned execution stop')
                self.alert('Owned execution stop unconfirmed; supervising until contained' + self.failure_egress_hint())
                try:
                    self.save('failed')
                except Exception:
                    critical('containment latch write failed')
                time.sleep(delay)
                delay = min(delay * 2, 300)

    def stopped(self):
        return self.stopping or (self.root / 'STOP').exists()

    def write_note(self, subject, text):
        try:
            fd = os.open(self.root / 'notes.jsonl', os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(fd, 'a') as f:
                os.fchmod(f.fileno(), 0o600)
                f.write(json.dumps({'at': utcnow().isoformat(), 'subject': subject, 'text': text}) + '\n')
                f.flush()
                os.fsync(f.fileno())
            directory = os.open(self.root, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
            return True
        except Exception:
            self.status['owner_notification_failed'] = True
            critical('owner note write failed; operator intervention required')
            return False

    def check_delivery(self):
        if os.environ.get('CLEANUP_OWNER_EMAIL'):
            require(os.environ.get('EMAIL_FROM') and os.environ.get('EMAIL_RESEND_API_KEY'),
                    'owner email configuration missing')
        # Check storage on every startup, even if today's daily note was sent.
        title, plain, _ = render_email(self.status, 'daily progress startup', utcnow())
        require(self.write_note(title, plain), 'owner note write failed')

    def notify(self, subject):
        # Establish the old minimal payload before rendering. Formatting failures
        # must never suppress an owner notification or expose exception details.
        text = json.dumps({k: self.status.get(k) for k in ('phase', 'deleted_files', 'deleted_bytes', 'current_plan', 'last_error')})
        title, plain, rich = '[Stoarama NAS cleanup] ' + subject, text, None
        try:
            title, plain, rich = render_email(self.status, subject, utcnow())
        except Exception:
            pass  # No exception strings: this is also the emergency alert path.
        written = self.write_note(title, plain)
        if os.environ.get('CLEANUP_OWNER_EMAIL'):
            require(os.environ.get('EMAIL_FROM') and os.environ.get('EMAIL_RESEND_API_KEY'),
                    'owner email configuration missing')
            payload = {'from': os.environ['EMAIL_FROM'], 'to': [os.environ['CLEANUP_OWNER_EMAIL']],
                       'subject': title, 'text': plain}
            if rich is not None:
                payload['html'] = rich
            reply = request('https://api.resend.com/emails', os.environ['EMAIL_RESEND_API_KEY'], 'POST', payload)
            require(bool(reply.get('id')), 'owner email delivery not accepted')
        require(written, 'owner note write failed')

    def progress(self):
        # Expand each relevant immutable manifest once, including legacy item rows.
        rows = self.query("""WITH receipts AS MATERIALIZED (
          SELECT i.plan_id,i.ordinal,i.updated_at FROM nas_cleanup_items i
          JOIN nas_cleanup_plans p ON p.id=i.plan_id
          WHERE p.account_id=47 AND p.connection_id=13 AND i.state='deleted' AND i.delete_ever_issued),
          facts AS MATERIALIZED (
          SELECT p.id,m.ordinal,(m.item->>'stream_id')::bigint stream_id,
            (m.item->>'size_bytes')::bigint size_bytes
          FROM (SELECT DISTINCT plan_id FROM receipts) r JOIN nas_cleanup_plans p ON p.id=r.plan_id
          CROSS JOIN LATERAL jsonb_array_elements(p.manifest) WITH ORDINALITY m(item,ordinal))
          SELECT coalesce(json_agg(x),'[]') FROM (
          SELECT f.stream_id,count(*) files,sum(f.size_bytes) bytes,
            count(*) FILTER (WHERE i.updated_at>now()-interval '24 hours') recent_files,
            coalesce(sum(f.size_bytes) FILTER (WHERE i.updated_at>now()-interval '24 hours'),0) recent_bytes
          FROM receipts i JOIN facts f ON f.id=i.plan_id AND f.ordinal=i.ordinal
          GROUP BY 1 ORDER BY 1) x""", 'progress query')
        self.add_stream_names(rows)
        self.save(self.status.get('phase', 'starting'), deleted_files=sum(r['files'] for r in rows),
                  deleted_bytes=sum(r['bytes'] for r in rows), per_stream=rows,
                  deleted_24h_files=sum(r.get('recent_files', 0) for r in rows),
                  deleted_24h_bytes=sum(r.get('recent_bytes', 0) for r in rows))
        today = utcnow().date().isoformat()
        if self.status.get('last_note_day') != today:
            self.notify('daily progress ' + today)
            self.save(self.status['phase'], last_note_day=today, daily_note={
                'files': self.status['deleted_files'], 'bytes': self.status['deleted_bytes'],
                'current_plan': self.status['current_plan'],
                'certified_refusals': self.status.get('certified_refusals')})

    def record_refusals(self, plan):
        rows = sorted(results(plan), key=lambda row: row['ordinal'])
        refused = [row for row in rows if certified_refusal(row)]
        if not refused:
            return
        streak = longest = 0
        for row in rows:
            streak = streak + 1 if certified_refusal(row) else 0
            longest = max(longest, streak)
        summary = {'plan_id': plan['id'], 'files': len(refused), 'plan_files': len(plan['items']),
                   'consecutive': longest, 'ordinals': [row['ordinal'] for row in refused[:20]]}
        if self.status.get('certified_refusals') != summary:
            self.save(self.status.get('phase', 'monitoring'), certified_refusals=summary)
            require(self.write_note('Certified cleanup refusals', json.dumps(summary)), 'owner refusal note write failed')
        require(len(refused) * 100 <= len(plan['items']) and longest <= 5,
                'certified refusals exceed 1% of plan or five consecutive files; owner review required')

    def add_stream_names(self, rows):
        # Cosmetic only: a failed name lookup must never block progress or alerts.
        try:
            ids = sorted({int(r['stream_id']) for r in rows if r.get('stream_id') is not None})
            if not ids:
                return
            names = self.query("SELECT coalesce(json_object_agg(id,name),'{}') FROM streams WHERE id = ANY(ARRAY["
                               + ','.join(str(i) for i in ids) + "]::bigint[])")
            for r in rows:
                name = names.get(str(r.get('stream_id'))) if isinstance(names, dict) else None
                if isinstance(name, str):
                    r['stream_name'] = name
        except Exception:
            pass

    def catalog(self, plan):
        encoded = base64.b64encode(json.dumps(plan['items']).encode()).decode()
        pid = int(plan['id'])
        return self.query("""WITH wanted AS (SELECT e->>'kind' kind,(e->>'source_id')::bigint source_id
          FROM jsonb_array_elements(convert_from(decode('""" + encoded + """','base64'),'UTF8')::jsonb) e),
          raw AS (SELECT 'raw' kind,c.id source_id,r.stream_id,c.size_bytes,lower(c.sha256) sha256,
            c.clip_start_at start_at,c.clip_end_at end_at,c.object_key,c.bucket,c.display_path relative_path,ARRAY[c.id] source_ids
            FROM wanted w JOIN recording_clips c ON w.kind='raw' AND w.source_id=c.id
            JOIN recordings r ON r.id=c.recording_id WHERE r.account_id=47),
          col AS (SELECT 'collated' kind,o.id source_id,r.stream_id,o.size_bytes,lower(o.sha256) sha256,
            o.start_at,o.end_at,o.object_key,'""" + os.environ.get('R2_BUCKET', 'stoarama').replace("'", "''") + """'::text bucket,
            'joined/'||o.nas_relative_path relative_path,o.source_clip_ids source_ids
            FROM wanted w JOIN recording_collation_outputs o ON w.kind='collated' AND o.id=w.source_id
            JOIN recording_collation_hours h ON h.id=o.collation_hour_id JOIN recordings r ON r.id=h.recording_id WHERE r.account_id=47),
          cat AS (SELECT * FROM raw UNION ALL SELECT * FROM col)
          SELECT json_build_object('items',(SELECT coalesce(json_agg(x),'[]') FROM (
            SELECT cat.*,(SELECT json_agg(json_build_object('source_id',c.id,'stream_id',r.stream_id,
              'start_at',c.clip_start_at,'end_at',c.clip_end_at,'bucket',c.bucket))
              FROM recording_clips c JOIN recordings r ON r.id=c.recording_id
              WHERE r.account_id=47 AND c.id=ANY(cat.source_ids)) sources FROM cat) x),
            'delivery_keep_overlap',(SELECT count(*) FROM cat WHERE delivery_nas_held(kind,source_id,relative_path,sha256,size_bytes)),
            'protected_overlap',(SELECT count(*) FROM nas_cleanup_reserved_files f JOIN wanted w USING(kind,source_id)
              WHERE f.account_id=47 AND f.connection_id=13 AND f.label<>(SELECT label FROM nas_cleanup_plans WHERE id=""" + str(pid) + ")))")

    def await_dry(self, pid):
        deadline = time.monotonic() + 20 * 3600
        while True:
            if self.stopped():
                return None
            self.finish_health()
            p = self.plan(pid)
            require(p['master_deletion_enabled'] is True, 'controller runtime master is OFF')
            if dry_state(p):
                return p
            require(time.monotonic() < deadline, 'dry run timed out')
            self.progress()
            time.sleep(60)

    def stream_summary_path(self, sid):
        bucket = os.environ.get('R2_BUCKET', 'stoarama')
        # Catalog-only density hints predate reviewed-folder/frozen-file filtering.
        key = hashlib.sha256((POLICY_SHA + '\n' + bucket + '\nreviewed-frozen-v1').encode()).hexdigest()
        return self.root / 'stream-summaries' / key / str(sid) / 'summary.json'

    def stream_order(self):
        # Ranking hints only. Each admission still reruns the scoped preparer
        # query and all dry-run/verification gates. Never query a global catalog.
        scores = {}
        for sid in sorted(self.windows):
            if self.stopped():
                return []
            if not self.stream_ready(sid):
                continue
            path = self.stream_summary_path(sid)
            summary = json.loads(path.read_text()) if path.exists() else None
            if summary is None or not 0 <= time.time() - summary['observed_at_epoch'] < STREAM_SUMMARY_TTL_SEC:
                if not self.prepare_stream(sid, ['--summary-only', '--out', str(path.parent)]):
                    continue
                summary = json.loads(path.read_text())
            files, size = summary['recoverable_files'], summary['recoverable_bytes']
            require(summary['policy_sha256'] == POLICY_SHA and summary['streams'] == [sid]
                    and summary['bucket'] == os.environ.get('R2_BUCKET', 'stoarama')
                    and type(files) is int and type(size) is int and files >= 0 and size >= files
                    and (files > 0 or size == 0)
                    and 0 <= time.time() - summary['observed_at_epoch'] < STREAM_SUMMARY_TTL_SEC,
                    'invalid stream ranking summary')
            scores[sid] = Fraction(size, files) if files else Fraction(0)
        return sorted(scores, key=lambda sid: (-scores[sid], sid))

    def pick(self, lookahead=False):
        excluded = ','.join(str(int(k)) for k in self.status.get('excluded_streams', {}))
        ids = self.query("""SELECT coalesce(json_agg(id ORDER BY id),'[]') FROM nas_cleanup_plans p
          WHERE account_id=47 AND connection_id=13 AND mode='dry_run'
          AND id<>""" + str(self.status['current_plan'] or 0) + """
          AND report_sha256='""" + POLICY_SHA + """' AND label NOT LIKE '%-nasonly-%' AND EXISTS(SELECT 1 FROM nas_cleanup_items WHERE plan_id=p.id)
          AND NOT p.manifest @> '[{"permit_reason":"durham_stitch_certified"}]'::jsonb
          AND NOT EXISTS(SELECT 1 FROM nas_cleanup_items WHERE plan_id=p.id
            AND (state<>'would_delete' OR delete_ever_issued OR updated_at<=now()-interval '20 hours'))""" +
          (" AND NOT EXISTS(SELECT 1 FROM jsonb_array_elements(p.manifest) e WHERE (e->>'stream_id')::bigint IN (" + excluded + "))" if excluded else ''))
        if ids:
            return ids[0]
        for sid in self.stream_order():
            if not self.stream_ready(sid):
                continue
            if self.stopped():
                return None
            # A new prefix per admission avoids immutable-label reuse, even on one day.
            prefix = 'k28auto-' + utcnow().strftime('%Y%m%d-%H%M%S')
            out = self.root / 'plans' / (prefix + '-s' + str(sid))
            if not self.prepare_stream(sid, ['--max-bytes', str(PLAN_CAP), '--max-plans', '1',
                    '--label-prefix', prefix, '--out', str(out), '--api', API, '--submit',
                    '--atomic-admission']):
                continue
            summary = json.loads((out / 'summary.json').read_text())
            # Reservations changed eligibility; rank the remainder freshly on
            # the next pass. A crash can only leave a stale ranking hint.
            self.stream_summary_path(sid).unlink(missing_ok=True)
            require(not summary['rejected_at_admission'], 'preparer rejected an uncertain file')
            if summary['receipts']:
                require(len(summary['receipts']) == 1, 'preparer admitted more than one plan')
                receipt = summary['receipts'][0]
                if '-nasonly-' in receipt.get('label', ''):
                    # No R2 copy: the standing approval can never enable it. Leave it parked
                    # in dry run (its items stay reserved) and move on to the next stream.
                    continue
                return receipt['id']
        if lookahead or self.stopped():
            return None  # Current/reserved work is expected; never claim completion here.
        # The preparer excludes reserved files. Never call that a completed cleanup.
        excluded = ','.join(str(int(k)) for k in self.status.get('excluded_streams', {}))
        pending = self.query("""SELECT count(*) FROM nas_cleanup_items i JOIN nas_cleanup_plans p ON p.id=i.plan_id
          WHERE p.account_id=47 AND p.connection_id=13 AND i.state<>'deleted'
          AND NOT p.manifest @> '[{"permit_reason":"durham_stitch_certified"}]'::jsonb
          AND (p.mode<>'retired' OR i.delete_ever_issued)""" +
          (" AND NOT (p.mode='dry_run' AND NOT i.delete_ever_issued AND i.state='would_delete' AND i.recovery IN (" + ','.join("'" + value + "'" for value in sorted(RECOVERY)) + ") AND (coalesce(i.item,p.manifest->(i.ordinal-1))->>'stream_id')::bigint IN (" + excluded + "))" if excluded else ''))
        require(pending == 0, 'no eligible work but reserved or uncertain files remain')
        if self.status.get('excluded_streams'):
            self.save('excluded_streams_remaining')
            return None  # Preserve unrelated pending/uncertain-work stops above.
        self.confirm_empty()
        return None

    def excluded_plan(self, plan):
        excluded = self.status.get('excluded_streams') or {}
        if not any(str(item['stream_id']) in excluded for item in plan['items']):
            return False
        require(dry_state(plan), 'excluded plan dry run is incomplete')  # Never abandon live observations.
        require(not self.status.get('started_plan_sha256'), 'excluded plan has execution ownership')
        # Park read-only reservations; never clear an execution/recovery owner.
        self.save('dry_run', current_plan=None, parked_unenabled_plan=plan['id'])
        return True

    def confirm_empty(self):
        # Inventory/acks can outlive a deletion receipt. Only confirmed deleted
        # identities are subtracted. Unmapped files and invalid spans block completion.
        policy = [{'id': sid, 'a': a.isoformat(), 'b': b.isoformat()}
                  for sid, (a, b) in self.windows.items()]
        encoded = base64.b64encode(json.dumps(policy).encode()).decode()
        count = self.query("""WITH w AS (SELECT (e->>'id')::bigint id,
          (e->>'a')::timestamptz a,(e->>'b')::timestamptz b
          FROM jsonb_array_elements(convert_from(decode('""" + encoded + """','base64'),'UTF8')::jsonb) e),
          deleted AS (SELECT p.manifest->(i.ordinal-1) e FROM nas_cleanup_items i
            JOIN nas_cleanup_plans p ON p.id=i.plan_id
            WHERE p.account_id=47 AND p.connection_id=13 AND i.state='deleted' AND i.delete_ever_issued),
          files AS (
            SELECT 'raw' kind,c.id source_id,r.stream_id,c.clip_start_at a,c.clip_end_at b,
              f.relative_path path,f.sha256 sha,f.size_bytes size,
              (f.relative_path=c.display_path AND f.sha256=lower(c.sha256) AND f.size_bytes=c.size_bytes) valid
            FROM nas_inventory_files f LEFT JOIN recording_clips c ON c.id=f.clip_id
            LEFT JOIN recordings r ON r.id=c.recording_id
            WHERE f.connection_id=13 AND f.state='present'
            UNION ALL
            SELECT 'collated',o.id,r.stream_id,o.start_at,o.end_at,'joined/'||o.nas_relative_path,a.sha256,a.size_bytes,
              (a.sha256=lower(o.sha256) AND a.size_bytes=o.size_bytes)
            FROM recording_collation_output_acks a JOIN recording_collation_outputs o ON o.id=a.output_id
            JOIN recording_collation_hours h ON h.id=o.collation_hour_id JOIN recordings r ON r.id=h.recording_id
            WHERE a.connection_id=13)
          SELECT count(*) FROM files f LEFT JOIN w ON w.id=f.stream_id
          WHERE NOT EXISTS(SELECT 1 FROM deleted d WHERE d.e->>'kind'=f.kind
            AND (d.e->>'source_id')::bigint=f.source_id AND d.e->>'relative_path'=f.path
            AND d.e->>'sha256'=f.sha AND (d.e->>'size_bytes')::bigint=f.size)
          AND (w.id IS NULL OR f.valid IS NOT TRUE OR f.a IS NULL OR f.b IS NULL
            OR f.b<=f.a OR f.a<'2020-01-01' OR f.b>='2028-01-01' OR NOT(f.a<w.b AND f.b>w.a))""")
        require(count == 0, 'outside-window or uncertain NAS files remain; owner reconciliation needed')

    def recovery(self, plan):
        # No API route exists at this revision. CLI GETs the plan and HEADs every issued R2 object.
        issued = sum(x['delete_ever_issued'] for x in results(plan))

        def check():
            try:
                proc = subprocess.run([str(bound_launcher()), 'nas-cleanup', 'verify-recovery',
                    '--plan-id', str(plan['id']), '--backend-api-url', API],
                    env=os.environ.copy(), capture_output=True, timeout=1800)
            except subprocess.TimeoutExpired:
                raise ReadFailure('recovery CLI timeout') from None
            except OSError:
                raise Halt('recovery CLI unavailable') from None
            except CLIBindingError:
                raise Halt('recovery CLI binding invalid') from None
            try:
                summary = json.loads(proc.stdout)
            except (ValueError, UnicodeError):
                # A failed CLI GET has no JSON summary; never log its stderr.
                if proc.returncode:
                    raise ReadFailure('recovery CLI read failed') from None
                raise Halt('invalid recovery summary') from None
            require(isinstance(summary, dict) and all(key in summary for key in (
                    'plan_id', 'plan_sha256', 'items', 'delete_ever_issued',
                    'verified', 'problems', 'checked_at')), 'recovery verifier contract: required field missing')
            require(summary['plan_id'] == plan['id'] and summary['plan_sha256'] == plan['plan_sha256']
                    and summary['items'] == len(plan['items']) and summary['delete_ever_issued'] == issued,
                    'R2 recovery report identity differs')
            problems = summary.get('problems')
            if (problems and summary.get('by_status', {}).get('head_error') == problems
                    and len(summary.get('problem_items', [])) == problems
                    and all(x.get('status') == 'head_error' for x in summary['problem_items'])):
                raise ReadFailure('recovery object HEAD failed')
            require(proc.returncode == 0, 'recovery CLI failed')
            return summary
        r = self.read('recovery verification', check)  # No attempt timeout: a verifier failure latches, as in finish.
        require(r['verified'] == issued and r['problems'] == 0, 'R2 recovery verification failed')
        require(timestamp(r['checked_at']) <= utcnow(), 'recovery time is in the future')
        if plan['mode'] == 'dry_run' and issued == 0:
            require(all(row['delete_ever_issued'] is False for row in results(plan)),
                    'recovery verifier contract: invalid issuance flag')
            with (self.root / 'runner.jsonl').open('a') as output:
                output.write(json.dumps(dict(at=utcnow().isoformat(), phase='recovery_not_published',
                    plan_id=plan['id'], plan_sha256=plan['plan_sha256'],
                    reason='zero-issued dry_run: verified, not published', report=r)) + '\n')
                output.flush(); os.fsync(output.fileno())
            return  # Preserve the last real execution checkpoint and its report.
        path = self.root / ('recovery-' + str(plan['id']) + '.json')
        tmp = path.with_suffix('.tmp')
        with tmp.open('w') as output:
            json.dump(r, output); output.flush(); os.fsync(output.fileno())
        tmp.replace(path)
        # save() fsyncs the shared directory before releasing ownership.
        history = dict(self.status['recovery_history'])
        history[str(plan['id'])] = {'sha256': plan['plan_sha256'], 'issued': issued}
        self.save('recovery_verified', recovery_history=history, recovery_issued=issued, recovery_plan_id=plan['id'],
                  recovery_plan_sha256=plan['plan_sha256'])

    def drain(self, pid):
        deadline = time.monotonic() + 900
        while self.query("SELECT count(*) FROM nas_cleanup_items WHERE plan_id=" + str(int(pid))
                        + " AND (state='delete_issued' OR (state='leased' AND lease_expires_at>now()))", 'receipt drain query'):
            require(time.monotonic() < deadline, 'execution receipts did not drain; owner reconciliation needed')
            self.progress()
            time.sleep(30)

    def finish(self, plan):
        self.master(False, emergency=True)
        self.drain(plan['id'])
        plan = self.plan(plan['id'])
        self.recovery(plan)
        # Verification can race a manual pause: classify a fresh report before close.
        plan = self.plan(plan['id'])
        self.record_refusals(plan)
        state = execution_state(plan)
        require(state in {'done', 'expired'}, 'plan paused for a non-expiry reason')
        require_certain_receipts(plan)
        if state == 'done' or any(not r['delete_ever_issued'] for r in results(plan)):
            if plan['mode'] == 'enabled':
                self.api('POST', 'plans/' + str(plan['id']) + '/control', {
                    'plan_sha256': plan['plan_sha256'], 'mode': 'paused',
                    'reason': 'completed: all items deleted or kept'})
                plan = self.plan(plan['id'])
                require(plan['mode'] == 'paused' and execution_state(plan) == 'done',
                        'completion pause was not confirmed')
            try:
                closed = self.api('POST', 'plans/' + str(plan['id']) + '/close', {
                    'expected_plan_sha256': plan['plan_sha256'], 'reason': 'Standing approval: ' + state +
                    '; retain issued R2 holds and replan never-issued remainder.'})
            except RequestConflict:
                raise Halt('cleanup close refused; owner review required') from None
            require(closed['id'] == plan['id'] and closed['plan_sha256'] == plan['plan_sha256']
                    and closed['mode'] == 'retired', 'close was not confirmed')
            # A late receipt can contradict the last pre-close report. Keep
            # ownership until the server's committed state and evidence agree.
            final = self.plan(plan['id'])
            require(final['plan_sha256'] == plan['plan_sha256'] and final['mode'] == 'retired',
                    'closed plan identity or mode differs; owner review required')
            require_certain_receipts(final)
        self.save('batch_complete', current_plan=None, started_plan_sha256=None)
        self.progress()

    def client_aborts(self):
        aborted = self.query("SELECT coalesce((nas_cleanup_status->>'aborted_groups')::bigint,0) FROM connections WHERE id=13",
                             'cleanup abort query')
        require(type(aborted) is int and aborted >= 0, 'invalid cleanup abort count')
        return aborted

    def check_aborts(self, plan):
        # The client's counter is per process: a restart lowers it and resets
        # the baseline, as does any item leaving pending/leased.
        settled = sum(r['state'] not in {'pending', 'leased', 'would_delete'} for r in results(plan))
        aborted = self.client_aborts()
        if self.abort_base is None or self.abort_base[0] != settled or aborted < self.abort_base[1]:
            self.abort_base = (settled, aborted)
        require(aborted - self.abort_base[1] < ABORT_LIMIT,
                'cleanup execution keeps aborting without progress; owner review required')

    def monitor(self, pid):
        self.abort_base = None
        while True:
            require(not self.status.get('shutdown_or_recovery_failed') and not self.status.get('recovery_error'),
                    'live ownership failure requires shutdown')
            self.finish_health()
            p = self.plan(pid)
            self.record_refusals(p)
            state = execution_state(p)
            if state != 'running':
                self.finish(p)
                return
            # A running plan we own must still see the master ON; anything else is a mismatch.
            require(p.get('master_deletion_enabled') is True, 'master switch mismatch during execution')
            active = self.active()
            require(active['batches'] == 0 and active['plans'] in ([], [pid]),
                    'concurrent cleanup execution')
            if not active['plans']:
                # Auto-pause can commit between the report and catalog read.
                # Reclassify only our plan; unknown execution still stops above.
                p = self.plan(pid)
                require(execution_state(p) != 'running',
                        'owned running plan missing from active execution')
                self.finish(p)
                return
            self.check_aborts(p)
            if self.status.get('next_plan') is not None:
                dry_state(self.plan(self.status['next_plan']))  # A failed lookahead stops and alerts too.
            # STOP/SIGTERM drains the active plan naturally; never pause it for deployment.
            self.progress()
            time.sleep(60)

    def run(self):
        # A rejected kickstart is read-only, including the outer failure handler.
        self.check_restart()
        if not self.owner_validated:
            self.validate_owner()
        self.finish_health()
        active = self.active()
        pid = self.status['current_plan']
        if not active['plans']:
            self.master(False, emergency=True)
            require(active['batches'] == 0, 'another batch is enabled')
        else:
            require(active['plans'] == [pid] and active['batches'] == 0,
                    'unknown enabled plan or batch; owner review required')
            require(not self.dry_run and not self.status.get('last_error'),
                    'enabled plan cannot be resumed by this runner')
            p = self.plan(pid)
            require(p['mode'] == 'enabled' and execution_state(p) in {'running', 'done'}
                    and self.status.get('started_plan_sha256') == p['plan_sha256']
                    and timestamp(p['approved_until']) > utcnow()
                    and p['master_deletion_enabled'] is True,
                    'saved enabled plan is unhealthy; owner review required')
        require(not self.status.get('last_error'), 'failure is latched; owner must review before restart')
        require(not self.status.get('current_day_plan'), 'day cleanup ownership must close before per-file cleanup')
        require(not self.status.get('lookahead_pending'), 'lookahead admission interrupted; owner must reconcile its label before restart')
        self.load_policy()
        require(not self.status.get('deferred_streams'),
                'prior deferred failure requires owner review before restart')
        self.load_day_windows()
        require({int(k) for k in self.status.get('excluded_streams', {})} <= set(self.windows),
                'excluded stream outside pinned policy; owner review required')
        self.check_delivery()
        if active['plans']:
            self.monitor(pid)
        elif pid:
            p = self.plan(pid)
            require(p['mode'] != 'enabled', 'plan became enabled during startup')
            if p['mode'] == 'paused':
                require(not self.dry_run, 'dry-run cannot reconcile an interrupted execution')
                self.finish(p)
        self.idle()
        self.progress()  # Accepted owner delivery before any deletion is enabled.
        while not self.stopped():
            pid = self.status['current_plan'] or self.status.get('next_plan') or self.pick()
            if pid is None:
                self.save('stopped' if self.stopped() else 'excluded_streams_remaining' if self.status.get('excluded_streams') else 'complete', current_plan=None)
                return
            self.save('dry_run', current_plan=pid, next_plan=None if pid == self.status.get('next_plan') else self.status.get('next_plan'))
            p = self.await_dry(pid)
            if p is None:
                break
            size = verify(p, self.catalog(p), self.windows, utcnow())
            if self.excluded_plan(p):
                continue
            if self.dry_run:
                self.save('dry_run_pass', proposed_bytes=size)
                return
            if self.stopped():
                break
            # Admission is read-only on the NAS under the controller's master.
            # Never prepare more than one successor. Its own independent
            # verification and every enable gate run after this plan closes.
            if self.status.get('next_plan') is None:
                # A lost response/crash must not silently admit another plan
                # on restart. Ambiguous admission requires owner reconciliation.
                self.save('dry_run', lookahead_pending=True)
                successor = self.pick(lookahead=True)
                self.save('dry_run', next_plan=successor, lookahead_pending=False)
            if self.excluded_plan(p):
                continue
            self.idle()
            self.master(True)
            if self.stopped():
                self.master(False)
                break
            # Recheck before enable; observations must still be fresh.
            p = self.plan(pid)
            require(verify(p, self.catalog(p), self.windows, utcnow()) == size, 'plan size changed before enable')
            self.idle()
            self.save('enabling', current_plan=pid, started_plan_sha256=p['plan_sha256'])
            if self.stopped():
                self.master(False)
                break
            if not self.enable(p):
                break
            self.monitor(pid)
        self.save('stopped')

    def day_reconciled(self, p):
        """The plan's units an operator named (DAY_RECONCILED) whose file-by-file evidence holds now in the
        server's records (day_accounted_sql); an entry alone reconciles nothing."""
        return frozenset(v['unit_id'] for v in (self.status.get(DAY_RECONCILED) or {}).values()
                         if v['plan_id'] == p['id'] and v['plan_sha256'] == p['plan_sha256']
                         and self.query(day_accounted_sql(v['unit_id'], p['id'], v['plan_sha256'], v['inventory_label']),
                                        'day reconciliation evidence') is True)

    def day_plan(self, pid):
        p = self.api('GET', 'day-plans/' + str(int(pid)))
        require(p['id'] == pid, 'day plan identity differs')
        return p

    def day_swap(self, u):
        sid = u['stream_id']
        return day_swap(self.windows[sid], self.timezones[sid], u['relative_dir'], date.fromisoformat(u['local_date']))

    def day_catalog(self, plan):
        """Read-only per directory-day: held and in-window catalogued clips, delivery path holds, the Keep
        Everything name copies (kept intact for the later KE change, unused here), and which catalogued clips
        of the day are GSS delivery sources (a live or rollback generation, held unless the server's live R2
        proof covers their outputs)."""
        rows = [{'dir': u['relative_dir'], 'd': u['local_date'], 'sid': u['stream_id'], 'tz': self.timezones[u['stream_id']],
                 'ws': self.windows[u['stream_id']][0].isoformat(), 'we': self.windows[u['stream_id']][1].isoformat(),
                 'names': u.get('names') or [], 'ke': u['stream_id'] in self.keep_everything, 'swap': self.day_swap(u)}
                for u in plan['units']]
        encoded = base64.b64encode(json.dumps(rows).encode()).decode()
        # The day's catalogued clips: those starting in the local day, or for a
        # keep-20 swap exactly its named clips (every other clip stays). A swap
        # reads its own hold (0306), which decides GSS sources against their
        # stitched copies on the NAS, so it asks no R2 GSS proof.
        units = """WITH u AS (SELECT x->>'dir' dir,(x->>'d')::date d,(x->>'sid')::bigint sid,x->>'tz' tz,
            (x->>'ws')::timestamptz ws,(x->>'we')::timestamptz we,x->'names' names,(x->>'ke')::boolean ke,(x->>'swap')::boolean swap
          FROM jsonb_array_elements(convert_from(decode('""" + encoded + """','base64'),'UTF8')::jsonb) x),
          c AS (SELECT u.dir,u.d,c.id,(c.clip_start_at<u.we AND c.clip_end_at>u.ws) inside,u.swap,u.ke FROM u
            JOIN recordings r ON r.account_id=47 AND r.stream_id=u.sid JOIN recording_clips c ON c.recording_id=r.id
            WHERE NOT u.swap AND c.clip_start_at>=u.d::timestamp AT TIME ZONE u.tz AND c.clip_start_at<(u.d+1)::timestamp AT TIME ZONE u.tz
              AND left(c.display_path,length(u.dir)+1)=u.dir||'/' AND strpos(substr(c.display_path,length(u.dir)+2),'/')=0
            UNION ALL
            SELECT u.dir,u.d,c.id,(c.clip_start_at<u.we AND c.clip_end_at>u.ws) inside,u.swap,u.ke FROM u
            CROSS JOIN LATERAL jsonb_array_elements(u.names) n
            JOIN recording_clips c ON c.display_path=u.dir||'/'||(n->>'name')
            JOIN recordings r ON r.id=c.recording_id AND r.account_id=47 AND r.stream_id=u.sid
            WHERE u.swap)"""
        # Per Keep Everything name, against the stream's catalogued clips of that path and size (the preparer's
        # rule): unlive, none whose own raw R2 object is live (a stitched output is not the same content);
        # mismatch, one whose catalogued and present NAS inventory sha256 differ; hashless, none with both.
        catalog = self.query(units + """,
          cov AS (SELECT DISTINCT v.clip_id FROM nas_cleanup_day_swap_covers(ARRAY(SELECT c.id FROM c WHERE c.swap)) v),
          ke_held AS MATERIALIZED (SELECT clip_id FROM nas_cleanup_day_ke_clips_held(ARRAY(SELECT DISTINCT c.id FROM c WHERE c.ke AND NOT c.swap))),
          ke_covered AS MATERIALIZED (
            SELECT clip_id FROM nas_cleanup_ke_survivor_covers(ARRAY(SELECT DISTINCT c.id FROM c))
            UNION
            SELECT clip_id FROM nas_cleanup_ke_v3_stitched_covers(ARRAY(SELECT DISTINCT c.id FROM c), false)
            UNION
            SELECT rc.id AS clip_id
            FROM recording_clips rc
            JOIN ke_v3_custody v ON v.object_key=rc.object_key AND v.size_bytes=rc.size_bytes AND v.etag=lower(btrim(trim(both '"' from rc.etag)))
            WHERE rc.id IN (SELECT DISTINCT c.id FROM c WHERE NOT c.swap)
              AND NOT EXISTS (SELECT 1 FROM nas_cleanup_ke_source_scope sc WHERE sc.clip_id=rc.id)
          ),
          o AS (SELECT u.dir,u.d,(o.start_at<u.we AND o.end_at>u.ws) inside,
              (delivery_nas_held('collated',o.id,'joined/'||o.nas_relative_path,lower(o.sha256),o.size_bytes)
                OR EXISTS(SELECT 1 FROM nas_cleanup_incident_files f WHERE f.kind='collated' AND f.source_id=o.id)
                OR EXISTS(SELECT 1 FROM nas_cleanup_incident_sources s WHERE s.clip_id=ANY(o.source_clip_ids))) held
            FROM u JOIN recording_collation_outputs o ON left('joined/'||o.nas_relative_path,length(u.dir)+1)=u.dir||'/'
              AND strpos(substr('joined/'||o.nas_relative_path,length(u.dir)+2),'/')=0
            JOIN recording_collation_hours h ON h.id=o.collation_hour_id JOIN recordings r ON r.id=h.recording_id AND r.stream_id=u.sid
            WHERE u.dir LIKE 'joined/%' AND o.start_at>=u.d::timestamp AT TIME ZONE u.tz AND o.start_at<(u.d+1)::timestamp AT TIME ZONE u.tz),
          """ + self.ke_name_copies() + """,
          s AS (SELECT n.dir,n.d,n.name,(count(k.object_key)=1 AND coalesce(bool_and(k.live),false)) live,
              coalesce(bool_or(k.cat_sha<>k.nas_sha),false) mismatch,
              (count(k.object_key)=1 AND coalesce(bool_and(k.cat_sha ~ '^[0-9a-f]{64}$' AND k.nas_sha ~ '^[0-9a-f]{64}$'),false)) hashed
            FROM n LEFT JOIN k ON k.dir=n.dir AND k.d=n.d AND k.name=n.name GROUP BY n.dir,n.d,n.name)
          SELECT coalesce(json_agg(json_build_object('relative_dir',u.dir,'local_date',u.d::text,
            'held',(SELECT count(*) FROM c WHERE c.dir=u.dir AND c.d=u.d AND CASE WHEN c.swap
              THEN nas_cleanup_day_swap_clip_held(c.id,u.ke)
              WHEN u.ke THEN c.id IN (SELECT clip_id FROM ke_held)
              ELSE nas_cleanup_day_clip_held_base(c.id,false) END)
              +(SELECT count(*) FROM o WHERE o.dir=u.dir AND o.d=u.d AND o.held)
              +CASE WHEN u.ke AND NOT u.swap AND NOT nas_cleanup_ke_source_scope_day_ok(
                ARRAY(SELECT c.id FROM c WHERE c.dir=u.dir AND c.d=u.d),
                ARRAY(SELECT c.id FROM c JOIN nas_inventory_files f ON f.clip_id=c.id AND f.connection_id=13
                  JOIN recording_clips rc ON rc.id=c.id
                  WHERE c.dir=u.dir AND c.d=u.d AND f.state='present' AND f.relative_path=rc.display_path
                    AND NOT nas_cleanup_day_receipted_absent(13,rc.display_path,f.size_bytes,f.verified_at)))
                THEN 1 ELSE 0 END
              +(SELECT count(*) FROM c JOIN nas_cleanup_ke_source_scope s ON s.clip_id=c.id
                JOIN nas_inventory_files f ON f.clip_id=c.id AND f.connection_id=13 AND f.relative_path=s.relative_path
                WHERE u.ke AND NOT u.swap AND c.dir=u.dir AND c.d=u.d AND f.state='present' AND f.size_bytes<>s.size_bytes
                  AND NOT nas_cleanup_day_receipted_absent(13,s.relative_path,f.size_bytes,f.verified_at)),
            'overlap',(SELECT count(*) FROM c WHERE c.dir=u.dir AND c.d=u.d AND c.inside)
              +(SELECT count(*) FROM o WHERE o.dir=u.dir AND o.d=u.d AND o.inside),
            'dir_held',nas_cleanup_day_dir_held(u.dir,u.ke),
            'named',(SELECT count(*) FROM c WHERE c.dir=u.dir AND c.d=u.d),
            'uncovered',(SELECT count(*) FROM c WHERE c.dir=u.dir AND c.d=u.d AND c.swap
              AND c.id NOT IN (SELECT cov.clip_id FROM cov)),
            'unlive',(SELECT count(*) FROM s WHERE s.dir=u.dir AND s.d=u.d AND NOT s.live),
            'mismatch',(SELECT count(*) FROM s WHERE s.dir=u.dir AND s.d=u.d AND s.mismatch),
            'hashless',(SELECT count(*) FROM s WHERE s.dir=u.dir AND s.d=u.d AND NOT s.hashed),
            'ke_covered',(SELECT count(*) FROM c WHERE c.dir=u.dir AND c.d=u.d
              AND c.id IN (SELECT clip_id FROM ke_covered)),
            'best14',nas_cleanup_best14_day(u.sid,u.d),
            'gss',(SELECT count(*) FROM c JOIN nas_cleanup_gss_source_holds h ON h.clip_id=c.id
              WHERE c.dir=u.dir AND c.d=u.d))),'[]') FROM u""", 'day catalog query')
        # A live or rollback GSS source is held by SQL; only the server's own live R2 HEAD proof may release it,
        # so ask the read-only pre-filter and hold every clip it names (or every clip on any failure). The
        # server's admission, enable and permit checks stay the authority.
        live = self.query(units + """
          SELECT coalesce(json_agg(json_build_array(c.dir,c.d::text,c.id)),'[]') FROM c
          WHERE NOT c.swap AND NOT (c.ke AND EXISTS(SELECT 1 FROM nas_cleanup_ke_source_scope s WHERE s.clip_id=c.id))
          AND EXISTS(SELECT 1 FROM nas_cleanup_day_gss_live(c.id))""", 'day GSS source query') or []
        gss_held = self.day_gss_held([clip for _dir, _day, clip in live])
        gss_by_day = defaultdict(set)
        for directory, day, clip in live:
            if clip in gss_held:
                gss_by_day[directory, day].add(clip)
        # Every NAS-present clip of a Keep Everything day needs a live stitched
        # survivor; only the server's own HEAD proof may say which have none, so
        # ask read-only and hold every clip it names (or every clip on failure).
        ke_live = self.query(units + """
          SELECT coalesce(json_agg(json_build_array(c.dir,c.d::text,c.id,c.swap)),'[]') FROM c
          WHERE EXISTS(SELECT 1 FROM nas_inventory_files f JOIN recording_clips rc ON rc.id=f.clip_id
            WHERE f.connection_id=13 AND f.clip_id=c.id AND f.state='present' AND f.relative_path=rc.display_path
            AND NOT nas_cleanup_day_receipted_absent(13,rc.display_path,f.size_bytes,f.verified_at))""",
                             'day KE survivor query') or []
        ke_held = self.day_ke_held([clip for _dir, _day, clip, swap in ke_live if not swap])
        ke_swap_held = self.day_ke_held([clip for _dir, _day, clip, swap in ke_live if swap], stitched_only=True)
        ke_held_by_day = defaultdict(set)
        for directory, day, clip, swap in ke_live:
            if clip in (ke_swap_held if swap else ke_held):
                ke_held_by_day[directory, day].add(clip)
        for row in catalog:
            row['gss'] = len(gss_by_day.get((row['relative_dir'], row['local_date']), ()))
            # A day is short a survivor when a clip has no covered output, or
            # when the server's proof still holds a clip's cover.
            row['ke'] = len(ke_held_by_day.get((row['relative_dir'], row['local_date']), ()))
        return catalog

    def day_gss_held(self, clips):
        """The clips the server's own live R2 HEAD proof still holds. A pre-filter failure holds every clip, so
        a transient error never plans a unit the server would refuse. The server stays the authority."""
        clips = sorted(set(int(c) for c in clips))
        if not clips:
            return set()
        try:
            body = self.call('POST', 'day-gss-held', {'clips': clips})
            held = body['held']
            if not isinstance(held, list) or any(type(c) is not int or c not in set(clips) for c in held):
                return set(clips)
            return set(held)
        except (Halt, ReadFailure, MutationUnconfirmed, RequestConflict, KeyError, TypeError, ValueError):
            return set(clips)

    def day_ke_held(self, clips, stitched_only=False):
        """The clips with no live Keep Everything stitched survivor, from the server's own read-only
        HEAD proof (0286). A pre-filter failure holds every clip, so a transient error never plans a
        unit the server would refuse. The server stays the authority."""
        clips = sorted(set(int(c) for c in clips))
        if not clips:
            return set()
        try:
            body = self.call('POST', 'day-ke-held', {'clips': clips, 'stitched_only': stitched_only})
            held = body['held']
            if not isinstance(held, list) or any(type(c) is not int or c not in set(clips) for c in held):
                return set(clips)
            return set(held)
        except (Halt, ReadFailure, MutationUnconfirmed, RequestConflict, KeyError, TypeError, ValueError):
            return set(clips)

    def ke_name_copies(self):
        prepare = self.preparer()
        return KE_NAME_COPIES.replace('__RAW_LIVE__', prepare.r2_live_raw('rc', prepare.R2_BUCKET))

    def day_sample(self, p):
        """Random, full readback of >=20 distinct raw survivors (all if fewer).

        Keep the evidence bound to the immutable plan and one monotonic deadline.
        This is a readback, not authority to execute: the persistent cross-lane
        reservation is a separate prerequisite.
        """
        require(p['mode'] == 'dry_run' and day_digest(p['units']) == p['plan_sha256'], 'restore sample plan differs')
        names = sum(len(u.get('names') or ()) for u in p['units'])
        require(names > 0, 'restore sample has no names')
        deadline = time.monotonic() + RESTORE_TIMEOUT_SEC
        verified_until = utcnow() + timedelta(seconds=RESTORE_TIMEOUT_SEC)
        rows = [{'dir': u['relative_dir'], 'd': u['local_date'], 'sid': u['stream_id'], 'names': u.get('names') or []}
                for u in p['units']]
        encoded = base64.b64encode(json.dumps(rows).encode()).decode()
        sample = self.query("""WITH u AS (SELECT x->>'dir' dir,(x->>'d')::date d,(x->>'sid')::bigint sid,x->'names' names
          FROM jsonb_array_elements(convert_from(decode('""" + encoded + """','base64'),'UTF8')::jsonb) x),
          """ + self.ke_name_copies() + """
          SELECT coalesce(json_agg(json_build_array(object_key,size_bytes,cat_sha,nas_sha,etag)),'[]')
          FROM (SELECT * FROM (SELECT DISTINCT ON (object_key) * FROM k WHERE live AND cat_sha=nas_sha
            AND cat_sha ~ '^[0-9a-f]{64}$') h ORDER BY random() LIMIT """ + str(RESTORE_SAMPLE) + ') s', 'restore sample query')
        require(len(sample) == min(RESTORE_SAMPLE, names) and len({row[0] for row in sample}) == len(sample),
                'too few distinct hashed names for the R2 restore sample')
        evidence = []
        for key, size, cat_sha, nas_sha, etag in sample:
            require(cat_sha == nas_sha and re.fullmatch('[0-9a-f]{64}', cat_sha or '') and size > 0 and etag,
                    'R2 restore sample lacks exact identity')
            got = self.r2_sha256(key, etag, size, deadline)
            require(got[:2] == (size, cat_sha), 'R2 restore sample differs from the catalogue or the NAS inventory')
            evidence.append(dict(key=key, etag=etag, version_id=got[2], size_bytes=size, sha256=cat_sha))
        require(time.monotonic() < deadline, 'R2 restore sample deadline exceeded')
        # Re-read the plan after I/O, not before it, so a stale sample cannot be
        # attached to another plan or a started/changed one.
        require(self.day_plan(p['id']) == p, 'day plan changed during restore sample')
        require(time.monotonic() < deadline, 'R2 restore sample deadline exceeded')
        with (self.root / 'runner.jsonl').open('a') as output:
            output.write(json.dumps(dict(at=utcnow().isoformat(), phase='day_restore_sample', day_plan=p['id'],
                                         plan_sha256=p['plan_sha256'], names=names, sampled=len(sample),
                                         minimum_met=len(sample) >= RESTORE_SAMPLE, verification_only=True,
                                         verify_until=verified_until.isoformat(), survivors=evidence)) + '\n')
            output.flush(); os.fsync(output.fileno())

    def r2_sha256(self, key, etag, expected_size, deadline):
        """Read the exact current survivor generation using a conditional GET.

        R2 may not expose a VersionId; the ETag is still mandatory. Never accept
        a replacement, short body, error, or a read that runs past the deadline.
        """
        env = dict(os.environ, AWS_ACCESS_KEY_ID=os.environ['R2_ACCESS_KEY_ID'],
                   AWS_SECRET_ACCESS_KEY=os.environ['R2_SECRET_ACCESS_KEY'], AWS_DEFAULT_REGION='auto')
        endpoint = 'https://%s.r2.cloudflarestorage.com' % os.environ['R2_ACCOUNT_ID']
        base = [str(AWS), 's3api']
        args = ['--bucket', os.environ.get('R2_BUCKET', 'stoarama'), '--key', key, '--if-match', '"' + etag + '"',
                '--endpoint-url', endpoint, '--output', 'json', '--no-cli-pager']
        def request(operation, extra=()):
            remaining = deadline - time.monotonic()
            require(remaining > 0, 'R2 restore sample deadline exceeded')
            try:
                result = subprocess.run(base + [operation] + args + list(extra), env=env,
                                        capture_output=True, timeout=remaining, check=True)
                metadata = json.loads(result.stdout)
            except (subprocess.SubprocessError, ValueError, OSError):
                raise Halt('R2 restore sample fetch failed or timed out') from None
            require(metadata.get('ETag') == '"' + etag + '"' and metadata.get('ContentLength') == expected_size,
                    'R2 restore sample version or size differs')
            return metadata.get('VersionId') or ''
        version = request('head-object')
        with tempfile.TemporaryDirectory() as scratch:
            body = Path(scratch) / 'object'
            require(request('get-object', (['--version-id', version] if version else []) + [str(body)]) == version,
                    'R2 restore sample version differs')
            digest, size = hashlib.sha256(), 0
            with body.open('rb') as f:
                for block in iter(lambda: f.read(1 << 20), b''):
                    require(time.monotonic() < deadline, 'R2 restore sample deadline exceeded')
                    digest.update(block)
                    size += len(block)
                    require(size <= expected_size, 'R2 restore sample size differs')
            require(size == expected_size and request('head-object') == version, 'R2 restore sample version or size differs')
        return size, digest.hexdigest(), version

    def day_gss_loaded(self):
        """Fail closed: without a completed GSS roster import (0280) no unit may be planned or permitted.
        One hold row is not a roster; only a completion record proves completeness."""
        # psql -At prints a bare boolean as t/f; query() parses JSON, so emit JSON.
        return self.query("SELECT to_json(EXISTS(SELECT 1 FROM nas_cleanup_gss_roster_loads))", 'GSS roster query') is True

    def day_checked(self, p):
        """day_verify's bytes, or None after closing a never-started plan that names a Keep
        Everything unit while this owner does not run the KE day lane, or whose every unit is gone."""
        if p['mode'] == 'dry_run' and any(u['stream_id'] in self.keep_everything for u in p['units']) \
                and not self.ke_day:
            require(not self.dry_run, 'a Keep Everything plan cannot be closed by a dry run')
            closed = self.day_control(p['id'], 'close', {'plan_sha256': p['plan_sha256'],
                                      'reason': 'Keep Everything day units need --ke-day; replanning.'}, 'retired')
            require(closed['id'] == p['id'] and closed['mode'] == 'retired', 'day close was not confirmed')
            self.save('day_replan', current_day_plan=None)
            return None
        if not getattr(self, 'best14', None):
            self.load_best14_days()
        catalog = self.day_catalog(p)
        return day_verify(p, self.windows, self.timezones, self.keep_everything, self.best14, self.folders, catalog,
                          getattr(self, 'best14_loaded', None))

    def day_pick(self):
        # A complete GSS roster is required, the live Best-14 ledger load is
        # required, and the pilot's remaining balance comes from the server. A
        # Keep Everything stream is only planned when a completed survivor load
        # exists and --ke-day is on for this owner.
        require(self.day_gss_loaded(), 'a complete GSS roster is not loaded')
        self.load_best14_days()
        require(self.best14_loaded, 'a completed Best-14 ledger load is not loaded')
        ke = bool(self.ke_day)
        if ke:
            require(self.ke_survivors_loaded(), 'a complete Keep Everything survivor load is not loaded')
        if self.day_trial_bound() is None:
            return None
        # The preparer sizes its own selection from the same authoritative
        # balance (and min()s it with its own bound), so the runner hands it the
        # operator's bound as a separate ceiling, never its own arithmetic.
        units, max_bytes = self.trial_bound_override()
        streams = set(self.windows) - self.keep_everything
        if ke:
            streams |= self.keep_everything & self.best14_loaded
        # Streams go round robin from the one after the last stream admitted (saved
        # across restarts), so every stream gets its turn whatever stalls. Within a
        # stream its keep-20 swaps run ahead of its collated and KE lanes (owner,
        # Dec 2): its swaps alone first, unless its swap pass found none within
        # SWAP_RECHECK_SEC or its swaps are paused after a stall, then every lane.
        idle = self.__dict__.setdefault('swap_idle', {})
        now = time.monotonic()
        stalled = self.status.get('day_stalled') or {}
        paused = {sid for sid in streams if str(sid) in stalled}
        waiting = self.swap_waiting()
        last = self.status.get('day_last_stream') or 0
        order = sorted(streams, key=lambda sid: (sid <= last, sid))
        passes = [(sid, swap) for sid in order for swap in (True, False)
                  if not swap or sid not in paused and sid in waiting and now - idle.get(sid, -SWAP_RECHECK_SEC) >= SWAP_RECHECK_SEC]
        for sid, swap in passes:
            if self.stopped():
                return None
            if not self.stream_ready(sid, DAY_EXCLUSIONS):
                continue
            prefix = ('kswap-' if swap else 'kday-') + utcnow().strftime('%Y%m%d-%H%M%S')
            out = self.root / 'day-plans' / (prefix + '-s' + str(sid))
            flags = (['--ke-day'] if sid in self.keep_everything else []) + (['--swap-only'] if swap else ['--no-swaps'] if sid in paused else [])
            if not self.prepare_stream(sid, ['--day-plans', *flags, '--max-plans', '1', '--max-units', str(units),
                                             '--max-bytes', str(max_bytes), '--label-prefix', prefix,
                                             '--out', str(out), '--api', API, '--submit', '--atomic-admission'],
                                     DAY_EXCLUSIONS):
                continue
            if not swap and sid in paused:
                # This walk gave the stream's other lanes their turn; its swaps resume.
                stalled = {k: v for k, v in stalled.items() if k != str(sid)}
                self.save(self.status.get('phase', 'day_dry_run'), day_stalled=stalled)
            receipts = json.loads((out / 'summary.json').read_text())['receipts']
            if receipts:
                require(len(receipts) == 1, 'preparer admitted more than one day plan')
                self.save(self.status.get('phase', 'day_dry_run'), day_last_stream=sid)
                return receipts[0]['id']
            if swap:
                idle[sid] = time.monotonic()
        return None

    def swap_waiting(self):
        """Streams a swap pass may find work in: their latest day preparation admitted a plan or left
        unheld keep-20 raw waiting for a stitched cover, or none was recorded. A swap-only preparer
        run costs minutes per stream, so a stream with nothing coverable is left to the full walk."""
        latest = {}
        for d in (self.root / 'day-plans').glob('k*'):
            m = DAY_PLAN_DIR.fullmatch(d.name)
            if m and (d / 'summary.json').is_file():
                latest[int(m[2])] = max(latest.get(int(m[2]), ('', d)), (m[1], d))
        waiting = set(self.windows) - set(latest)
        for sid, (_, d) in latest.items():
            # A scheduling hint only: an unreadable or malformed summary reads as unknown, never a STOP.
            try:
                summary = json.loads((d / 'summary.json').read_text())
                if summary['receipts'] or summary.get('swap_uncovered_bytes', 1) > 0:
                    waiting.add(sid)
            except (OSError, ValueError, KeyError, TypeError):
                waiting.add(sid)
        return waiting

    def day_pilot_balance(self):
        """The server's authoritative 0280 pilot balance: units and bytes left.

        The day plan status carries it too, but a pick runs before any plan
        exists, so the small read-only endpoint is the one source both the runner
        and the preparer size their selections from."""
        body = self.api('GET', 'day-pilot')
        left_units = body.get('remaining_units') if isinstance(body, dict) else None
        left_bytes = body.get('remaining_bytes') if isinstance(body, dict) else None
        require(type(left_units) is int and type(left_bytes) is int and left_units >= 0 and left_bytes >= 0,
                'day pilot balance is invalid')
        return left_units, left_bytes

    def trial_bound_override(self):
        """The operator's explicit day bound, or the small defaults. An override may
        only raise a bound; a lower one needs a new bound anyway, so it is refused."""
        bound = self.status.get('day_trial_bound') or {}
        if not bound:
            return TRIAL_MAX_UNITS, TRIAL_MAX_BYTES
        units, max_bytes = bound.get('max_units'), bound.get('max_bytes')
        require(type(units) is int and type(max_bytes) is int and units >= 1 and max_bytes > 0,
                'day trial bound override is invalid')
        return units, max_bytes

    def day_trial_bound(self):
        """(units left, bytes left) remaining under the server's authoritative pilot
        balance (0280), min()ed with this runner's own bound. The runner never
        counts work itself: the server charges a unit at its first permit whether
        that unit was claimed, resumed, retired or expired. A completed pilot
        latches its own STOP so nothing more is prepared until an operator raises
        the bound."""
        units, max_bytes = self.trial_bound_override()
        left_units, left_bytes = self.day_pilot_balance()
        left_units, left_bytes = min(left_units, units), min(left_bytes, max_bytes)
        if left_units == 0 or left_bytes == 0:
            self.pilot_complete()
            return None
        return left_units, left_bytes

    def pilot_complete(self):
        """Stop the day lane at the end of the pilot's bound with its own latch; only
        an operator clears it, with an explicit new bound. Never rewrites a STOP."""
        with (self.root / 'ownership.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self._save('day_complete')
            published = self.publish_stop(StopReason.PILOT_COMPLETE_AWAITING_REVIEW)
        if published:
            self.alert('Day cleanup pilot complete inside its trial bound; owner review and an explicit new bound required')
        self.stopping = True

    def day_monitor(self, pid):
        seen, since = None, time.monotonic()
        while True:
            require(not self.status.get('shutdown_or_recovery_failed') and not self.status.get('recovery_error'),
                    'live ownership failure requires shutdown')
            p = self.day_plan(pid)
            # A plan is one lane's; it runs while that lane's own switch stays on.
            lane = 'ke_day_deletion_enabled' if p['units'][0]['stream_id'] in self.keep_everything else 'day_deletion_enabled'
            reconciled = self.day_reconciled(p)
            if day_state(p, utcnow(), reconciled) != 'running' or p.get(lane) is not True:
                self.day_finish(p)
                return
            progress = [(u['state'], u['attempt'], len(u.get('receipts') or [])) for u in p['units']]
            if progress != seen or any(day_unfinished(u, reconciled) for u in p['units']):
                seen, since = progress, time.monotonic()
            elif time.monotonic() - since >= DAY_STALL_SEC:
                # Only a swap left open pauses the stream's swaps (saved, so a restart
                # keeps it); a stalled collated or KE plan leaves its swaps running. A
                # stream gone from the keep windows is never picked, so it needs no pause.
                if any(u['state'] not in ('deleted', 'accounted') and u['stream_id'] in self.windows and self.day_swap(u) for u in p['units']):
                    stalled = dict(self.status.get('day_stalled') or {}, **{str(p['units'][0]['stream_id']): time.time()})
                    self.save(self.status.get('phase', 'day_running'), day_stalled=stalled)
                self.day_finish(p)
                return
            active = self.active()
            require(not active['plans'] and active['batches'] == 0 and active['day_plans'] in ([], [pid]),
                    'concurrent cleanup execution')
            self.save('day_running', day_deleted_files=p['deleted_media_files'], day_deleted_bytes=p['deleted_media_bytes'])
            time.sleep(60)

    def day_finish(self, p):
        """Pause, let live permits expire with their receipts, then close."""
        pid = p['id']
        state = day_state(p, utcnow(), self.day_reconciled(p))
        if p['mode'] == 'enabled':
            self.day_control(pid, 'control', {'plan_sha256': p['plan_sha256'], 'mode': 'paused',
                             'reason': 'completed: all directory-days finished' if state == 'done' else 'day cleanup ' + state}, 'paused')
        deadline = time.monotonic() + 900
        while True:
            p = self.day_plan(pid)
            if not any(u['permit_live'] for u in p['units']):
                break
            require(time.monotonic() < deadline, 'day permits did not drain; owner reconciliation needed')
            time.sleep(30)
        require(p['plan_sha256'] == self.status.get('started_day_plan_sha256', p['plan_sha256']), 'day plan digest differs')
        reconciled = self.day_reconciled(p)  # re-proved once permits drained
        state = day_state(p, utcnow(), reconciled)
        require(state != 'anomaly', 'NAS client refused a permitted directory-day; owner review required')
        # Every close path (done, stopped, expired, stalled, a restart): a permitted
        # unit that neither deleted nor was refused absent or as a swap keeps the
        # server's lane halt, so it STOPs for the owner instead of a close.
        require(not any(day_unfinished(u, reconciled) for u in p['units']), 'a permitted day unit did not finish; owner review required')
        excluded = dict(self.status.get(DAY_EXCLUSIONS) or {})
        if state == 'absent':
            # The NAS differs from the catalogue for this stream: its day lane
            # stays out until an operator reconciles it; every other lane runs.
            # Saved before the close, so a restart finds it with the plan.
            sid = p['units'][0]['stream_id']
            refusal = next(u['refusal'] for u in p['units'] if u['state'] == 'client_refused')
            excluded[str(sid)] = {'stream_id': sid, 'label': p['label'], 'plan_id': pid,
                                  'reason': refusal[:2048], 'client_refused': True}
            self.save(self.status.get('phase', 'day_running'), **{DAY_EXCLUSIONS: excluded})
        if p['mode'] != 'retired':
            closed = self.day_control(pid, 'close', {'plan_sha256': p['plan_sha256'],
                                      'reason': 'Day cleanup %s; never-permitted directory-days are replanned.' % state}, 'retired')
            require(closed['id'] == pid and closed['mode'] == 'retired', 'day close was not confirmed')
        final = self.day_plan(pid)
        require(final['mode'] == 'retired' and day_state(final, utcnow(), reconciled) == ('absent' if state == 'absent' else 'done'),
                'closed day plan differs; owner review required')
        self.save('day_batch_complete', current_day_plan=None, started_day_plan_sha256=None,
                  day_deleted_files=final['deleted_media_files'], day_deleted_bytes=final['deleted_media_bytes'])
        if state == 'absent':
            self.alert('Day plan %d: the NAS client found a permitted directory or name absent; stream %d is out of the day lane'
                       % (pid, final['units'][0]['stream_id']))

    def run_day(self):
        """Verify a day plan without enabling; pause/drain any legacy active plan.

        The day lane is independent of the finish verifier: per-file deletion is
        hard-off (#682), so D can never refresh again, and waiting on it would
        deadlock every day start. per_file_closed() proves per-file cleanup inert
        once here, at the start; day_monitor's active() read fences the rest."""
        self.check_restart()
        if not self.owner_validated:
            self.validate_owner()
        self.per_file_closed()
        self.load_policy()
        self.load_day_windows()
        active = self.active()
        pid = self.status.get('current_day_plan')
        require(not active['plans'] and active['batches'] == 0 and active['day_plans'] in ([], [pid]),
                'unknown enabled plan or batch; owner review required')
        if active['day_plans']:
            require(not self.dry_run, 'enabled day plan cannot be resumed by a dry run')
            p = self.day_plan(pid)
            require(self.status.get('started_day_plan_sha256') == p['plan_sha256'], 'saved enabled day plan is unhealthy; owner review required')
            self.day_monitor(pid)
            return
        elif pid and self.day_plan(pid)['mode'] in ('paused', 'retired'):
            # A plan this runner paused or closed before a restart is finished
            # (closed, its exclusion recorded), never picked again.
            self.day_finish(self.day_plan(pid))
        self.check_delivery()
        while not self.stopped():
            pid = self.status.get('current_day_plan') or self.day_pick()
            if pid is None:
                self.save('stopped' if self.stopped() else 'day_complete', current_day_plan=None)
                return
            self.save('day_dry_run', current_day_plan=pid)
            p = self.day_plan(pid)
            size = self.day_checked(p)
            if size is None:
                continue
            if self.dry_run:
                self.save('day_dry_run_pass', proposed_bytes=size)
                return
            self.idle()
            # A plan's units are one lane's; the server reports each lane\'s own
            # switch. A plan with no unit cannot exist, so the first unit\'s
            # lane decides which switch must be on.
            lane = 'ke_day_deletion_enabled' if p['units'][0]['stream_id'] in self.keep_everything else 'day_deletion_enabled'
            require(p.get(lane) is True, 'controller must enable the day deletion switch before activation')
            if self.stopped():
                break
            p = self.day_plan(pid)
            if self.day_checked(p) is None:
                continue
            if not self.day_inventories(p):
                break
            self.idle()
            self.save('day_enabling', started_day_plan_sha256=p['plan_sha256'])
            if self.stopped() or not self.day_enable(p):
                break
            self.day_monitor(pid)
        self.save('stopped')

    def fail(self, error):
        if not self.owner_validated or self.ownership_unreadable or self.status.get('last_error'):
            self.alert('STOPPED: existing failure requires owner review' + self.failure_egress_hint())
            return
        self.status.update(phase='failed', last_error=error)
        try:
            self.save('failed')
        except Exception:
            critical('failure latch write failed')
        self.contain()
        self.alert('STOPPED: owner review required' + self.failure_egress_hint())
        try:
            if self.status['current_plan']:
                self.drain(self.status['current_plan'])
                self.recovery(self.plan(self.status['current_plan']))
        except Exception as exc:
            self.status['shutdown_or_recovery_failed'] = True
            self.status['recovery_error'] = str(exc) if isinstance(exc, Halt) else 'unexpected recovery verification failure'
            self.step_failed('recovery verification')
            self.alert('Recovery verification failed; owner review required')
        # Independent best-effort writes: neither can prevent OFF or owner notification.
        try:
            self.save('failed')
        except Exception:
            critical('failure state write failed')
        try:
            self.write_failure_stop()
        except Exception:
            critical('STOP write failed')

    def write_failure_stop(self):
        with (self.root / 'ownership.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.publish_stop(StopReason.FAILURE)

    def publish_stop(self, reason):
        """Publish an owner-bound STOP; False when any STOP already exists. Caller holds the snapshot lock."""
        owner_id = self.status['owner_id']
        require(isinstance(owner_id, str) and re.fullmatch('[a-f0-9-]{36}', owner_id),
                'STOP ownership is unavailable')
        raw = (json.dumps(dict(schema=STOP_SCHEMA, owner_id=owner_id,
                               reason=reason.value, created_at=utcnow().isoformat()), sort_keys=True) + '\n').encode()
        fd, name = tempfile.mkstemp(prefix='.stop-', dir=self.root)
        try:
            with os.fdopen(fd, 'wb') as output:
                output.write(raw); output.flush(); os.fsync(output.fileno())
            # Exclusive publication preserves every existing STOP, even an
            # empty/foreign file or a concurrent controller's stronger stop.
            try:
                os.link(name, self.root / 'STOP')
            except FileExistsError:
                return False
            directory = os.open(self.root, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
            return True
        finally:
            os.unlink(name)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--repo', type=Path, default=Path.home() / 'Build/stoarama')
    ap.add_argument('--state', type=Path, default=Path.home() / 'stoarama-cleanup-runner')
    ap.add_argument('--dry-run', action='store_true', help='prepare/verify only; never enables a plan')
    ap.add_argument('--day-plans', action='store_true', help='run NAS-only day-directory plans instead of per-file plans')
    ap.add_argument('--ke-day', action='store_true',
                    help='--day-plans: also run Keep Everything day units (NAS_CLEANUP_DAY_KE_ENABLED), each needing a live stitched survivor')
    args = ap.parse_args()
    os.umask(0o077)
    if args.ke_day:
        # A KE day run is a day run: --ke-day only widens the lanes it picks.
        args.day_plans = True
    runner = Runner(args.repo, args.state, args.dry_run, ke_day=args.ke_day)
    try:
        if not runner.start(day=args.day_plans):
            return 0  # A STOP refuses a day start; hold, never release it.
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, lambda *_: setattr(runner, 'stopping', True))
        with runner.heartbeat():
            runner.run_day() if args.day_plans else runner.run()
        return 0
    except LockHeld:
        return 0  # Another process owns the lock; never touch its master switch.
    except FinishHold as hold:
        runner.lock.close()  # Recovery must see an idle owner, not a live runner.
        runner.held(hold)
        return 0
    except Exception as exc:
        message = str(exc) if isinstance(exc, Halt) else 'unexpected runner failure; inspect code privately'
        runner.fail(runner.status.get('last_error') or message)
        return 1
    finally:
        if runner.lock is not None:
            runner.lock.close()


if __name__ == '__main__':
    sys.exit(main())
