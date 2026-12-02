"""Name one partial day unit for reconciliation (runner.py DAY_RECONCILED), holding the runner's lock.

Usage: reconcile_day_unit.py --plan-id N --plan-sha256 HEX --unit-id N --inventory-label L
                             --operator NAME --reason TEXT [--state DIR]

The entry proves nothing by itself: on every read the runner accepts the unit only while
runner.day_accounted_sql holds against the server's records (the completed day inventory L,
scanned after the unit's last receipt, partitions its permitted names exactly into the files
still listed and the files the receipts unlinked). It then pauses and closes the plan through
its usual day_finish. Run the same query read-only first; a False leaves the lane halted.
"""
import argparse, datetime, fcntl, json, os, re, shutil
from pathlib import Path

from runner import DAY_INVENTORY_LABEL, DAY_RECONCILED


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--state', type=Path, default=Path.home() / 'stoarama-cleanup-runner')
    ap.add_argument('--plan-id', type=int, required=True)
    ap.add_argument('--plan-sha256', required=True)
    ap.add_argument('--unit-id', type=int, required=True)
    ap.add_argument('--inventory-label', required=True)
    ap.add_argument('--operator', required=True)
    ap.add_argument('--reason', required=True)
    a = ap.parse_args()
    if (a.plan_id <= 0 or a.unit_id <= 0 or not re.fullmatch('[0-9a-f]{64}', a.plan_sha256)
            or not DAY_INVENTORY_LABEL.fullmatch(a.inventory_label) or not a.operator.strip()
            or not a.reason.strip() or len(a.reason) > 2048 or len(a.operator) > 2048):
        raise SystemExit('invalid arguments')
    # The runner holds this lock for its whole life (Runner.initialize): no runner reads or
    # writes status.json while this tool does.
    with (a.state / 'lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit('the runner holds its lock; boot it out first') from None
        if (a.state / 'STOP').exists():
            raise SystemExit('a STOP is present; reconcile it first')
        path = a.state / 'status.json'
        status = json.loads(path.read_bytes())
        entries = dict(status.get(DAY_RECONCILED) or {})
        if str(a.unit_id) in entries:
            raise SystemExit('unit %d is already named' % a.unit_id)
        now = datetime.datetime.now(datetime.timezone.utc)
        tag = now.strftime('%Y%m%dT%H%M%SZ')
        shutil.copy2(path, a.state / ('status.json.pre-reconcile-unit-%d-%s' % (a.unit_id, tag)))
        entries[str(a.unit_id)] = dict(unit_id=a.unit_id, plan_id=a.plan_id, plan_sha256=a.plan_sha256,
                                       inventory_label=a.inventory_label, reason=a.reason, operator=a.operator,
                                       at=now.isoformat())
        status[DAY_RECONCILED] = entries
        status['operator_note'] = (status.get('operator_note') or '') + '; %s: %s named day unit %d of plan %d for reconciliation against inventory %s: %s' % (
            now.isoformat(), a.operator, a.unit_id, a.plan_id, a.inventory_label, a.reason)
        tmp = a.state / 'status.json.tmp'
        tmp.write_text(json.dumps(status, indent=2) + '\n')
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    print('named unit %d of plan %d (%s)' % (a.unit_id, a.plan_id, tag))


if __name__ == '__main__':
    main()
