"""Record one partial day unit as operator-reconciled (runner.py DAY_RECONCILED), with the runner stopped.

Usage: reconcile_day_unit.py --plan-id N --unit-id N --operator NAME --reason TEXT [--state DIR]

Only after NAS inventory was matched to the unit file by file (stoaramactl nas-day-inventory
reconcile-missing). The runner itself then pauses and closes the plan through its usual
day_finish, which accepts the unit only while every receipt is a partial with no refusal.
"""
import argparse, datetime, json, os, shutil, subprocess
from pathlib import Path

DAY_RECONCILED = 'day_reconciled_units'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--state', type=Path, default=Path.home() / 'stoarama-cleanup-runner')
    ap.add_argument('--plan-id', type=int, required=True)
    ap.add_argument('--unit-id', type=int, required=True)
    ap.add_argument('--operator', required=True)
    ap.add_argument('--reason', required=True)
    a = ap.parse_args()
    if a.plan_id <= 0 or a.unit_id <= 0 or not a.operator.strip() or not a.reason.strip() or len(a.reason) > 2048:
        raise SystemExit('invalid arguments')
    out = subprocess.run(['launchctl', 'list', 'com.stoarama.cleanup-runner'], capture_output=True, text=True).stdout
    if '"PID" =' in out:
        raise SystemExit('the runner is running; boot it out first')
    if (a.state / 'STOP').exists():
        raise SystemExit('a STOP is present; reconcile it first')
    path = a.state / 'status.json'
    status = json.loads(path.read_bytes())
    entries = dict(status.get(DAY_RECONCILED) or {})
    if str(a.unit_id) in entries:
        raise SystemExit('unit %d is already reconciled' % a.unit_id)
    now = datetime.datetime.now(datetime.timezone.utc)
    tag = now.strftime('%Y%m%dT%H%M%SZ')
    shutil.copy2(path, a.state / ('status.json.pre-reconcile-unit-%d-%s' % (a.unit_id, tag)))
    entries[str(a.unit_id)] = dict(unit_id=a.unit_id, plan_id=a.plan_id, reason=a.reason, operator=a.operator, at=now.isoformat())
    status[DAY_RECONCILED] = entries
    status['operator_note'] = (status.get('operator_note') or '') + '; %s: %s reconciled day unit %d of plan %d: %s' % (
        now.isoformat(), a.operator, a.unit_id, a.plan_id, a.reason)
    tmp = a.state / 'status.json.tmp'
    tmp.write_text(json.dumps(status, indent=2) + '\n')
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)
    print('reconciled unit %d of plan %d (%s)' % (a.unit_id, a.plan_id, tag))


if __name__ == '__main__':
    main()
