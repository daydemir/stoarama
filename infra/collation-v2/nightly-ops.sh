#!/bin/sh
# Collation v2 nightly, ops-host side (holds DATABASE_URL + R2; no media work).
#   nightly-ops.sh plan      -> plan the last 2 closed local days of every active
#                               continuous 08-20 recording and publish the worklist
#   nightly-ops.sh register  -> register every published nightly hour (idempotent)
# Schedule plan once a day after 11:00 UTC (every timezone's day has closed) and
# register hourly. The droplet timer (stoarama-collate-nightly.timer) does the media.
set -eu
CTL=${STOARAMACTL:-stoaramactl}
TODAY=$(date -u +%F)
case "${1:-}" in
plan)
  OUT=$(mktemp)
  LEDGER=$(mktemp)
  trap 'rm -f "$OUT" "$LEDGER"' EXIT
  DB=${REPAIR_LEDGER_DB:-$HOME/stoarama-repair/ledger.sqlite}
  test -r "$DB"
  printf 'clip_id\tstatus\torig_sha256\trepaired_key\trepaired_size\trepaired_sha256\n' > "$LEDGER"
  sqlite3 -readonly -noheader -separator "$(printf '\t')" "$DB" \
    'SELECT clip_id,status,orig_sha256,repaired_key,repaired_size,repaired_sha256 FROM clips ORDER BY clip_id' >> "$LEDGER"
  "$CTL" collation-v2 plan --scope nightly --days 2 --broken-ids "${BROKEN_IDS:-/dev/null}" --repair-ledger "$LEDGER" --out "$OUT"
  "$CTL" collation-v2 put-worklist --worklist "$OUT" --key "collation-v2/worklists/nightly/$TODAY-$(date -u +%H%M).jsonl" ;;
register)
  YESTERDAY=$(date -u -v-1d +%F 2>/dev/null || date -u -d yesterday +%F)
  for d in "$YESTERDAY" "$TODAY"; do
    "$CTL" collation-v2 register --worklist "r2prefix:collation-v2/worklists/nightly/$d-"
  done ;;
*) echo "usage: nightly-ops.sh plan|register" >&2; exit 2 ;;
esac
