#!/bin/sh
# Unpack one commit's KE archive pipeline into ~/ke-archive/release on Sunny and Jelly.
# Needs git and ssh only. Usage: infra/ke-archive/deploy.sh <commit>
set -eu
commit=$(git rev-parse --verify "$1^{commit}")
paths='infra/ke-archive backend/scripts/gss/continuity_join.py backend/scripts/gss/best14_ledger.py backend/scripts/gss/build_generation.py backend/scripts/gss/delivery_naming.py clients/nas-pull/v85r/runner.py clients/nas-pull/v85r/source71.json clients/nas-pull/v85r/human12.json clients/nas-pull/v85r/visual6.json clients/nas-pull/v85r/policy'
for host in sunny@sunnys-mac-mini jelly@jellys-mac-mini; do
  # shellcheck disable=SC2086
  git archive --format=tar "$commit" $paths | ssh -o BatchMode=yes "$host" "set -eu
    dir=\$HOME/ke-archive/release-$commit
    if [ ! -d \"\$dir\" ]; then mkdir -p \"\$dir.tmp\" && tar -x -C \"\$dir.tmp\" && echo $commit > \"\$dir.tmp/REVISION\" && mv \"\$dir.tmp\" \"\$dir\"; else cat > /dev/null; fi
    ln -sfn \"\$dir\" \$HOME/ke-archive/release.new && mv -fh \$HOME/ke-archive/release.new \$HOME/ke-archive/release
    echo \"\$(hostname -s): \$(cat \$HOME/ke-archive/release/REVISION)\""
done
ssh -o BatchMode=yes sunny@sunnys-mac-mini 'set -eu
  mkdir -p ~/ke-archive/bin ~/ke-archive/logs
  test -f ~/ke-archive/bin/e5win || cp ~/ke-archive-unit/e5pkg/e5win ~/ke-archive/bin/e5win
  shasum -a 256 ~/ke-archive/bin/e5win'
