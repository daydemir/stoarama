#!/bin/sh
# Unpack one commit's KE archive pipeline into ~/ke-archive/release on Sunny and Jelly,
# and on each droplet worker given (reached through Sunny, whose ke-stitch key the
# droplets trust). Needs git and ssh only. Usage: deploy.sh <commit> [droplet-ip ...]
set -eu
commit=$(git rev-parse --verify "$1^{commit}")
shift
paths='infra/ke-archive backend/scripts/gss clients/nas-pull/v85r/producer clients/nas-pull/v85r/runner.py clients/nas-pull/v85r/source71.json clients/nas-pull/v85r/human12.json clients/nas-pull/v85r/visual6.json clients/nas-pull/v85r/policy'
unpack="set -eu
  dir=\$HOME/ke-archive/release-$commit
  mkdir -p \$HOME/ke-archive/bin
  if [ ! -d \"\$dir\" ]; then mkdir -p \"\$dir.tmp\" && tar -x -C \"\$dir.tmp\" && echo $commit > \"\$dir.tmp/REVISION\" && mv \"\$dir.tmp\" \"\$dir\"; else cat > /dev/null; fi
  ln -sfn \"\$dir\" \$HOME/ke-archive/release
  echo \"\$(hostname -s): \$(cat \$HOME/ke-archive/release/REVISION)\""
sunny=sunny@sunnys-mac-mini
droplet='ssh -i ~/.ssh/ke-stitch-20261202 -o BatchMode=yes -o StrictHostKeyChecking=accept-new'
for host in $sunny jelly@jellys-mac-mini; do
  # shellcheck disable=SC2086
  git archive --format=tar "$commit" $paths | ssh -o BatchMode=yes "$host" "$unpack"
done
ssh -o BatchMode=yes $sunny 'set -eu
  mkdir -p ~/ke-archive/logs
  test -f ~/ke-archive/bin/e5win || cp ~/ke-archive-unit/e5pkg/e5win ~/ke-archive/bin/e5win
  shasum -a 256 ~/ke-archive/bin/e5win ~/ke-archive/bin/e5win-linux-amd64'
for ip in "$@"; do
  # shellcheck disable=SC2086
  git archive --format=tar "$commit" $paths | ssh -o BatchMode=yes $sunny "$droplet root@$ip '$unpack'"
  ssh -o BatchMode=yes $sunny "$droplet root@$ip 'cat > ~/ke-archive/bin/e5win.new && chmod 755 ~/ke-archive/bin/e5win.new && mv ~/ke-archive/bin/e5win.new ~/ke-archive/bin/e5win && sha256sum ~/ke-archive/bin/e5win && test -f /opt/collate/MEDIA_TOOLS_OK' < ~/ke-archive/bin/e5win-linux-amd64"
done
