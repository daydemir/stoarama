#!/usr/bin/env bash
# Installs the GSS delivery relay (frps 0.71.1) on SCL's EC2 instance; see docs/NAS_DELIVERY_SERVE.md.
#
#   sudo bash setup-relay.sh
#
# It only creates things. A rerun keeps everything that already exists, refuses anything that differs
# from what it would create, and never overwrites or removes a file.
set -euo pipefail
set -o noclobber

VERSION=0.71.1
ROOT=${RELAY_ROOT:-}            # tests install under a scratch root
SYSTEMCTL=${RELAY_SYSTEMCTL:-systemctl}
case "${RELAY_ARCH:-$(uname -m)}" in
  aarch64|arm64) ARCH=arm64; SHA256=8edf590b0c396fa42f9c147121a76af83cfc2002b08f5aef0ea1008c43482019 ;;
  x86_64|amd64) ARCH=amd64; SHA256=1d9875210972a5d1a62b2dc4c48df45ab0af05d3ca1b5e494a014428259df803 ;;
  *) echo "unsupported architecture: ${RELAY_ARCH:-$(uname -m)}" >&2; exit 1 ;;
esac
NAME=frp_${VERSION}_linux_${ARCH}
URL=https://github.com/fatedier/frp/releases/download/v${VERSION}/${NAME}.tar.gz
ARCHIVE=$ROOT/opt/frp/$NAME.tar.gz
CONFIG=$ROOT/etc/frp/frps.toml
UNIT=$ROOT/etc/systemd/system/frps.service

[ -n "$ROOT" ] || [ "$(id -u)" -eq 0 ] || { echo "run as root: sudo bash $0" >&2; exit 1; }
mkdir -p -m 0755 "$ROOT/opt/frp" "$ROOT/etc/systemd/system"
mkdir -p -m 0700 "$ROOT/etc/frp"

# 1. The pinned frps, kept with its archive under /opt/frp.
if [ ! -e "$ARCHIVE" ]; then
  download="$ARCHIVE.download.$$"
  curl -fsSL --proto '=https' --tlsv1.2 -o "$download" "$URL"
  echo "$SHA256  $download" | sha256sum -c --quiet - || { echo "downloaded archive has the wrong sha256: $download" >&2; exit 1; }
  mv -n "$download" "$ARCHIVE"
fi
echo "$SHA256  $ARCHIVE" | sha256sum -c --quiet - || { echo "$ARCHIVE has the wrong sha256; inspect it by hand" >&2; exit 1; }
[ -e "$ROOT/opt/frp/$NAME/frps" ] || tar -xzf "$ARCHIVE" -C "$ROOT/opt/frp" --no-same-owner "$NAME/frps"

# 2. The config, with a new relay key. Its characters are ones TOML and frp's config template leave alone.
TOKEN=
if [ ! -e "$CONFIG" ]; then
  TOKEN=$(head -c 32 /dev/urandom | base64 | tr -d '\n')
  (umask 077; cat > "$CONFIG" <<EOF
bindPort = 7000
auth.method = "token"
auth.token = "$TOKEN"
transport.tls.force = true
allowPorts = [{ single = 8080 }]
EOF
  )
fi

# 3. A hardened unit: no root, and the config is handed over as a systemd credential.
expected_unit="[Unit]
Description=GSS delivery relay (frps $VERSION)
Wants=network-online.target
After=network-online.target

[Service]
DynamicUser=yes
LoadCredential=frps.toml:/etc/frp/frps.toml
ExecStart=/opt/frp/$NAME/frps -c %d/frps.toml
Restart=always
RestartSec=5
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
CapabilityBoundingSet=
RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX

[Install]
WantedBy=multi-user.target"
if [ -e "$UNIT" ]; then
  [ "$(cat "$UNIT")" = "$expected_unit" ] || { echo "$UNIT differs from this script's unit; inspect it by hand" >&2; exit 1; }
else
  printf '%s\n' "$expected_unit" > "$UNIT"
fi

"$SYSTEMCTL" daemon-reload
"$SYSTEMCTL" enable --now frps.service

echo "Relay installed: frps $VERSION ($ARCH). Port 7000 takes the NAS tunnel; port 8080 is the CloudFront origin."
if [ -n "$TOKEN" ]; then
  echo "Send Stoarama this instance's public address and this relay key through a secure channel (a 1Password share):"
  echo "relay key: $TOKEN"
else
  echo "Kept the existing $CONFIG; its relay key is unchanged."
fi
