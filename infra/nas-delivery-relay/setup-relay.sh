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
  aarch64|arm64) ARCH=arm64
    ARCHIVE_SHA256=8edf590b0c396fa42f9c147121a76af83cfc2002b08f5aef0ea1008c43482019
    FRPS_SHA256=45a45650cf6ad2568a90f646b1ad79ac483510c1d845ecc55c532ad271ff5366 ;;
  x86_64|amd64) ARCH=amd64
    ARCHIVE_SHA256=1d9875210972a5d1a62b2dc4c48df45ab0af05d3ca1b5e494a014428259df803
    FRPS_SHA256=2322762939e66e66850bbc9103b6d73fec39e83bd8ad6c71ebeeb120d56d6ab3 ;;
  *) echo "unsupported architecture: ${RELAY_ARCH:-$(uname -m)}" >&2; exit 1 ;;
esac
NAME=frp_${VERSION}_linux_${ARCH}
URL=https://github.com/fatedier/frp/releases/download/v${VERSION}/${NAME}.tar.gz
ARCHIVE=$ROOT/opt/frp/$NAME.tar.gz
FRPS=$ROOT/opt/frp/$NAME/frps
CONFIG=$ROOT/etc/frp/frps.toml
UNIT=$ROOT/etc/systemd/system/frps.service

refuse() { echo "$1; inspect it by hand (nothing was changed or removed)" >&2; exit 1; }
[ -n "$ROOT" ] || [ "$(id -u)" -eq 0 ] || { echo "run as root: sudo bash $0" >&2; exit 1; }
for tool in curl sha256sum tar base64 head; do
  command -v "$tool" >/dev/null || { echo "missing $tool; install it and rerun" >&2; exit 1; }
done
mkdir -p -m 0755 "$ROOT/opt/frp" "$ROOT/etc/systemd/system"
mkdir -p -m 0700 "$ROOT/etc/frp"

# 1. The pinned frps, kept with its archive under /opt/frp and checked on every run.
if [ ! -e "$ARCHIVE" ]; then
  download=$(mktemp "$ARCHIVE.download.XXXXXX")
  curl -fsSL --proto '=https' --tlsv1.2 -o "$download" "$URL"
  echo "$ARCHIVE_SHA256  $download" | sha256sum -c --quiet - || refuse "the download $download has the wrong sha256"
  mv -n "$download" "$ARCHIVE"
fi
echo "$ARCHIVE_SHA256  $ARCHIVE" | sha256sum -c --quiet - || refuse "$ARCHIVE has the wrong sha256"
[ -e "$FRPS" ] || tar -xzf "$ARCHIVE" -C "$ROOT/opt/frp" --no-same-owner --keep-old-files "$NAME/frps"
echo "$FRPS_SHA256  $FRPS" | sha256sum -c --quiet - || refuse "$FRPS has the wrong sha256"

# 2. The config. Its key uses only characters TOML and frp's config template leave alone, and the key
#    is never printed: it stays in this root-only file.
config_text() {
  printf 'bindPort = 7000\nauth.method = "token"\nauth.token = "%s"\ntransport.tls.force = true\nallowPorts = [{ single = 8080 }]\n' "$1"
}
if [ -e "$CONFIG" ]; then
  key=$(sed -n 's/^auth\.token = "\(.*\)"$/\1/p' "$CONFIG")
  [ "$(cat "$CONFIG")" = "$(config_text "$key")" ] || refuse "$CONFIG differs from this script's config"
else
  (umask 077; config_text "$(head -c 32 /dev/urandom | base64 | tr -d '\n')" > "$CONFIG")
fi
"$FRPS" verify -c "$CONFIG" >/dev/null || refuse "frps rejected $CONFIG"

# 3. A hardened unit: no root, and the config is handed over as a systemd credential.
unit_text="[Unit]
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
  [ "$(cat "$UNIT")" = "$unit_text" ] || refuse "$UNIT differs from this script's unit"
else
  printf '%s\n' "$unit_text" > "$UNIT"
fi

"$SYSTEMCTL" daemon-reload
"$SYSTEMCTL" enable --now frps.service
sleep 3
"$SYSTEMCTL" is-active --quiet frps.service || { echo "frps is not running; see: journalctl -u frps" >&2; exit 1; }

echo "Relay running: frps $VERSION ($ARCH). Port 7000 takes the NAS tunnel; port 8080 is the CloudFront origin."
echo "Send Stoarama this instance's public address and the relay key through a secure channel (a 1Password share)."
echo "Read the key with: sudo grep auth.token /etc/frp/frps.toml"
