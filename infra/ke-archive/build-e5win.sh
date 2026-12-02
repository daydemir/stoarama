#!/bin/sh
# Build the pinned E5 window producer for the linux/amd64 droplet workers.
# Same source as the measured darwin binary: clients/nas-pull/v85r/producer (git tree
# a6b19f73, identical at 52b630da) plus e5win.go as cmd/e5win, same toolchain go1.27.3.
# Run from an unpacked release. Usage: build-e5win.sh GO_BIN OUT
set -eu
go=$1 out=$2
here=$(cd "$(dirname "$0")" && pwd)
src=$(mktemp -d)
trap 'rm -rf "$src"' EXIT
cp -R "$here/../../clients/nas-pull/v85r/producer/." "$src/"
mkdir -p "$src/cmd/e5win"
cp "$here/e5win.go" "$src/cmd/e5win/main.go"
cd "$src"
test "$("$go" env GOVERSION)" = go1.27.3
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOTOOLCHAIN=local "$go" build -trimpath -buildvcs=false -o "$out" ./cmd/e5win
shasum -a 256 "$out"
