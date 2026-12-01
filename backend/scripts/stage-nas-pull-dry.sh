#!/usr/bin/env bash
# Reproduce the exact NAS client artifact and its SHA from a named source
# revision, with no network and no credentials.
#
# The published artifact is release-nas-pull.sh's output for the same inputs:
# the reviewed source with its single `CLIENT_VERSION = "development"`
# placeholder replaced by NAS_VERSION, then hashed. This script performs that
# exact transformation and prints the manifest line, so an operator or reviewer
# can verify a staged artifact byte-for-byte before promotion.
#
# usage:
#   stage-nas-pull-dry.sh --version VERSION --source-file PATH [--out DIR]
#   stage-nas-pull-dry.sh --version VERSION --git-ref REF  [--out DIR]
#
# --git-ref reads clients/nas-pull/stoarama_pull.py at that revision from the
# repository containing this script.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

usage() {
  sed -n '2,18p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
  exit 2
}

VERSION=""
SOURCE_FILE=""
GIT_REF=""
OUT_DIR=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --version) VERSION="$2"; shift 2 ;;
    --source-file) SOURCE_FILE="$2"; shift 2 ;;
    --git-ref) GIT_REF="$2"; shift 2 ;;
    --out) OUT_DIR="$2"; shift 2 ;;
    *) usage ;;
  esac
done

if [[ -z "${VERSION}" ]]; then
  echo "error: --version is required" >&2
  exit 1
fi
if [[ ! "${VERSION}" =~ ^[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?$ || "${VERSION}" == *..* ]]; then
  echo "error: invalid VERSION" >&2
  exit 1
fi
if [[ -n "${SOURCE_FILE}" && -n "${GIT_REF}" ]]; then
  echo "error: pass exactly one of --source-file or --git-ref" >&2
  exit 1
fi
if [[ -z "${SOURCE_FILE}" && -z "${GIT_REF}" ]]; then
  echo "error: --source-file or --git-ref is required" >&2
  exit 1
fi

STAGE="$(mktemp -d)"
trap 'rm -rf "${STAGE}"' EXIT
if [[ -n "${OUT_DIR}" ]]; then
  mkdir -p "${OUT_DIR}"
fi

source="${STAGE}/source.py"
if [[ -n "${GIT_REF}" ]]; then
  git -C "${ROOT_DIR}" show "${GIT_REF}:clients/nas-pull/stoarama_pull.py" > "${source}"
else
  cp "${SOURCE_FILE}" "${source}"
fi

artifact="stoarama-pull-${VERSION}.py"
# Exactly the release-nas-pull.sh transformation: one placeholder, replaced.
if [[ "$(grep -Fc 'CLIENT_VERSION = "development"' "${source}")" -ne 1 ]]; then
  echo "error: expected exactly one development version placeholder" >&2
  exit 1
fi
sed "s/CLIENT_VERSION = \"development\"/CLIENT_VERSION = \"${VERSION}\"/" "${source}" > "${STAGE}/${artifact}"
python3 -m py_compile "${STAGE}/${artifact}"
sha256="$(python3 -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "${STAGE}/${artifact}")"
size="$(wc -c < "${STAGE}/${artifact}" | tr -d ' ')"
manifest="$(python3 -c 'import json,sys; print(json.dumps({"version":sys.argv[1],"artifact":sys.argv[2],"sha256":sys.argv[3]},separators=(",",":")))' "${VERSION}" "${artifact}" "${sha256}")"

if [[ -n "${OUT_DIR}" ]]; then
  cp "${STAGE}/${artifact}" "${OUT_DIR}/${artifact}"
  printf '%s' "${manifest}" > "${OUT_DIR}/latest-${VERSION}.json"
fi

source_ref="${GIT_REF:-$(python3 -c 'import hashlib,sys; print("sha256:"+hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "${SOURCE_FILE}")}"
printf 'version  %s\nartifact %s\nsha256   %s\nbytes    %s\nsource   %s\nmanifest %s\n' \
  "${VERSION}" "${artifact}" "${sha256}" "${size}" "${source_ref}" "${manifest}"
