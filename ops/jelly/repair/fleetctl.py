#!/usr/bin/env python3
"""Exact Jelly-only fleet controller shim; no credentials loaded on Sunny."""
import hashlib
import importlib.util
import os
from pathlib import Path
import re
import sys

sys.dont_write_bytecode = True


def pinned(path, variable):
    pin = os.environ[variable]
    if not re.fullmatch("[0-9a-f]{64}", pin):
        raise ValueError
    with path.open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != pin:
            raise ValueError


def main():
    try:
        if len(sys.argv) < 2 or sys.argv[1] not in ("fleet-build", "fleet-publish", "fleet-read-profile"):
            raise ValueError
        here = Path(__file__).resolve().parent
        binary = here / "stoaramactl.bin"
        common = here / "repairctl.py"
        pinned(binary, "FLEET_BINARY_SHA256")
        pinned(common, "FLEET_CREDENTIAL_SHIM_SHA256")
        spec = importlib.util.spec_from_file_location("fleet_credential_shim", common)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        write = sys.argv[1] == "fleet-publish" and "--apply" in sys.argv[2:]
        env = module.credential_env(readonly=not write, fleet=True)
        pinned(binary, "FLEET_BINARY_SHA256")
        os.execve(str(binary), [str(binary), "collation-v2", *sys.argv[1:]], env)
    except Exception:
        raise SystemExit("fleet controller binding or credential configuration refused") from None


if __name__ == "__main__":
    main()
