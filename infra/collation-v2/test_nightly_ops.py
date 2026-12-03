import os
import pathlib
import sqlite3
import subprocess
import tempfile
import unittest


class NightlyOpsTest(unittest.TestCase):
    def test_plan_exports_authoritative_ledger_and_fails_without_it(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            db = root / "ledger.sqlite"
            with sqlite3.connect(db) as conn:
                conn.execute("CREATE TABLE clips(clip_id INT,status TEXT,orig_sha256 TEXT,repaired_key TEXT,repaired_size INT,repaired_sha256 TEXT)")
                conn.execute("INSERT INTO clips VALUES(7,'failed',NULL,NULL,NULL,NULL)")
            calls = root / "calls"
            ctl = root / "ctl"
            ctl.write_text(r"""#!/usr/bin/env python3
import pathlib,sys
args=sys.argv[1:]
calls=pathlib.Path(__file__).with_name("calls")
with calls.open("a") as f: f.write(args[1]+"\n")
if args[1]=="plan":
    ledger=pathlib.Path(args[args.index("--repair-ledger")+1])
    assert ledger.read_text()=="clip_id\tstatus\torig_sha256\trepaired_key\trepaired_size\trepaired_sha256\n7\tfailed\t\t\t\t\n"
    pathlib.Path(args[args.index("--out")+1]).write_text("{}\n")
elif args[1]=="put-worklist":
    assert pathlib.Path(args[args.index("--worklist")+1]).is_file()
else:
    raise AssertionError(args)
""")
            ctl.chmod(0o700)
            script = pathlib.Path(__file__).with_name("nightly-ops.sh")
            env = dict(os.environ, STOARAMACTL=str(ctl), REPAIR_LEDGER_DB=str(db))
            subprocess.run(["sh", str(script), "plan"], env=env, check=True)
            self.assertEqual(calls.read_text(), "plan\nput-worklist\n")
            calls.unlink()
            env["REPAIR_LEDGER_DB"] = str(root / "missing.sqlite")
            self.assertNotEqual(subprocess.run(["sh", str(script), "plan"], env=env).returncode, 0)
            self.assertFalse(calls.exists())
