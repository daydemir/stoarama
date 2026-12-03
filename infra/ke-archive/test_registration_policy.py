"""The prospective registry must bind the producer's exact rule and the sealed incident."""
import hashlib
import json
import re
import unittest
from pathlib import Path

import instruments
import ke_archive
import pins

ROOT = Path(__file__).resolve().parents[2]
POLICY = ROOT / "backend/internal/kearchive/policy"
MIGRATION = ROOT / "infra/sql/migrations/0316_ke_archive_registration.sql"


class RegistrationPolicyTests(unittest.TestCase):
    def test_exact_producer_policy(self):
        doc = json.loads((POLICY / "instruments.json").read_text())
        self.assertEqual(doc["instrument_records"],
                         {i.value: instruments.record(i) for i in instruments.Instrument})
        self.assertEqual(doc["join_authority"], ke_archive.JOIN_AUTHORITY)
        self.assertEqual(doc["explicit_non_actions"], ke_archive.NON_ACTIONS)
        self.assertEqual(doc["e5_sha256"], instruments.E5_SHA256)
        self.assertEqual(doc["classifier_sha256"], pins.FILES[
            "clients/nas-pull/v85r/policy/v85-experiment-20261010/classifier-source/classifier85_reject_only_v2.py"])
        self.assertEqual(doc["builder_sha256"], pins.FILES["backend/scripts/gss/continuity_join.py"])
        self.assertEqual(doc["releases"], {
            "73e5cc3a312b9005598c8c3f4a8c700086b3eb1b": "droplet-x86-20261202"})
        # JSONB SQL seed must equal the producer registry, including decimal
        # bound, counts, provenance and full fingerprint.
        sql = MIGRATION.read_text()
        rows = re.findall(r"INSERT INTO ke_archive_instrument_bounds VALUES \('([^']+)',([\d.]+),(\d+),(\d+),(\d+),(\d+),'(.*?)'::jsonb\);", sql)
        self.assertEqual(len(rows), 2)
        for name, upper, skips_joined, skips, controls_joined, controls, raw in rows:
            record = doc["instrument_records"][name]
            b = record["rule_bound"]
            self.assertEqual(json.loads(raw.replace("''", "'")), record)
            self.assertEqual((float(upper), int(skips_joined), int(skips), int(controls_joined), int(controls)),
                             tuple(b[k] for k in ("per_join_upper_pct", "skips_joined", "skips", "controls_joined", "controls")))
        self.assertEqual(re.findall(r"INSERT INTO ke_archive_releases VALUES \('([^']+)','([^']+)'\);", sql),
                         list(doc["releases"].items()))

    def test_permanent_denylist_exact_and_in_sql(self):
        raw = (POLICY / "incident-journal.jsonl").read_bytes()
        doc = json.loads((POLICY / "incident.json").read_text())
        self.assertEqual(hashlib.sha256(raw).hexdigest(), doc["journal_sha256"])
        self.assertEqual(doc["manifest_sha256"], "93dada4351e59e5f7b58c6da5433e106f108596155a63d3e474101668ab559fe")
        rows = [json.loads(x) for x in raw.splitlines()]
        self.assertEqual(len(rows), 15)
        keys = sorted({k for row in rows for k in
                       (row["key"], row["key"].replace("/objects/", "/proofs/").replace(".mp4", ".json"))})
        clips = sorted({c for row in rows for c in row["clip_ids"]})
        units = sorted({row["unit_id"] for row in rows})
        self.assertEqual((len(keys), len(clips), len(units)), (30, 97, 4))
        self.assertEqual((keys, clips, units), (doc["keys"], doc["clip_ids"], doc["unit_ids"]))
        sql = MIGRATION.read_text()
        key_sql = sql.split("INSERT INTO ke_archive_incident_keys(object_key) VALUES", 1)[1].split(";", 1)[0]
        id_sql = sql.split("INSERT INTO ke_archive_incident_clips(clip_id) VALUES", 1)[1].split(";", 1)[0]
        self.assertEqual(re.findall(r"\('([^']+)'\)", key_sql), keys)
        self.assertEqual([int(x) for x in re.findall(r"\((\d+)\)", id_sql)], clips)
        for unit in units:
            self.assertIn("'" + unit + "'", sql)


if __name__ == "__main__":
    unittest.main()
