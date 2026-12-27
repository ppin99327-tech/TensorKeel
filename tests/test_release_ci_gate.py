"""Synthetic offline evidence tests; do not imply GitHub/image acceptance."""
from copy import deepcopy
from datetime import datetime, timezone, timedelta
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import zipfile
from ci_image_audit import vulnerability_gate
from release_ci_gate import REQUIRED_JOBS, read_json, verify_ci_archive, verify_full_scan, verify_native_report


class ReleaseGate(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.archive = self.root / "source.zip"
        data = b"reviewed fixture\n"
        with zipfile.ZipFile(self.archive, "w") as z:
            z.writestr("candidate/README.md", data)
            z.writestr("candidate/source-checksums.json",
                       json.dumps({"README.md": hashlib.sha256(data).hexdigest()}))
        self.digest = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        self.commit = "a" * 40
        self.repo = "example/repo"
        self.run = {"head_sha": self.commit, "repository": {"full_name": self.repo},
                    "head_repository": {"full_name": self.repo},
                    "path": ".github/workflows/ci.yml", "status": "completed",
                    "conclusion": "success", "id": 123, "run_attempt": 2}
        self.jobs = {"total_count": len(REQUIRED_JOBS), "jobs": [
            {"id": i+1, "name": name, "head_sha": self.commit, "run_id": 123,
             "run_attempt": 2, "status": "completed", "conclusion": "success"}
            for i, name in enumerate(sorted(REQUIRED_JOBS))]}

    def ci(self, run=None, jobs=None, evidence_sha=None):
        return verify_ci_archive(self.archive, self.digest, self.commit, self.repo,
                                 run if run is not None else self.run,
                                 jobs if jobs is not None else self.jobs,
                                 evidence_sha or self.digest)

    def test_complete_expected_ci_export_but_no_publication_or_authentication_claims(self):
        r = self.ci()
        self.assertEqual(r["job_count"], 18)
        self.assertTrue(r["same_commit_job_coverage_consistent"])
        for claim in ("github_export_authentication_verified", "artifact_attestation_verified",
                      "runtime_vulnerability_gate_verified", "publication_authorized"):
            self.assertFalse(r[claim])

    def test_documented_attempt_endpoint_can_omit_per_job_attempt(self):
        jobs = deepcopy(self.jobs)
        for row in jobs["jobs"]:
            row.pop("run_attempt")
        self.assertTrue(self.ci(jobs=jobs)["attempt_endpoint_must_be_authenticated_separately"])

    def test_mismatched_source_hash_and_candidate_bytes(self):
        with self.assertRaises(ValueError):
            self.ci(evidence_sha="b"*64)
        self.archive.write_bytes(b"tampered")
        with self.assertRaises(ValueError):
            self.ci()

    def test_incomplete_or_duplicate_matrix_and_unsuccessful_jobs(self):
        for field, value in (("name", "unexpected"), ("name", self.jobs["jobs"][1]["name"]),
                             ("run_attempt", 1), ("run_id", 9), ("head_sha", "b"*40),
                             ("status", "queued"), ("conclusion", "skipped"), ("conclusion", "failure")):
            with self.subTest(field=field, value=value):
                modified = deepcopy(self.jobs)
                modified["jobs"][0][field] = value
                with self.assertRaises(ValueError):
                    self.ci(jobs=modified)
        with self.assertRaises(ValueError):
            self.ci(jobs={"jobs": self.jobs["jobs"][:-1], "total_count": 18})

    def test_run_from_wrong_source_workflow_or_repository(self):
        for field, value in (("head_sha", "b"*40), ("repository", {"full_name": "other/repo"}),
                             ("head_repository", {"full_name": "other/repo"}),
                             ("path", ".github/workflows/other.yml"), ("conclusion", "failure")):
            with self.subTest(field=field):
                with self.assertRaises(ValueError):
                    self.ci(run=dict(self.run, **{field: value}))

    def test_duplicate_json_refused(self):
        path = self.root / "duplicate.json"
        path.write_text('{"a":1,"a":2}')
        with self.assertRaises(ValueError):
            read_json(path)

    def scan(self, vulnerability=None, modify=None):
        image = "sha256:" + "a"*64
        db = {"valid": True, "built": datetime.now(timezone.utc).isoformat(),
              "schemaVersion": "fixture-schema"}
        raw = {
            "syft": {"source": {"type": "image", "metadata": {"imageID": image}},
                     "descriptor": {"name": "syft", "version": "1.58.0"},
                     "artifacts": [{"name": "fixture", "version": "1", "type": "python"},
                                   {"name": "musl", "version": "1", "type": "apk"}]},
            "cdx": {"bomFormat": "CycloneDX", "components": [{"name": "fixture"}],
                    "metadata": {"component": {"type": "container", "name": "sha256",
                                               "version": image[7:]}}},
            "grype": {"source": {"type": "image", "target": {"imageID": image}},
                      "descriptor": {"name": "grype", "version": "0.124.0", "db": {"status": deepcopy(db)},
                                     "configuration": {"only-fixed": False, "only-notfixed": False}},
                      "matches": [{"vulnerability": {"severity": vulnerability}}] if vulnerability else [],
                      "ignoredMatches": []},
            "pip": [{"name": "fixture", "version": "1"}],
            "db": db,
        }
        raw["gate"] = vulnerability_gate(raw["grype"]["matches"])
        if modify:
            modify(raw)
        for key, value in raw.items():
            filename = {"pip": "fixture-pip.json", "db": "db.json"}.get(key, f"fixture.{key}.json")
            (self.root/filename).write_text(json.dumps(value))
        return verify_full_scan(self.root, "fixture", image)

    def test_scan_pass_is_local_config_only(self):
        r = self.scan("Medium")
        self.assertTrue(r["qualification"]["engineering_scan_passed"])
        self.assertFalse(r["registry_manifest_attestation_verified"])
        self.assertFalse(r["distribution_rights_verified"])

    def test_scan_blocks_high_unknown_ignored_and_tampering(self):
        for severity in ("Critical", "High", "Unknown", "new"):
            with self.subTest(severity=severity):
                with self.assertRaises(ValueError):
                    self.scan(severity)
        for tamper in (
            lambda v: v["grype"].update(ignoredMatches=[{}]),
            lambda v: v["grype"]["source"]["target"].update(imageID="sha256:"+"b"*64),
            lambda v: v["grype"]["descriptor"]["configuration"].update(**{"only-fixed": True}),
            lambda v: v["db"].update(built=(datetime.now(timezone.utc)-timedelta(days=4)).isoformat()),
            lambda v: v["gate"].update(blocked=True),
        ):
            with self.assertRaises(ValueError):
                self.scan(modify=tamper)


    def test_native_engine_report_layout_and_hash_binding(self):
        self.scan("Medium")
        image = "sha256:"+"a"*64
        for suffix in ("syft", "cdx", "grype"):
            (self.root/f"image.{suffix}.json").write_bytes(
                (self.root/f"fixture.{suffix}.json").read_bytes())
        (self.root/"metadata.json").write_text(json.dumps({"built": {
            "packages": [{"name": "fixture", "version": "1"}]}}))
        (self.root/"image-inspect.json").write_text(json.dumps([{"Id": image}]))
        names = ("image.syft.json", "image.cdx.json", "image.grype.json", "db.json",
                 "metadata.json", "image-inspect.json")
        summary = {"scope": "PRIVATE_CPU_ENGINE_OCI_SCAN", "local_image_config_id": image,
                   "engineering_scan_passed": True, "blocking_matches": 0,
                   "vulnerability_matches_by_severity": {"medium": 1},
                   "evidence_sha256": {n: hashlib.sha256((self.root/n).read_bytes()).hexdigest()
                                       for n in names}}
        (self.root/"summary.json").write_text(json.dumps(summary))
        r = verify_native_report(self.root, "engine", image)
        self.assertTrue(r["qualification"]["engineering_scan_passed"])
        self.assertFalse(r["registry_manifest_attestation_verified"])
        (self.root/"image.grype.json").write_text("{}")
        with self.assertRaises(ValueError):
            verify_native_report(self.root, "engine", image)


if __name__ == "__main__":
    unittest.main()
