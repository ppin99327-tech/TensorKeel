"""Check evidence consistency and scope; this is not a new physical GPU test."""
import hashlib
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "docs" / "evidence"


def digest(file):
    return hashlib.sha256(file.read_bytes()).hexdigest()


class ReleaseEvidenceTests(unittest.TestCase):
    def test_a100_evidence_scope_and_pass_count(self):
        result = json.loads((EVIDENCE / "a100-2026-12-27.json").read_text())
        self.assertEqual(result["scope"], "REAL_CUDA_WORKER_LOOPBACK_PG_SINGLE_SERVER")
        self.assertEqual(result["database"], "postgres")
        self.assertEqual(result["device"]["model"], "NVIDIA A100 80GB PCIe")
        self.assertEqual(result["device"]["mig"], "Disabled")
        self.assertNotIn("device_uuid_sha256", result)
        checks = result["checks"]
        self.assertEqual(result["passed"], 11)
        self.assertEqual(len(checks), 11)
        self.assertEqual(len({c["name"] for c in checks}), 11)
        self.assertTrue(all(c["passed"] is True for c in checks))
        by_name = {c["name"]: c for c in checks}
        self.assertEqual(by_name["five_results_exact_durable_completion_delta"]["observation"], 5)
        for limit in ("Kubernetes", "multi-card", "FTO"):
            self.assertIn(limit, result["not_validated"])
        self.assertEqual(result["source_manifest_sha256"], digest(EVIDENCE / "a100-tested-source-manifest.json"))
        self.assertEqual(len(result["original_result_sha256"]), 64)

    def test_current_candidate_and_measured_program_inputs(self):
        tested = json.loads((EVIDENCE / "a100-tested-source-manifest.json").read_text())
        current = json.loads((ROOT / "reviewed-source-sha256.json").read_text())
        self.assertEqual(set(tested), set(current))
        self.assertEqual(len(current), 27)
        self.assertEqual(set(f for f in tested if tested[f] != current[f]), {"NOTICE", "THIRD_PARTY_NOTICES.md", "gpu_acceptance.py", "hub.py", "gateway.py", "api_contract.py", "worker.py", "dashboard.html", "telemetry.py", "compliance.py", "pgstore.py", "credentials.py", "kv.py"})
        for name, expected in current.items():
            with self.subTest(name=name):
                self.assertEqual(digest(ROOT / name), expected)

    def test_runtime_lock_matches_observed_inventory(self):
        runtime = json.loads((EVIDENCE / "a100-runtime.json").read_text())
        self.assertEqual(runtime["torch"], "2.14.1+cu126")
        self.assertEqual(runtime["cuda"], "12.6")
        lock = EVIDENCE / "a100-torch-cu126.lock"
        self.assertEqual(runtime["torch_lock_sha256"], digest(lock))
        lines = lock.read_text().splitlines()
        self.assertEqual(len(lines), 28)
        for line in lines:
            self.assertRegex(line, r" --hash=sha256:[0-9a-f]{64}$")
            self.assertRegex(line, r" @ https://(download(-r2)?\.pytorch\.org|files\.pythonhosted\.org|pypi\.nvidia\.com)/")


if __name__ == "__main__":
    unittest.main()
