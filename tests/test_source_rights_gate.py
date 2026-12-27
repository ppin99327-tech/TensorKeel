import copy
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import zipfile

from source_rights_gate import BOUNDARY, REQUIRED, SCHEMA, SCOPE, gate


@unittest.skipUnless(shutil.which("openssl"), "openssl unavailable")
class SourceRightsGate(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.path = Path(cls.tmp.name)
        cls.key = cls.path / "key"
        cls.pub = cls.path / "pub"
        cls.zip = cls.path / "source.zip"
        cls.sig = cls.path / "sig"
        cls.manifest = cls.path / "review.json"
        subprocess.run(["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out", str(cls.key)], check=True, capture_output=True)
        subprocess.run(["openssl", "pkey", "-in", str(cls.key), "-pubout", "-out", str(cls.pub)], check=True, capture_output=True)
        cls.pin = hashlib.sha256(cls.pub.read_bytes()).hexdigest()

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def make_zip(self, content=b"fixture source only"):
        root = "tensorkeel-1.0.0-rc2/"
        with zipfile.ZipFile(self.zip, "w") as z:
            z.writestr(root + "README.md", content)
            z.writestr(root + "source-checksums.json", json.dumps({"README.md": hashlib.sha256(content).hexdigest()}))

    def setUp(self):
        self.make_zip()
        self.now = 2000
        e = {"reference": "synthetic fixture only", "reviewer": "fixture", "reviewed_at": 1000,
             "expires_at": 3000, "decision": "approved"}
        self.record = {"schema": SCHEMA, "scope": SCOPE, "version": "1.0.0-rc2", "source_sha256": hashlib.sha256(self.zip.read_bytes()).hexdigest(),
                       "review_id": "fixture-only", "template_only": False, "boundary": dict(BOUNDARY),
                       "reviews": {k: dict(e) for k in REQUIRED}, "market_fto_reviews": {"JP": dict(e), "CN": dict(e)}}
        self.sign()

    def sign(self, raw=None):
        self.manifest.write_text(json.dumps(self.record) if raw is None else raw)
        subprocess.run(["openssl", "dgst", "-sha256", "-sign", str(self.key), "-out", str(self.sig), str(self.manifest)], check=True, capture_output=True)

    def run_gate(self, **kwargs):
        args = dict(archive=self.zip, manifest=self.manifest, signature=self.sig, public_key=self.pub, public_key_sha256=self.pin,
                    version="1.0.0-rc2", markets=["JP", "CN"], now=self.now)
        return gate(**(args | kwargs))

    def test_valid_fixture_not_clearance(self):
        out = self.run_gate()
        self.assertTrue(out["internal_review_attestation_verified"])
        for name in ("legal_clearance_verified", "publication_performed", "runtime_distribution_approved", "production_qualified"):
            self.assertIs(out[name], False)

    def test_source_changed_even_with_valid_new_checksums(self):
        self.make_zip(b"altered contents")
        with self.assertRaisesRegex(ValueError, "exact source"):
            self.run_gate()

    def test_version_and_signature_key_pin_mismatch(self):
        for kw in ({"version": "1.0.0-rc3"}, {"public_key_sha256": "0" * 64}):
            with self.subTest(kw=kw), self.assertRaises(ValueError):
                self.run_gate(**kw)
        self.manifest.write_text(self.manifest.read_text() + " ")
        with self.assertRaisesRegex(ValueError, "signature"):
            self.run_gate()

    def test_markets_cannot_be_omitted_extended_or_duplicated(self):
        for m in (["JP"], ["JP", "CN", "US"], ["JP", "JP"], ["WORLD"], []):
            with self.subTest(m=m), self.assertRaises(ValueError):
                self.run_gate(markets=m)

    def test_pending_expired_future_and_template(self):
        original = copy.deepcopy(self.record)
        cases = [("decision", "pending"), ("expires_at", self.now), ("reviewed_at", self.now + 1), ("reviewed_at", True)]
        for field, value in cases:
            self.record = copy.deepcopy(original)
            self.record["market_fto_reviews"]["JP"][field] = value
            self.sign()
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.run_gate()
        self.record = original
        self.record["template_only"] = True
        self.sign()
        with self.assertRaisesRegex(ValueError, "non-template"):
            self.run_gate()

    def test_boundary_strict_bools_no_unsupported_modes(self):
        original = copy.deepcopy(self.record)
        for field in BOUNDARY:
            self.record = copy.deepcopy(original)
            self.record["boundary"][field] = not BOUNDARY[field]
            self.sign()
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "architecture boundary"):
                self.run_gate()
        self.record = original
        self.record["boundary"]["mps"] = 0
        self.sign()
        with self.assertRaisesRegex(ValueError, "architecture boundary"):
            self.run_gate()

    def test_missing_evidence_and_duplicate_json(self):
        original = copy.deepcopy(self.record)
        del self.record["reviews"]["maintainer_publication_approval"]
        self.sign()
        with self.assertRaises(ValueError):
            self.run_gate()
        self.sign(json.dumps(original)[:-1] + ',"schema":"' + SCHEMA + '"}')
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.run_gate()


if __name__ == "__main__":
    unittest.main()
