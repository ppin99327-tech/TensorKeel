import tempfile,unittest
from pathlib import Path
from dependency_advisories import scan
HASH="a"*64
class AdvisoryTests(unittest.TestCase):
    def test_exact_hash_available_and_unknown_is_blocked(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"requirements-test.lock";p.write_text("example==1.2.3 --hash=sha256:"+HASH+"\n")
            def ok(n,v):return {"info":{"version":v,"license_expression":"MIT"},"vulnerabilities":[],"urls":[{"digests":{"sha256":HASH},"yanked":False}]}
            self.assertTrue(scan(d,ok)["passed"])
            def yanked(n,v):
                a=ok(n,v);a["urls"][0]["yanked"]=True;return a
            self.assertFalse(scan(d,yanked)["passed"])
            def vuln(n,v):
                a=ok(n,v);a["vulnerabilities"]=[{"id":"TEST-advisory","fixed_in":["1.2.4"]}];return a
            self.assertEqual(scan(d,vuln)["summary"]["active_advisories"],1)
            def missing(n,v):raise OSError("offline")
            self.assertFalse(scan(d,missing)["passed"])
    def test_malformed_lock_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            (Path(d)/"requirements-test.lock").write_text("example>=1\n")
            with self.assertRaises(ValueError):scan(d,lambda *_:{})
