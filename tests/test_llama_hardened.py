import copy,json,tempfile,unittest
from datetime import datetime,timezone
from pathlib import Path
from ci_llama_hardened import plan,context,verify_context,validate_probe,ROOT,BINARY,NOTICES
from gpu_image_delivery import sha
from gpu_image_lab import check_scan

class LlamaHardening(unittest.TestCase):
    def test_pinned_server_context_and_no_security_bypass(self):
        p=plan();self.assertLess(p["server_compressed_bytes"],p["original_full_compressed_bytes"])
        self.assertFalse(p["commercial_approval"])
        with tempfile.TemporaryDirectory() as t:
            c=Path(t)/"ctx";m=context(c);self.assertEqual(verify_context(c),m)
            docker=(c/"Dockerfile").read_text()
            self.assertIn("signed-by=/usr/share/keyrings/ubuntu-archive-keyring.gpg",docker)
            self.assertIn("noble-security",docker);self.assertIn("--no-install-recommends install python3",docker)
            self.assertNotIn("--allow-unauthenticated",docker);self.assertNotIn("Check-Valid-Until=false",docker)
            self.assertLess(docker.index("USER 1000:1000"),docker.index("python3 /app/serving_image.py check-build"))
            (c/"app/NOTICE").write_text("tampered")
            with self.assertRaises(ValueError):verify_context(c)
    def test_probe_fails_closed_for_wrong_binary_and_dev_packages(self):
        p={"python":"3.12","machine":"x86_64","uid":1000,"cuda":"12.8","gpu_validated":False,"binary_sha256":BINARY,
           "notices":{n:sha(ROOT/n) for n in NOTICES},"os_packages":{"python3":"1","python3.12":"1","libpython3.12-stdlib":"1"},"packages":{}}
        self.assertEqual(validate_probe(p),p)
        for patch in ({"uid":0},{"binary_sha256":"a"*64},{"packages":{"transformers":"4.57.6"}},{"os_packages":{**p["os_packages"],"linux-libc-dev":"1"}}):
            with self.assertRaises(ValueError):validate_probe({**p,**patch})
    def test_minimal_os_runtime_still_fails_on_missing_and_ignored_matches(self):
        iid="sha256:"+"a"*64
        o={k:"1" for k in ["python3","python3.12","libpython3.12-stdlib","libssl3t64","openssl","libc6"]}
        syft={"source":{"type":"image","metadata":{"imageID":iid}},"descriptor":{"name":"syft","version":"1.58.0"},"artifacts":[{"name":n,"version":v,"type":"deb"} for n,v in o.items()]}
        cdx={"bomFormat":"CycloneDX","components":[{"name":"python3"}]}
        g={"descriptor":{"name":"grype","version":"0.124.0"},"matches":[],"ignoredMatches":[]}
        now=datetime.now(timezone.utc);db={"valid":True,"built":now.isoformat(),"schemaVersion":"6"}
        self.assertTrue(check_scan(syft,cdx,g,db,iid,{"packages":{}},now,os_runtime_inventory=o)["engineering_scan_passed"])
        with self.assertRaises(ValueError):check_scan(syft,cdx,g,db,iid,{"packages":{}},now)
        with self.assertRaises(ValueError):check_scan(syft,cdx,g,db,iid,{"packages":{}},now,os_runtime_inventory={**o,"missing":"1"})
        high={**g,"matches":[{"vulnerability":{"severity":"High"}}]}
        self.assertFalse(check_scan(syft,cdx,high,db,iid,{"packages":{}},now,os_runtime_inventory=o)["engineering_scan_passed"])
        with self.assertRaises(ValueError):check_scan(syft,cdx,{**g,"ignoredMatches":[{}]},db,iid,{"packages":{}},now,os_runtime_inventory=o)
if __name__=="__main__":unittest.main()
