"""Release-lane denial using pinned public package metadata; no runtime engine."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import patch
import zipfile

import ci_sglang_blocker as gate
import serving_image as serving

ROOT=Path(__file__).resolve().parents[1]


def spec(version="1.0.1", digest=gate.BASE_MANIFEST, review="operator reviewed"):
    return {"schema":serving.SCHEMA,"engine":"sglang",
            "base_image":"docker.io/lmsysorg/sglang-runtime@sha256:"+digest,
            "python":"3.12","cuda":"13.4","minimum_driver":"580.0",
            "compute_capabilities":["8.0","8.9","9.0"],
            "packages":{"sglang":version,"torch":"2.15.0+cu134","transformers":"5.19.0"},
            "engine_binary":None,"engine_binary_sha256":None,
            "engine_revision":"v"+version,"review_reference":review,"mode":"generate"}


def create_metadata(root, *, version="1.0.1", pillow="pillow<13"):
    raw=("Metadata-Version: 2.4\nName: sglang\nVersion: "+version+"\nRequires-Python: >=3.11\n"+
         "".join("Requires-Dist: "+x+"\n" for x in sorted((gate.EXPECTED_DIRECT-{"pillow<13"})|{pillow})))
    p=root/gate.WHEEL_NAME
    with zipfile.ZipFile(p,"w") as z:z.writestr(gate.METADATA_NAME,raw+"\n")
    return p,hashlib.sha256(p.read_bytes()).hexdigest(),p.stat().st_size


def write_sources(root):
    records={
      "sglang-pypi.json":{"info":{"name":"sglang","version":"1.0.1","requires_dist":list(gate.EXPECTED_DIRECT)},
                            "urls":[{"filename":gate.WHEEL_NAME,"size":gate.WHEEL_SIZE,"digests":{"sha256":gate.WHEEL_SHA256},"yanked":False,"url":"https://files.pythonhosted.org/example"}]},
      "sglang-index.json":{"name":"sglang","versions":["1.0.0","1.0.1"]},
      "pillow-index.json":{"name":"pillow","versions":["11.3.0","12.3.0","13.0.0"]},
      "pillow-12.3.0.json":{"info":{"name":"Pillow","version":"12.3.0"},
                               "vulnerabilities":[{"id":gate.ADVISORY_ID,"aliases":[gate.CVE],"fixed_in":["13.0.0"],"withdrawn":None}]},
      "pillow-13.0.0.json":{"info":{"name":"Pillow","version":"13.0.0"},"vulnerabilities":[]},
      "ghsa-8g5g-8vmr-9782.json":{"ghsa_id":gate.ADVISORY_ID,"cve_id":gate.CVE,"severity":"critical","withdrawn_at":None,
                                    "vulnerabilities":[{"package":{"ecosystem":"pip","name":"Pillow"},"vulnerable_version_range":"<= 12.3.0","first_patched_version":"13.0.0"}]},
      "transformers-5.19.0.json":{"info":{"name":"transformers","version":"5.19.0"},
                                    "vulnerabilities":[{"id":gate.TRANSFORMERS_ADVISORY,"aliases":[gate.TRANSFORMERS_CVE],"fixed_in":["5.25.0"],"withdrawn":None}]},
      "transformers-5.25.0.json":{"info":{"name":"transformers","version":"5.25.0"},"vulnerabilities":[]},
      "ghsa-p9cj-vqc4-6qf6.json":{"ghsa_id":gate.TRANSFORMERS_ADVISORY,"cve_id":gate.TRANSFORMERS_CVE,"severity":"high","withdrawn_at":None,
                                    "vulnerabilities":[{"package":{"ecosystem":"pip","name":"transformers"},"vulnerable_version_range":"< 5.25.0","first_patched_version":"5.25.0"}]},
    }
    for n,v in records.items():(root/n).write_text(json.dumps(v))
    return records


class SGLangBlockerTests(unittest.TestCase):
    def setUp(self):
        d=tempfile.TemporaryDirectory();self.addCleanup(d.cleanup);self.root=Path(d.name)

    def test_wheel_metadata_integrity_and_constraint(self):
        p,h,n=create_metadata(self.root)
        self.assertEqual(gate.read_metadata(p,h,n)["pillow_requirement"],"pillow<13")
        with self.assertRaises(ValueError):gate.read_metadata(p,"b"*64,n)
        p.unlink();p,h,n=create_metadata(self.root,pillow="pillow>=13")
        with self.assertRaises(ValueError):gate.read_metadata(p,h,n)

    def test_no_compatible_stable_release_and_no_false_pass(self):
        write_sources(self.root)
        with patch.object(gate,"read_metadata",return_value={"wheel_sha256":gate.WHEEL_SHA256}):
            r=gate.inspect(self.root)
        self.assertEqual(r["status"],"BLOCKED_NO_OFFICIAL_COMPATIBLE_PATCHED_PILLOW_RELEASE")
        self.assertFalse(r["published_stable_candidate_satisfies_both"])
        self.assertTrue(r["additional_exact_dependency_advisory"]["exact_pin_excludes_fix"])
        self.assertEqual(r["additional_exact_dependency_advisory"]["severity"],"high")
        self.assertFalse(r["engineering_scan_passed"])
        self.assertFalse(r["runtime_validated"])
        self.assertFalse(r["image_built"])
        self.assertFalse(r["commercial_approval"])

    def test_changed_public_releases_require_re_review(self):
        for n,new in [("pillow-index.json","12.4.0"),("pillow-index.json","12.3.0.post1"),("pillow-index.json","12.4.0.post1"),
                      ("sglang-index.json","1.0.2"),("sglang-index.json","1.0.1.post1")]:
            records=write_sources(self.root)
            records[n]["versions"].append(new);(self.root/n).write_text(json.dumps(records[n]))
            with self.subTest(new=new),patch.object(gate,"read_metadata",return_value={}):
                with self.assertRaises(ValueError):gate.inspect(self.root)

    def test_changed_advisory_rejected(self):
        for n in ("ghsa-8g5g-8vmr-9782.json","ghsa-p9cj-vqc4-6qf6.json"):
            records=write_sources(self.root)
            records[n]["severity"]="medium";(self.root/n).write_text(json.dumps(records[n]))
            with self.subTest(n=n),patch.object(gate,"read_metadata",return_value={}):
                with self.assertRaises(ValueError):gate.inspect(self.root)

    def test_known_release_and_base_block_before_import_or_artifact(self):
        other="a"*64
        for s in [spec(),spec("1.0.1",other),spec("1.0.1+local",other),spec("0!1.0.1.0",other),spec("1.0.2")]:
            with self.subTest(s=s):
                with self.assertRaises(ValueError):serving.validate_runtime(s)
                with patch.object(serving,"read_json",return_value=s),patch.object(serving,"check_build") as b,patch.object(serving,"artifact_contract") as a:
                    with self.assertRaises(ValueError):serving.run_serving(types.SimpleNamespace(engine="sglang"))
                    b.assert_not_called();a.assert_not_called()
        future=spec("1.0.2",other)
        # Schema acceptance of a fictional future independently reviewed
        # identity is not actual image/runtime or security qualification.
        self.assertEqual(serving.validate_runtime(future),future)

    def test_actual_cli_evaluation_context_still_allowed_but_never_run(self):
        s=spec(review="evaluation-only:"+gate.BASE_MANIFEST)
        p=self.root/"runtime.json";p.write_text(json.dumps(s));ctx=self.root/"ctx"
        def cli(*args):return subprocess.run([sys.executable,str(ROOT/"serving_image.py"),*args],capture_output=True,text=True)
        r=cli("prepare","--runtime-spec",str(p),"--output",str(ctx));self.assertEqual(r.returncode,0,r.stdout+r.stderr)
        self.assertFalse(json.loads(r.stdout)["image_built"])
        self.assertEqual(serving.verify_context(ctx)["runtime"],s)
        with patch.object(serving,"read_json",return_value=s),patch.object(serving,"check_build") as b:
            with self.assertRaises(ValueError):serving.run_serving(types.SimpleNamespace(engine="sglang"))
            b.assert_not_called()


if __name__=="__main__":unittest.main()
