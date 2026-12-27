import copy
import json
import tempfile
import unittest
from pathlib import Path

from ci_engine_image_audit import prepare_eval, verify_dist, base_ref
from test_engine_image_audit import fixture
from ci_image_audit import verify_hosted_binding
from ci_preserve_scan import preserve


class OCIHardening(unittest.TestCase):
    def test_notice_copy_in_all_contexts(self):
        root=Path(__file__).resolve().parents[1]
        for name in ("Dockerfile","Dockerfile.pool","Dockerfile.ha","Dockerfile.pg-only","deploy/images/Dockerfile.distributed"):
            content=(root/name).read_text()
            self.assertTrue(any(line.startswith("COPY ") and all(n in line.split() for n in ("LICENSE","NOTICE","THIRD_PARTY_NOTICES.md"))
                                for line in content.splitlines()), name)
        from gpu_image_delivery import APP as gpu_app
        from serving_image import APP as serving_app
        self.assertTrue({"LICENSE","NOTICE","THIRD_PARTY_NOTICES.md"}<=gpu_app&serving_app)

    def test_strict_scanner_binding(self):
        iid="sha256:"+"a"*64
        n={"source":{"metadata":{"imageID":iid}}}
        c={"metadata":{"component":{"type":"container","name":"sha256","version":iid.split(":")[1]}}}
        db={"built":"fixture","schemaVersion":"schema","valid":True}
        g={"source":{"type":"image","target":{"imageID":iid}},"descriptor":{"db":{"status":copy.deepcopy(db)},
           "configuration":{"only-fixed":False,"only-notfixed":False,"exclude":[],"ignore-wontfix":"","vex-documents":[],"vex-add":[]}}}
        self.assertTrue(verify_hosted_binding(n,c,g,db,iid)["grype_image_id_matches"])
        for source in ("image","db","cdx","filters"):
            a,b,x,d=copy.deepcopy(n),copy.deepcopy(c),copy.deepcopy(g),copy.deepcopy(db)
            if source=="image":x["source"]["target"]["imageID"]="sha256:"+"b"*64
            elif source=="db":x["descriptor"]["db"]["status"]["built"]="wrong"
            elif source=="cdx":b["metadata"]["component"]["version"]="wrong"
            else:x["descriptor"]["configuration"]["only-fixed"]=True
            with self.assertRaises(ValueError):verify_hosted_binding(a,b,x,d,iid)

    def test_distributed_minimal_context_and_tamper(self):
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/"ctx";m=prepare_eval("distributed",fixture("distributed"),p)
            self.assertEqual(m["base_image"],base_ref("distributed"))
            self.assertEqual(verify_dist(p),m)
            self.assertTrue({"LICENSE","NOTICE","THIRD_PARTY_NOTICES.md"}<=set(m["files"]))
            (p/"NOTICE").write_text("tampered")
            with self.assertRaises(ValueError):verify_dist(p)

    def test_private_evidence_retention(self):
        with tempfile.TemporaryDirectory() as td:
            r=Path(td);work=r/"scan";work.mkdir()
            for n in ("pool.cdx.json","pool.syft.json","pool.grype.json","pool.gate.json","db.json"):
                (work/n).write_text(json.dumps({"fixture":n}))
            (work/"bad.cdx.json").write_text("partial")
            (work/"credential.json").write_text('{"token":"never-copy"}')
            (work/"scan.log").write_text("private")
            dest=r/"gf-release-evidence"
            results=preserve(work,dest,r,"cpu-audit")
            self.assertEqual(len(results),5)
            self.assertFalse((dest/"cpu-audit"/"credential.json").exists())
            with self.assertRaises(FileExistsError):preserve(work,dest,r,"cpu-audit")
            with self.assertRaises(ValueError):preserve(work,r.parent/"outside",r,"pg-only")
            link=r/"link";link.symlink_to(dest)
            with self.assertRaises(ValueError):preserve(work,link,r,"pg-only")


if __name__=="__main__":unittest.main()
