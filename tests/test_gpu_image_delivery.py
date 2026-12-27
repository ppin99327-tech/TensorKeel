import copy
import datetime as dt
import hashlib
import json
import tempfile
import unittest
import zipfile
from pathlib import Path
from gpu_image_delivery import configuration, cuda_pins, prepare, verify_context, verify_wheels, wheel_meta
from gpu_image_lab import check_scan
from gpu_worker_entry import command

BASE="example.invalid/runtime@sha256:"+"a"*64
class ImageDelivery(unittest.TestCase):
    def test_cuda_exact_lock_and_digest(self):
        self.assertEqual(len(cuda_pins()),30)
        cfg=configuration("cuda",BASE)
        self.assertEqual(cfg["expected_runtime"]["torch"],"2.14.1+cu126")
        self.assertEqual(cfg["expected_runtime"]["cuda"],"12.6")
        with self.assertRaises(ValueError):configuration("cuda","example.invalid/runtime:latest")

    def test_vllm_context_integrity(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);spec=p/"spec.json"
            spec.write_text(json.dumps(dict(python="3.12",torch="2.14.1+cu126",cuda="12.6",vllm="0.1.0",transformers="4.1.0")))
            out=p/"context"
            prepare("vllm",BASE,out,spec)
            self.assertEqual(verify_context(out)["profile"],"vllm")
            (out/"app/worker.py").write_text("tampered")
            with self.assertRaises(ValueError):verify_context(out)

    def test_wheels_fail_closed(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);w=p/"sample-1.0-py3-none-any.whl"
            with zipfile.ZipFile(w,"w") as z:z.writestr("sample-1.0.dist-info/METADATA","Name: sample\nVersion: 1.0\n")
            pins={"sample":{"version":"1.0","sha256":hashlib.sha256(w.read_bytes()).hexdigest(),"file":w.name}}
            self.assertEqual(verify_wheels(p,pins)["sample"],w)
            (p/"extra.whl").symlink_to(w)
            with self.assertRaises(ValueError):verify_wheels(p,pins)
            (p/"extra.whl").unlink();w.write_bytes(b"tampered")
            with self.assertRaises(ValueError):verify_wheels(p,pins)

    def test_wheel_metadata_ignores_vendored_dist_info_but_requires_single_root(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);w=p/"sample-1.0-py3-none-any.whl"
            root=("sample-1.0.dist-info/METADATA","Name: sample\nVersion: 1.0\n")
            vendor=("sample/_vendor/dep-2.0.dist-info/METADATA","Name: dep\nVersion: 2.0\n")
            def fixture(entries):
                with zipfile.ZipFile(w,"w") as z:
                    for path,data in entries:z.writestr(path,data)
            fixture([vendor,root])
            self.assertEqual(wheel_meta(w),("sample","1.0"))
            pins={"sample":{"version":"1.0","sha256":hashlib.sha256(w.read_bytes()).hexdigest(),"file":w.name}}
            self.assertEqual(verify_wheels(p,pins)["sample"],w)
            for files in ([vendor], [root,("other-2.0.dist-info/METADATA","Name: other\nVersion: 2.0\n")],
                          [("sample-1.0.dist-info/METADATA",root[1]+"X"*1048576),vendor],
                          [("different-1.0.dist-info/METADATA",root[1]),vendor],
                          [("sample-2.0.dist-info/METADATA",root[1]),vendor],
                          [(root[0],root[1]+"Name: spoof\n"),vendor],
                          [(root[0],root[1]+"Version: 2.0\n"),vendor],
                          [root,("./sample-1.0.dist-info/METADATA",root[1])],
                          [root,("vendor/../sample-1.0.dist-info/METADATA",root[1])],
                          [root,("/sample-1.0.dist-info/METADATA",root[1])]):
                fixture(files)
                with self.subTest(files=[x[0] for x in files]),self.assertRaises(ValueError):wheel_meta(w)

    def test_wheel_metadata_rejects_duplicate_same_root_and_symlink(self):
        import warnings
        with tempfile.TemporaryDirectory() as d:
            w=Path(d)/"sample.whl";path="sample-1.0.dist-info/METADATA";data="Name: sample\nVersion: 1.0\n"
            with warnings.catch_warnings():
                warnings.simplefilter("ignore",UserWarning)
                with zipfile.ZipFile(w,"w") as z:z.writestr(path,data);z.writestr(path,data)
            with self.assertRaises(ValueError):wheel_meta(w)
            with zipfile.ZipFile(w,"w") as z:
                member=zipfile.ZipInfo(path);member.create_system=3;member.external_attr=0o120777<<16
                z.writestr(member,data)
            with self.assertRaises(ValueError):wheel_meta(w)

    def test_entrypoint_enforces_tls_and_backend(self):
        spec={"profile":"cuda"}
        self.assertIn("cuda",command(spec,["--hub","https://test.invalid","--backend","cuda"]))
        for bad in (["--hub","http://test.invalid"],["--hub","https://test.invalid","--back","cuda"],["--hub","https://test.invalid","--backend","cpu"],["--hub","https://test.invalid","--hub","https://other.invalid"]):
            with self.subTest(bad=bad),self.assertRaises(ValueError):command(spec,bad)
        with self.assertRaises(ValueError):command({"profile":"vllm"},["--hub","https://test.invalid"])

    def test_scan_scope_and_blockers(self):
        image="sha256:"+"b"*64;now=dt.datetime(2026,12,27,tzinfo=dt.timezone.utc)
        sbom={"source":{"type":"image","metadata":{"imageID":image}},"descriptor":{"name":"syft","version":"1.58.0"},"artifacts":[{"name":"torch","type":"python","version":"2.14.1+cu126"},{"name":"libc","type":"deb","version":"1"}]}
        cdx={"bomFormat":"CycloneDX","components":[{"name":"torch"}]}
        grype={"descriptor":{"name":"grype","version":"0.124.0"},"matches":[]}
        db={"valid":True,"built":now.isoformat()}
        runtime={"packages":{"torch":"2.14.1+cu126"}}
        def verify(s=sbom,g=grype,d=db):return check_scan(s,cdx,g,d,image,runtime,now)
        good=verify();self.assertTrue(good["engineering_scan_passed"]);self.assertFalse(good["gpu_execution_verified"])
        for severity in ("High","Critical","Unknown"):
            bad=copy.deepcopy(grype);bad["matches"]=[{"vulnerability":{"severity":severity}}]
            self.assertFalse(verify(g=bad)["engineering_scan_passed"])
        bad=copy.deepcopy(grype);bad["ignoredMatches"]=[{}]
        with self.assertRaises(ValueError):verify(g=bad)
        with self.assertRaises(ValueError):verify(d={"valid":True,"built":(now-dt.timedelta(hours=73)).isoformat()})
        bad=copy.deepcopy(sbom);bad["source"]["metadata"]["imageID"]="sha256:"+"c"*64
        with self.assertRaises(ValueError):verify(s=bad)
        bad=copy.deepcopy(sbom);bad["artifacts"][0]["version"]="0"
        with self.assertRaises(ValueError):verify(s=bad)


class BaseIdentityTests(unittest.TestCase):
    def test_docker_tag_normalization_preserves_digest_and_config(self):
        from gpu_image_lab import verify_preloaded_base
        d="sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76"
        ref="python:3.12-slim@"+d
        x={"RepoDigests":["python@"+d],"Os":"linux","Architecture":"amd64","Id":"sha256:723f5e668f1236dad0dddf33cafd94cf6761ae91d42885cc04213133fb41d6d9"}
        self.assertEqual(verify_preloaded_base(ref,x),x["Id"])
        self.assertEqual(verify_preloaded_base(ref,{**x,"RepoDigests":["docker.io/library/python@"+d]}),x["Id"])
        for bad in ({**x,"RepoDigests":["example.org/library/python@"+d]},{**x,"RepoDigests":["python@sha256:"+"a"*64]},{**x,"Id":"sha256:"+"a"*64},{**x,"Architecture":"arm64"}):
            with self.assertRaises(ValueError):verify_preloaded_base(ref,bad)


class RuntimePermissionTests(unittest.TestCase):
    def test_cuda_final_stage_probes_as_runtime_uid(self):
        from pathlib import Path
        s=(Path(__file__).resolve().parents[1]/"deploy/images/Dockerfile.cuda-worker").read_text()
        final=s.rsplit("FROM ",1)[1]
        self.assertIn("chmod -R a+rX /opt/gf-python /app",final)
        self.assertLess(final.index("chmod -R a+rX"),final.index("USER 10001:10001"))
        self.assertLess(final.index("USER 10001:10001"),final.index("/app/gpu_runtime_check.py"))

class HostedScanSpaceTests(unittest.TestCase):
    def test_hosted_cleanup_is_bounded_and_preserves_image_identity(self):
        import tempfile,json
        from pathlib import Path
        from unittest.mock import patch
        from types import SimpleNamespace
        from gpu_image_lab import _hosted_scan_cleanup
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);out=root/"evidence";out.mkdir()
            ctx=root/"gf-cuda-image.fixture"/"context";(ctx/"wheelhouse").mkdir(parents=True)
            (ctx/"wheelhouse"/"stub.whl").write_bytes(b"reviewed")
            iid="sha256:"+"a"*64
            with patch.dict("os.environ",{"GITHUB_ACTIONS":"false","RUNNER_ENVIRONMENT":"self-hosted","RUNNER_TEMP":d},clear=False):
                with self.assertRaises(ValueError):_hosted_scan_cleanup(ctx,out,["docker"],{},iid,{"Size":1})
            self.assertTrue((ctx/"wheelhouse"/"stub.whl").exists())
            calls=[]
            def fake(cmd,env,timeout):calls.append(cmd);return b'[]' if "prune" in cmd else json.dumps([{"Id":iid}]).encode()
            with patch.dict("os.environ",{"GITHUB_ACTIONS":"true","RUNNER_ENVIRONMENT":"github-hosted","RUNNER_TEMP":d},clear=False),patch("gpu_image_lab.run",side_effect=fake),patch("gpu_image_lab.shutil.disk_usage",side_effect=[SimpleNamespace(free=10),SimpleNamespace(free=20*1024**3)]):
                _hosted_scan_cleanup(ctx,out,["docker"],{},iid,{"Size":1024**3})
            self.assertFalse((ctx/"wheelhouse").exists());self.assertTrue(json.loads((out/"disk-gate.json").read_text())["passed"])
            self.assertEqual(calls[0],["docker","builder","prune","--all","--force"])

class UbuntuCudaRepairTests(unittest.TestCase):
    def test_reviewed_noble_base_and_explicit_network_scope(self):
        from gpu_image_delivery import CUDA_NOBLE_BASE, CUDA_CA_BOOTSTRAP, trusted_dockerfile
        from gpu_image_lab import verify_preloaded_base, signed_bootstrap_mode
        cfg=configuration("cuda",CUDA_NOBLE_BASE)
        self.assertTrue(signed_bootstrap_mode(cfg,True))
        for wrong,approved in ((cfg,False),(configuration("cuda",BASE),True)):
            with self.assertRaises(ValueError):signed_bootstrap_mode(wrong,approved)
        ref=CUDA_NOBLE_BASE.split("@")[1]
        good={"RepoDigests":["ubuntu@"+ref],"Os":"linux","Architecture":"amd64","Id":"sha256:6226d003cc97b3276d3822186efd8a17356b0c186e7210dd1fd8fc71d2ec1969"}
        self.assertEqual(verify_preloaded_base(CUDA_NOBLE_BASE,good),good["Id"])
        manifest={**good,"Id":ref}
        with self.assertRaises(ValueError):verify_preloaded_base(CUDA_NOBLE_BASE,manifest)
        self.assertEqual(verify_preloaded_base(CUDA_NOBLE_BASE,manifest,manifest_identity=True),ref)
        with self.assertRaises(ValueError):verify_preloaded_base(CUDA_NOBLE_BASE,{**good,"Id":"sha256:"+"b"*64},manifest_identity=True)
        with self.assertRaises(ValueError):verify_preloaded_base(CUDA_NOBLE_BASE,{**good,"Id":"sha256:"+"a"*64})
        dockerfile=trusted_dockerfile("cuda",CUDA_NOBLE_BASE).read_text()
        self.assertIn(CUDA_CA_BOOTSTRAP,dockerfile)
        self.assertIn("COPY --from=ca-bootstrap /etc/ssl/certs/ca-certificates.crt",dockerfile)
        self.assertNotIn("--allow-unauthenticated",dockerfile)
        self.assertEqual(dockerfile.count("RUN --network=default"),2)
        self.assertIn("snapshot.ubuntu.com/ubuntu/20261226T000000Z",dockerfile)
        final=dockerfile.rsplit("FROM foundation AS runtime",1)[1]
        self.assertNotIn("python3-venv",final)
        self.assertNotIn("--network=default",final)
        self.assertLess(final.index("USER 10001:10001"),final.index("/app/gpu_runtime_check.py"))
