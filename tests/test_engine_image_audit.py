import copy,json,subprocess,sys,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
from ci_engine_image_audit import MATRIX,plan,base_ref,required_bytes,check_space,validate_probe,runtime_spec,prepare_eval,verify_dist,inspect_base
from serving_image import engine_command,verify_context,run_serving

ROOT=Path(__file__).resolve().parents[1]
def fixture(name):
    p={"scope":"CPU_METADATA_ONLY_NO_ENGINE_IMPORT","python":"3.12","os":"Linux","machine":"x86_64","packages":[{"name":"pip","version":"26.3.1"}],"cuda":MATRIX[name]["cuda"],"binary_sha256":None,"notices":{},"gpu_validated":False}
    if name=="llama_cpp":p["binary_sha256"]="a"*64
    elif name=="distributed":p["packages"].append({"name":"torch","version":MATRIX[name]["release"]+"+cu126"})
    else:p["packages"] += [{"name":name,"version":MATRIX[name]["release"]},{"name":"torch","version":"2.15.0"},{"name":"transformers","version":"5.20.0"}]
    return p

class EngineAudit(unittest.TestCase):
    def test_all_public_pins_and_disk_gate(self):
        free=42378903552
        for n in MATRIX:
            p=plan(n);self.assertRegex(p["base_image"],r"@sha256:[a-f0-9]{64}$")
            self.assertGreaterEqual(p["minimum_free_bytes"],35*1024**3)
            self.assertFalse(p["image_built"]);self.assertFalse(p["commercial_approval"])
            if n in ("llama_cpp","distributed"):self.assertEqual(check_space(n,["a","b"],lambda _:free),{"a":free,"b":free})
            else:
                with self.assertRaises(ValueError):check_space(n,["a","b"],lambda _:free)
        with self.assertRaises(ValueError):check_space("distributed",["a","b"],lambda _:1)

    def test_buildkite_capacity_measured_from_verified_local_child(self):
        from ci_engine_image_audit import buildkite_disk_free, CUDA_NOBLE_BASE
        from types import SimpleNamespace
        import stat
        with patch.dict("os.environ",{},clear=True):
            with self.assertRaises(ValueError):buildkite_disk_free("/var/lib/docker")
        env={"GF_BUILDKITE_DISPOSABLE_DOCKER_DF":"1","BUILDKITE":"true",
             "GF_BUILDKITE_EXPECTED_ORG":"private-org","GF_BUILDKITE_EXPECTED_PIPELINE":"private-ci",
             "GF_BUILDKITE_EXPECTED_REPO":"https://github.com/test/private-repo.git",
             "BUILDKITE_ORGANIZATION_SLUG":"private-org","BUILDKITE_PIPELINE_SLUG":"private-ci",
             "BUILDKITE_REPO":"https://github.com/test/private-repo.git"}
        info={"RepoDigests":[CUDA_NOBLE_BASE],"Os":"linux","Architecture":"amd64",
              "Id":"sha256:6226d003cc97b3276d3822186efd8a17356b0c186e7210dd1fd8fc71d2ec1969"}
        good=["/var/lib/docker\noverlay2\n",json.dumps([info]),"Filesystem 1-blocks Used Available Capacity Mounted on\noverlay 158000000000 100000000 157900000000 1% /\n"]
        with patch.dict("os.environ",env,clear=True),patch("ci_engine_image_audit.Path.stat",return_value=SimpleNamespace(st_mode=stat.S_IFSOCK|0o600)):
            with patch("ci_engine_image_audit.subprocess.check_output",side_effect=good) as run:
                self.assertEqual(buildkite_disk_free("/var/lib/docker"),157900000000)
                cmd=run.call_args_list[-1][0][0]
                self.assertIn("--pull=never",cmd);self.assertIn("--network=none",cmd)
                self.assertIn("--cap-drop=ALL",cmd);self.assertNotIn("--privileged",cmd)
                self.assertNotIn("-v",cmd);self.assertNotIn("--mount",cmd)
            with patch("ci_engine_image_audit.subprocess.check_output",side_effect=["/other/path\noverlay2\n"]):
                with self.assertRaises(ValueError):buildkite_disk_free("/var/lib/docker")
            with patch("ci_engine_image_audit.subprocess.check_output",side_effect=good[:2]+["Filesystem 1-blocks Used Available Capacity Mounted on\n/dev/root 158000000000 100000000 157900000000 1% /\n"]):
                with self.assertRaises(ValueError):buildkite_disk_free("/var/lib/docker")

    def test_exact_base_binding(self):
        for n in MATRIX:
            m=MATRIX[n];p={"Os":"linux","Architecture":"amd64","Id":"sha256:"+(m["config"] or "a"*64),"RepoDigests":[base_ref(n)]}
            self.assertEqual(inspect_base(p,n),p["Id"])
            p["RepoDigests"]=["unrelated@example"]
            with self.assertRaises(ValueError):inspect_base(p,n)
        p={"Os":"linux","Architecture":"amd64","Id":"sha256:"+"a"*64,"RepoDigests":[base_ref("vllm")]}
        with self.assertRaises(ValueError):inspect_base(p,"vllm")
        pinned={**p,"Id":"sha256:"+MATRIX["vllm"]["manifest"]}
        with self.assertRaises(ValueError):inspect_base(pinned,"vllm")
        self.assertEqual(inspect_base(pinned,"vllm",manifest_identity=True),pinned["Id"])
        with self.assertRaises(ValueError):inspect_base(p,"vllm",manifest_identity=True)

    def test_offline_cli_all_engine_contexts_tamper(self):
        with tempfile.TemporaryDirectory() as td:
            d=Path(td)
            for n in MATRIX:
                src=d/(n+".json");src.write_text(json.dumps(fixture(n)))
                out=d/n
                r=subprocess.run([sys.executable,str(ROOT/"ci_engine_image_audit.py"),"prepare","--engine",n,"--observed",str(src),"--output",str(out)],capture_output=True,text=True)
                self.assertEqual(r.returncode,0,r.stderr)
                self.assertFalse(json.loads(r.stdout)["image_built"])
                check=verify_dist if n=="distributed" else verify_context
                result=check(out);self.assertEqual(result.get("base_image",result.get("runtime",{}).get("base_image")),base_ref(n))
                (out/"Dockerfile").write_text("tampered")
                with self.assertRaises(ValueError):check(out)

    def test_probe_rejects_bad_engine_cuda_and_duplicate(self):
        for name in MATRIX:
            s=fixture(name)
            validate_probe(name,s)
            for field,value in (("cuda","12.1"),("gpu_validated",True),("machine","arm64")):
                t={**s,field:value}
                with self.assertRaises(ValueError):validate_probe(name,t)
            bad=copy.deepcopy(s);bad["packages"].append(dict(bad["packages"][0]))
            with self.assertRaises(ValueError):validate_probe(name,bad)
        bad=fixture("vllm");bad["packages"][1]["version"]="0.99.0"
        with self.assertRaises(ValueError):validate_probe("vllm",bad)

    def test_explicit_review_flag_branch_and_evaluation_start_refusal(self):
        artifact={"model":"/model","tokenizer":"/tok"}
        s=runtime_spec("vllm",fixture("vllm"));cmd=engine_command(s,artifact,"m",4096)
        self.assertNotIn("--swap-space",cmd);self.assertIn("--no-enable-prefix-caching",cmd);self.assertIn("--no-enable-extensible-kv-cache",cmd);self.assertIn("--offload-group-size",cmd)
        old={**s,"packages":{**s["packages"],"vllm":"0.12.0"}}
        self.assertIn("--swap-space",engine_command(old,artifact,"m",4096))
        l=runtime_spec("llama_cpp",fixture("llama_cpp"));cmd=engine_command(l,artifact,"m",4096);self.assertIn("--cache-ram",cmd);self.assertIn("--no-cache-idle-slots",cmd)
        from types import SimpleNamespace
        with patch("serving_image.read_json",return_value=s):
            with self.assertRaisesRegex(ValueError,"evaluation image cannot launch"):run_serving(SimpleNamespace(engine="vllm"))
if __name__=="__main__":unittest.main()
