"""Local CPU filesystem/CLI tests: synthetic safetensors, no model or GPU."""
import concurrent.futures,datetime,hashlib,json,os,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from model_install import ModelStore
from model_manifest import verify
ROOT=Path(__file__).resolve().parents[1]
LICENSE=b"Synthetic fixture license text for operator review only; not a real model."
def safetensors(path,tensors=None,data=b"\0\0\0\0"):
    header=json.dumps(tensors or {"weight":{"dtype":"F32","shape":[1],"data_offsets":[0,4]}}).encode()
    path.write_bytes(struct.pack("<Q",len(header))+header+data)
def fixture(stage,profile="fixture-llm"):
    m=stage/"model";m.mkdir(parents=True)
    (m/"config.json").write_text(json.dumps({"model_type":"llama","architectures":["LlamaForCausalLM"],"max_position_embeddings":4096}))
    (m/"tokenizer.json").write_text(json.dumps({"model":{"type":"BPE","vocab":{"synthetic":0},"merges":[]}}))
    (m/"tokenizer_config.json").write_text("{}")
    (m/"LICENSE").write_bytes(LICENSE)
    safetensors(m/"model.safetensors")
    review={"schema":"gpu-fabric-model-review-v1","source":{"uri":"https://huggingface.co/fixture/model","revision":"a"*40},
            "license":{"spdx":"Apache-2.0","file":"LICENSE","sha256":hashlib.sha256(LICENSE).hexdigest(),"reviewed_by":"fixture-reviewer","reviewed_at":datetime.date.today().isoformat(),"reference":"fixture-only no actual rights claim"},
            "runtime":{"profile":profile,"kv_bytes_per_token":1024,"max_context":4096,"tokenizer_subpath":"."}}
    (stage/"review.json").write_text(json.dumps(review));return m,review
class ModelInstall(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name);self.staging=self.root/"staging";self.installed=self.root/"installed";self.staging.mkdir();self.installed.mkdir()
        self.stage=self.staging/"stage-a";self.model,self.review=fixture(self.stage)
        self.store=ModelStore(self.staging,self.installed);self.spec={"stage_id":"stage-a"}
    def tearDown(self):
        # The published artifacts are read-only, so restore mode solely for local fixture cleanup.
        for base,dirs,files in os.walk(self.root):
            os.chmod(base,0o700)
        self.tmp.cleanup()
    def plan_install(self):
        plan=self.store.plan(self.spec);return plan,self.store.install(self.spec,plan["plan_sha256"])
    def test_cli_plan_install_list_verify_worker_contract(self):
        def cli(*args):
            p=subprocess.run([sys.executable,str(ROOT/"model_install.py"),"--staging-root",str(self.staging),"--store-root",str(self.installed),*args],capture_output=True,text=True)
            self.assertEqual(p.returncode,0,p.stdout+p.stderr);return json.loads(p.stdout)
        self.assertEqual(cli("list-staged"),["stage-a"])
        plan=cli("plan","--stage-id","stage-a")
        self.assertEqual(cli("list"),[])
        installed=cli("install","--stage-id","stage-a","--expected-plan-sha256",plan["plan_sha256"])
        self.assertTrue(installed["installed"]);self.assertFalse(installed["idempotent"])
        artifact=installed["artifact_id"];profile=installed["inference_profile"]
        self.assertTrue(verify(profile["model"],profile["model_manifest_path"],profile["model_manifest_sha256"]))
        self.assertEqual(installed["slice_contract"]["tokenizer_subpath"],".")
        self.assertEqual(installed["slice_contract"]["model_manifest_sha256"],profile["model_manifest_sha256"])
        self.assertFalse(installed["hardware_validated"]);self.assertFalse(installed["commercial_authorization"])
        self.assertEqual(cli("list")[0]["artifact_id"],artifact)
        self.assertTrue(cli("verify","--artifact-id",artifact)["verified"])
        self.assertTrue(cli("install","--stage-id","stage-a","--expected-plan-sha256",plan["plan_sha256"])["idempotent"])
    def test_concurrent_install_is_one_publication(self):
        plan=self.store.plan(self.spec)
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as p:
            results=list(p.map(lambda _:self.store.install(self.spec,plan["plan_sha256"]),range(2)))
        self.assertEqual({r["artifact_id"] for r in results},{plan["artifact_id"]})
        self.assertEqual(sorted(r["idempotent"] for r in results),[False,True])
        self.assertEqual(len(self.store.list_models()),1)
        self.assertTrue(all(r["verified"] for r in results))
    def test_prepare_cli_imports_pinned_download_tree_without_cache(self):
        import shutil
        download=self.root/"download";shutil.copytree(self.model,download)
        (download/".cache").mkdir();(download/".cache"/"do_not_copy").write_text("opaque cache")
        review=self.root/"review.json";review.write_text(json.dumps(self.review))
        cmd=[sys.executable,str(ROOT/"model_install.py"),"--staging-root",str(self.staging),"--store-root",str(self.installed),"prepare","--stage-id","prepared","--download-root",str(download),"--review-file",str(review)]
        p=subprocess.run(cmd,capture_output=True,text=True);self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        r=json.loads(p.stdout);self.assertTrue(r["prepared"]);self.assertFalse(r["installed"])
        self.assertFalse((self.staging/"prepared/model/.cache").exists())
        self.assertEqual(self.store.plan({"stage_id":"prepared"})["plan_sha256"],r["plan_sha256"])
        self.assertEqual(subprocess.run(cmd,capture_output=True).returncode,2)
        (download/"bad.py").write_text("do not execute")
        self.assertEqual(subprocess.run([x if x!="prepared" else "bad" for x in cmd],capture_output=True).returncode,2)
        self.assertFalse((self.staging/"bad").exists())
    def test_changed_bytes_between_plan_install_never_publish(self):
        plan=self.store.plan(self.spec)
        safetensors(self.model/"model.safetensors",data=b"\1\2\3\4")
        with self.assertRaisesRegex(ValueError,"changed"):self.store.install(self.spec,plan["plan_sha256"])
        self.assertEqual(self.store.list_models(),[])
        self.assertFalse(any(p.name.startswith(".install-") for p in self.installed.iterdir()))
    def test_path_symlink_hardlink_pickle_and_code(self):
        for bad in ({"stage_id":"../stage-a"},{"stage_id":"/tmp"},{"stage_id":"stage-a","path":"/tmp"}):
            with self.assertRaises((ValueError,OSError)):self.store.plan(bad)
        self.assertRaises((ValueError,OSError),self.store.verify_model,"../stage-a")
        for name in ("pytorch_model.bin","modeling_custom.py","install.sh","unknown.txt"):
            p=self.model/name;p.write_text("data")
            with self.subTest(name=name),self.assertRaises(ValueError):self.store.plan(self.spec)
            p.unlink()
        symlink=self.model/"model-00001-of-00002.safetensors";symlink.symlink_to(self.model/"model.safetensors")
        with self.assertRaises((ValueError,OSError)):self.store.plan(self.spec)
        symlink.unlink();os.link(self.model/"model.safetensors",symlink)
        with self.assertRaises(ValueError):self.store.plan(self.spec)
        symlink.unlink()
        stage_link=self.staging/"link";stage_link.symlink_to(self.stage,target_is_directory=True)
        with self.assertRaises((ValueError,OSError)):self.store.plan({"stage_id":"link"})
        pathlink=self.root/"linked-root";pathlink.symlink_to(self.staging,target_is_directory=True)
        with self.assertRaises((ValueError,OSError)):ModelStore(pathlink,self.installed)
    def test_invalid_tensor_tokenizer_license_and_config(self):
        path=self.model/"model.safetensors"
        safetensors(path,{"weight":{"dtype":"F32","shape":[1],"data_offsets":[0,2]}})
        with self.assertRaises(ValueError):self.store.plan(self.spec)
        safetensors(path)
        tok=self.model/"tokenizer.json";before=tok.read_text();tok.write_text("{}")
        with self.assertRaisesRegex(ValueError,"tokenizer"):self.store.plan(self.spec)
        tok.write_text(before)
        cfg=self.model/"config.json";before=cfg.read_text();bad=json.loads(before);bad["auto_map"]={"AutoModel":"custom.Model"};cfg.write_text(json.dumps(bad))
        with self.assertRaisesRegex(ValueError,"custom"):self.store.plan(self.spec)
        cfg.write_text(before);(self.model/"LICENSE").write_text("changed license text")
        with self.assertRaises(ValueError):self.store.plan(self.spec)
        (self.model/"LICENSE").write_bytes(LICENSE)
        bad=dict(self.review);bad["source"]={"uri":"https://huggingface.co/fixture/model","revision":"main"};(self.stage/"review.json").write_text(json.dumps(bad))
        with self.assertRaisesRegex(ValueError,"immutable revision"):self.store.plan(self.spec)
    def test_multiple_shards_index_and_tokenizer_subdirectory(self):
        original=self.model/"model.safetensors";original.unlink()
        first="model-00001-of-00002.safetensors";second="model-00002-of-00002.safetensors"
        safetensors(self.model/first,{"a":{"dtype":"F32","shape":[1],"data_offsets":[0,4]}})
        safetensors(self.model/second,{"b":{"dtype":"F32","shape":[1],"data_offsets":[0,4]}})
        idx=self.model/"model.safetensors.index.json";idx.write_text(json.dumps({"metadata":{"total_size":8},"weight_map":{"a":first,"b":second}}))
        (self.model/"tok").mkdir();(self.model/"tokenizer.json").rename(self.model/"tok/tokenizer.json");(self.model/"tokenizer_config.json").rename(self.model/"tok/tokenizer_config.json")
        self.review["runtime"]["tokenizer_subpath"]="tok";(self.stage/"review.json").write_text(json.dumps(self.review))
        plan=self.store.plan(self.spec);self.assertEqual(plan["tensor_count"],2)
        idx.write_text(json.dumps({"weight_map":{"a":second,"b":first}}))
        with self.assertRaisesRegex(ValueError,"index"):self.store.plan(self.spec)
    def test_verify_detects_tampering_and_writable_artifact(self):
        plan,installed=self.plan_install();a=installed["artifact_id"];m=Path(installed["inference_profile"]["model"])
        target=m/"model.safetensors"
        self.assertFalse(target.stat().st_mode&0o222)
        target.chmod(0o644)
        with self.assertRaisesRegex(ValueError,"writable"):self.store.verify_model(a)
        safetensors(target,data=b"\1\2\3\4");target.chmod(0o444)
        with self.assertRaisesRegex(ValueError,"bytes differ"):self.store.verify_model(a)
if __name__=="__main__":unittest.main()
