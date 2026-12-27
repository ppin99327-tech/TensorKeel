"""Heterogeneous model configuration, exact estimator and deployment bindings."""
import copy,json,os,tempfile,unittest
from pathlib import Path
from unittest.mock import patch,Mock
from software_slices import parse_layout,group_jobs,MIB
from gateway import auth_config
from deploy.helm_values import render
from gpu_worker_entry import command

def layout():
    models={
        "model-a":{"model_manifest_sha256":"a"*64,"kv_bytes_per_token":65536,"max_context":256,"tokenizer_subpath":"tok"},
        "model-b":{"model_manifest_sha256":"b"*64,"kv_bytes_per_token":32768,"max_context":512,"tokenizer_subpath":"."}}
    slots=[{"id":"alpha-slice","tenant":"alpha","profile":"model-a","memory_mib":3072,"model_mib":1536,"kv_mib":512,"workspace_mib":512,"max_units":16,"max_jobs":2},
           {"id":"beta-slice","tenant":"beta","profile":"model-b","memory_mib":4096,"model_mib":2048,"kv_mib":1024,"workspace_mib":512,"max_units":32,"max_jobs":2}]
    return {"device_total_mib":10240,"reserve_mib":2048,"models":models,"slices":slots}

def config():
    l=layout()
    pp={}
    for alias,contract in l["models"].items():
        mount="/models/"+alias;root=mount+"/weights";sub=contract["tokenizer_subpath"]
        pp[alias]={"model":root,"tokenizer_path":root if sub=="." else root+"/"+sub,"model_mount_path":mount,"model_claim":alias+"-pvc",
                  "model_manifest_path":mount+"/manifest.json","model_manifest_sha256":contract["model_manifest_sha256"],"kv_bytes_per_token":contract["kv_bytes_per_token"],"max_context":contract["max_context"]}
    return {"admin_token_env":"ADMIN","tenants":{"alpha":{"token_env":"A_TOKEN","weight":1,"max_pending":100,"max_bytes":8*MIB,"daily_units":10000,"profiles":["model-a"],"software_slice_only":True},
          "beta":{"token_env":"B_TOKEN","weight":1,"max_pending":100,"max_bytes":8*MIB,"daily_units":10000,"profiles":["model-b"],"software_slice_only":True}},
          "workers":{"parent":{"token_env":"WORKER","node":"node","physical_id":"GPU-00000000-0000-0000-0000-000000000001","profile":"model-a","backend":"vllm","batch_size":4,"batch_bytes":1024*MIB,"software_slices":l}},
          "inference_profiles":pp,"transport_security":{"tls_secret":"gf-tls","worker_ca_secret":"gf-ca","hub_credentials_secret":"gf-creds"}}

class HeteroConfig(unittest.TestCase):
    def test_digest_profile_binding_and_budget(self):
        raw=layout();l=parse_layout(raw,"vllm")
        self.assertTrue(l.heterogeneous);self.assertEqual(l.profiles,("model-a","model-b"))
        self.assertEqual(l.model_contract("model-a").max_context,256)
        self.assertEqual(l.model_contract("model-b").max_context,512)
        rev=copy.deepcopy(raw);rev["slices"].reverse();self.assertEqual(parse_layout(rev,"vllm").digest,l.digest)
        bad=copy.deepcopy(raw);bad["slices"][0]["profile"]="missing"
        with self.assertRaises(ValueError):parse_layout(bad,"vllm")
        bad=copy.deepcopy(raw);bad["models"]["unused"]=bad["models"]["model-a"]
        with self.assertRaises(ValueError):parse_layout(bad,"vllm")
        bad=copy.deepcopy(raw);bad["slices"][1]["memory_mib"]=9000
        with self.assertRaises(ValueError):parse_layout(bad,"vllm")
        jobs=[{"id":"a","slice_id":"alpha-slice","model_profile":"model-a","slice_layout_sha256":l.digest,"payload":{"p":"a"}},{"id":"b","slice_id":"beta-slice","model_profile":"model-b","slice_layout_sha256":l.digest,"payload":{"p":"b"}}]
        seen=[]
        ds={"model-a":lambda p:(seen.append("a") or "x",128,1),"model-b":lambda p:(seen.append("b") or "y",128,1)}
        self.assertEqual(set(group_jobs(l,jobs,ds)),{"alpha-slice","beta-slice"})
        self.assertEqual(seen,["a","b"])
        with self.assertRaisesRegex(ValueError,"profile mismatch"):group_jobs(l,[dict(jobs[0],model_profile="model-b")],ds)

    def test_gateway_verifies_both_profile_contracts_before_estimators(self):
        c=config()
        env={k:"local-test-only-unique-token-"+k for k in ("ADMIN","A_TOKEN","B_TOKEN","WORKER")}
        with patch.dict(os.environ,env),patch("model_manifest.verify",return_value=True) as verified,patch("inference.VLLMBackend") as engine:
            engine.side_effect=lambda model,*a,**k:Mock(describe=Mock(return_value=(model,1,1)))
            _,_,_,estimators=auth_config(c)
            self.assertEqual(set(estimators),{"matmul","model-a","model-b"})
            self.assertEqual(verified.call_count,2)
        bad=copy.deepcopy(c);del bad["inference_profiles"]["model-b"]
        with self.assertRaisesRegex(ValueError,"missing inference profile"):auth_config(bad)
        bad=copy.deepcopy(c);bad["inference_profiles"]["model-a"]["kv_bytes_per_token"]=1
        with self.assertRaisesRegex(ValueError,"contract mismatch"):auth_config(bad)

    def test_model_mounts_do_not_shadow_hub_or_worker(self):
        def relocate(c,alias,target):
            p=c["inference_profiles"][alias];old=p["model_mount_path"]
            for key in ("model","tokenizer_path","model_manifest_path"):
                p[key]=target+p[key][len(old):]
            p["model_mount_path"]=target
        for target in ("/app","/config/models","/slice-models","/hub-credentials","/models/model-a/shadow"):
            c=config();relocate(c,"model-b",target)
            with self.subTest(target=target),self.assertRaisesRegex(ValueError,"overlap"):
                render(c,"gf-test","local/hub:dev","existing-token","local/vllm:dev")
        c=config();c["result_storage"]={"kind":"posix","claim":"existing-results","root":"/results","identity":"fixture"}
        relocate(c,"model-b","/results/model")
        with self.assertRaisesRegex(ValueError,"overlap"):
            render(c,"gf-test","local/hub:dev","existing-token","local/vllm:dev")
    def test_static_two_model_mounts_one_gpu_and_image_entry(self):
        c=config();objects=render(c,"gf-test","local/hub:dev","existing-token","local/vllm:dev")["objects"]
        pod=next(o for o in objects if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-parent")["spec"]["template"]["spec"]
        worker=pod["containers"][0];self.assertEqual(worker["resources"]["limits"]["nvidia.com/gpu"],1)
        self.assertIn("--model-profile-config",worker["args"])
        self.assertNotIn("--model",worker["args"])
        self.assertEqual(set(v["mountPath"] for v in worker["volumeMounts"] if v["mountPath"].startswith("/models/")), {"/models/model-a","/models/model-b"})
        v=next(v for v in pod["volumes"] if v["name"]=="slice-models")
        cm=next(o for o in objects if o["kind"]=="ConfigMap" and o["metadata"]["name"]==v["configMap"]["name"])
        self.assertTrue(cm["immutable"]);configs=json.loads(cm["data"]["profiles.json"])
        self.assertEqual(set(configs),{"model-a","model-b"});self.assertEqual(configs["model-b"]["model"],"/models/model-b/weights")
        args=["--hub","https://hub.invalid","--token-env","WORKER","--slice-layout","/slice-layout/layout.json","--model-profile-config","/slice-models/profiles.json"]
        cmd=command({"profile":"vllm"},args);self.assertTrue(cmd[1].endswith("worker.py"))
        self.assertIn("--backend",cmd)
        for invalid in (args+["--model","/conflict"],args[:-1]+["relative"]):
            with self.assertRaises(ValueError):command({"profile":"vllm"},invalid)
        bad=copy.deepcopy(c);bad["inference_profiles"]["model-b"]["model_manifest_sha256"]="0"*64
        with self.assertRaisesRegex(ValueError,"contract mismatch"):render(bad,"gf-test","local/hub:dev","existing-token","local/vllm:dev")
