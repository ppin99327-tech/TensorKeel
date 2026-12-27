import copy
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from serving_lifecycle import (SCHEMA, LABEL, WORKER, REVISION, sha, validate_spec,
    render_service, active_slots, new_state, change_state, scale_state, rollback_state,
    plan_service, service_status, apply_service)


def fixture(n=4,count=2):
    manifest="a"*64;review="b"*64
    return {"schema":SCHEMA,"name":"model-service","namespace":"serving","context":"lab-kind","profile":"chat-model",
            "engine":"vllm","replicas":count,"min_available":min(1,count),
            "image":"registry.example/engine@sha256:"+"c"*64,"image_review_sha256":"d"*64,
            "artifact":{"id":sha({"manifest_sha256":manifest,"review_sha256":review}),"manifest_sha256":manifest,
                        "review_sha256":review,"claim":"model-ro","tokenizer_subpath":".","kv_bytes_per_token":1024,"max_context":4096},
            "pool":{"name":"dedicated","review_sha256":"e"*64},
            "router":{"namespace":"router","pod_label_key":"app","pod_label_value":"gf-hub"},
            "slots":[{"replica":f"r{i:03}","node":f"node{i//2:03}","tls_secret":f"tls-{i}",
                      "api_token_secret":f"token-{i}","api_token_key":"token"} for i in range(n)]}


class ServingTests(unittest.TestCase):
    def test_render_128_independent_replicas_private_network(self):
        s=fixture(128,128);m=render_service(s)["items"]
        self.assertEqual(len(m),257)
        deployments=[x for x in m if x["kind"]=="Deployment"];services=[x for x in m if x["kind"]=="Service"]
        self.assertEqual(len(deployments),128);self.assertEqual(len(services),128)
        for d in deployments:
            self.assertEqual(d["spec"]["replicas"],1)
            self.assertEqual(d["spec"]["strategy"],{"type":"Recreate"})
            pod=d["spec"]["template"]["spec"];c=pod["containers"][0]
            self.assertFalse(pod["automountServiceAccountToken"])
            self.assertEqual(c["resources"]["limits"]["nvidia.com/gpu"],"1")
            self.assertEqual(c["resources"]["requests"]["nvidia.com/gpu"],"1")
            self.assertEqual(pod["nodeSelector"]["gpu-fabric.io/serving-pool"],"dedicated")
            self.assertEqual(pod["nodeSelector"]["nvidia.com/mig.strategy"],"none")
            self.assertTrue(pod["volumes"][0]["persistentVolumeClaim"]["readOnly"])
            self.assertTrue(pod["initContainers"][0]["volumeMounts"][0]["readOnly"])
            self.assertEqual(c["startupProbe"]["httpGet"]["scheme"],"HTTPS")
            self.assertNotIn("--trust-remote-code",c["args"])
            self.assertNotIn("hostNetwork",pod)
        self.assertTrue(all(x["spec"]["type"]=="ClusterIP" for x in services))
        policy=m[-1];self.assertEqual(policy["spec"]["egress"],[])
        self.assertEqual(policy["spec"]["ingress"][0]["from"][0]["namespaceSelector"]["matchLabels"],{"kubernetes.io/metadata.name":"router"})
        # Spread first two across distinct nodes, stable activation as scale grows.
        low=fixture(4,2);self.assertEqual(active_slots(low),{"r000","r002"})
        add=copy.deepcopy(low);add["replicas"]=3
        self.assertTrue(active_slots(low)<active_slots(add))

    def test_history_scale_rollback_and_runtime_rolling_waves(self):
        s=fixture();state=new_state(s);changed=scale_state(state,0,0)
        self.assertEqual(state["generation"],1);self.assertEqual(changed["generation"],2)
        self.assertEqual(active_slots(changed["history"][-1]["spec"]),set())
        restored=rollback_state(changed,1);self.assertEqual(restored["generation"],3)
        self.assertEqual(restored["history"][-1]["spec"],validate_spec(s))
        newer=copy.deepcopy(s);newer["image"]="registry.example/engine@sha256:"+"f"*64
        newer["image_review_sha256"]="1"*64
        revised=change_state(restored,newer);p=plan_service(revised["history"][-1]["spec"],s)
        self.assertEqual(sum(x["requires_router_drain"] for x in p["actions"]),2)
        self.assertTrue(all(not x["router_activation_authorized"] for x in p["actions"]))
        self.assertEqual(p["plan_sha256"],sha({k:v for k,v in p.items() if k!="plan_sha256"}))
        tamper=copy.deepcopy(revised);tamper["history"][0]["spec"]["replicas"]=1
        with self.assertRaises(ValueError):scale_state(tamper,1)
        old=copy.deepcopy(s);old["slots"][0]["node"]="unknown"
        with self.assertRaises(ValueError):change_state(state,old)

    def test_reject_unreviewed_image_paths_tokens(self):
        for mutate in (lambda s:s.update(image="engine:latest"),lambda s:s["artifact"].update(tokenizer_subpath="../secret"),
                       lambda s:s["artifact"].update(id="0"*64),lambda s:s.update(namespace="default"),
                       lambda s:s["slots"][1].update(tls_secret=s["slots"][0]["tls_secret"]),
                       lambda s:s["slots"][0].update(command=["sh","-c","evil"]),
                       lambda s:s.update(engine="custom")):
            s=fixture();mutate(s)
            with self.assertRaises(ValueError):validate_spec(s)

    def test_stale_observed_generation_and_private_service_status(self):
        s=fixture();items=render_service(s)["items"]
        deployments=[copy.deepcopy(x) for x in items if x["kind"]=="Deployment"]
        services=[x for x in items if x["kind"]=="Service"]
        for d in deployments:
            n=d["spec"]["replicas"];d["metadata"]["generation"]=3
            d["status"]={"observedGeneration":3,"replicas":n,"readyReplicas":n,"availableReplicas":n}
        r=service_status(s,deployments,services)
        self.assertTrue(r["desired_state_observed"]);self.assertEqual(r["kubernetes_ready_replicas"],2)
        self.assertFalse(r["acceptance_confirmed"])
        self.assertTrue(all(not p["router_activation_authorized"] for p in r["replicas"]))
        deployments[0]["status"]["observedGeneration"]=2
        self.assertFalse(service_status(s,deployments,services)["desired_state_observed"])
        deployments[0]["status"]["observedGeneration"]=3
        services[0]["spec"]["type"]="LoadBalancer"
        self.assertFalse(service_status(s,deployments,services)["desired_state_observed"])

    def test_apply_fake_transport_dryrun_and_real_wave_guard(self):
        s=fixture();p=plan_service(s);calls=[]
        def transport(cmd,payload):
            calls.append((cmd,payload))
            if "node" in cmd:
                node=cmd[cmd.index("node")+1]
                return {"metadata":{"labels":{"kubernetes.io/hostname":node,"gpu-fabric.io/serving-pool":"dedicated",
                                              "nvidia.com/gpu.sharing-strategy":"none","nvidia.com/mig.strategy":"none"}},
                        "status":{"allocatable":{"nvidia.com/gpu":"8"},"conditions":[{"type":"Ready","status":"True"}]}}
            if "pods" in cmd:return {"items":[]}
            return {}
        kw=dict(context=s["context"],namespace=s["namespace"],confirm_plan_sha256=p["plan_sha256"],
                confirm_pool_review_sha256=s["pool"]["review_sha256"],runner=transport)
        r=apply_service(p,**kw)
        self.assertFalse(r["cluster_changed"]);self.assertEqual(r["mode"],"server_dry_run")
        apply_calls=[(cmd,obj) for cmd,obj in calls if "apply" in cmd]
        self.assertEqual(len(apply_calls),1);self.assertIn("--dry-run=server",apply_calls[0][0])
        self.assertEqual(apply_calls[0][1]["items"][0]["kind"],"NetworkPolicy")
        with self.assertRaises(ValueError):apply_service(p,execute=True,**kw)
        with self.assertRaises(ValueError):apply_service(p,**{**kw,"context":"wrong"})
        q=copy.deepcopy(s);q["replicas"]=1
        changed=plan_service(q,s);k2={**kw,"confirm_plan_sha256":changed["plan_sha256"]}
        with self.assertRaises(ValueError):apply_service(changed,execute=True,wave_replica="r002",**k2)
        # Even with drain acknowledgement, a real wave cannot violate min_available.
        with self.assertRaises(ValueError):apply_service(changed,execute=True,wave_replica="r002",confirm_router_drained_plan_sha256=changed["plan_sha256"],**k2)
        def overlap(cmd,payload):
            if "pods" in cmd:return {"items":[{"metadata":{"labels":{"app":"gf-worker"}},"status":{"phase":"Running"}}]}
            return transport(cmd,payload)
        with self.assertRaises(ValueError):apply_service(p,**{**kw,"runner":overlap})

    def test_reviewed_multi_engine_contract_static_ips_and_token_mount(self):
        for engine,fmt in (("vllm","safetensors"),("sglang","safetensors"),("llama_cpp","gguf")):
            s=fixture(2,1);s["engine"]=engine;s["runtime_contract"]="gf-serving-image-v1";s["artifact"]["format"]=fmt
            s["slots"][0]["cluster_ip"]="10.96.1.20";s["slots"][1]["cluster_ip"]="fd00::21"
            m=render_service(s)["items"];dep=m[0];svc=m[1]
            self.assertEqual(svc["spec"]["clusterIP"],"10.96.1.20")
            self.assertEqual(m[3]["spec"]["clusterIP"],"fd00::21")
            self.assertEqual(m[3]["spec"]["ipFamilies"],["IPv6"])
            self.assertEqual(svc["spec"]["ipFamilyPolicy"],"SingleStack")
            pod=dep["spec"]["template"]["spec"];c=pod["containers"][0];init=pod["initContainers"][0]
            self.assertEqual(c["command"],["python3","/app/serving_image.py"])
            self.assertEqual(c["args"][:3],["run","--engine",engine])
            self.assertEqual(init["args"][:3],["verify-artifact","--engine",engine])
            self.assertEqual(c["args"][1:],init["args"][1:])
            self.assertTrue(all(e["name"]!="VLLM_API_KEY" for e in c["env"]))
            tok=next(x for x in pod["volumes"] if x["name"]=="engine-token")
            self.assertEqual(tok["secret"]["items"],[{"key":"token","path":"token"}])
            self.assertTrue(next(x for x in c["volumeMounts"] if x["name"]=="engine-token")["readOnly"])
            plan=plan_service(s)
            self.assertEqual({x["cluster_ip"] for x in plan["actions"]},{"10.96.1.20","fd00::21"})
            bad=copy.deepcopy(s);bad["artifact"]["format"]="gguf" if fmt=="safetensors" else "safetensors"
            with self.assertRaises(ValueError):validate_spec(bad)
            if engine=="llama_cpp":
                bad=copy.deepcopy(s);bad["artifact"]["tokenizer_subpath"]="other"
                with self.assertRaises(ValueError):validate_spec(bad)
        s=fixture(2,1);s["engine"]="sglang"
        with self.assertRaises(ValueError):validate_spec(s)

    def test_clusterip_invalid_duplicate_and_immutable_observation(self):
        for ip in ("127.0.0.1","169.254.1.1","8.8.8.8","::1","fe80::123","fd00:0:0::1","10.0.0.1/24"):
            s=fixture(2,1);s["slots"][0]["cluster_ip"]=ip
            with self.assertRaises(ValueError):validate_spec(s)
        s=fixture(2,1);s["slots"][0]["cluster_ip"]="10.96.0.5";s["slots"][1]["cluster_ip"]="10.96.0.5"
        with self.assertRaises(ValueError):validate_spec(s)
        s["slots"][1]["cluster_ip"]="10.96.0.6";old=new_state(s)
        changed=copy.deepcopy(s);changed["slots"][0]["cluster_ip"]="10.96.0.7"
        with self.assertRaises(ValueError):change_state(old,changed)
        items=render_service(s)["items"];ds=[x for x in items if x["kind"]=="Deployment"];sv=[x for x in items if x["kind"]=="Service"]
        for d in ds:
            n=d["spec"]["replicas"];d["metadata"]["generation"]=1
            d["status"]={"observedGeneration":1,"replicas":n,"readyReplicas":n,"availableReplicas":n}
        self.assertTrue(service_status(s,ds,sv)["desired_state_observed"])
        sv[0]["spec"]["clusterIP"]="10.96.0.99"
        self.assertFalse(service_status(s,ds,sv)["desired_state_observed"])
        sv[0]["spec"]["clusterIP"]="10.96.0.5";sv[0]["spec"]["clusterIPs"]=["10.96.0.5","fd00::5"]
        self.assertFalse(service_status(s,ds,sv)["desired_state_observed"])

    def test_actual_fixed_model_verifier_fixture(self):
        from serving_lifecycle import VERIFY_CODE
        from model_manifest import create
        with tempfile.TemporaryDirectory() as td:
            p=Path(td);model=p/"model";model.mkdir();weights=model/"model.safetensors";weights.write_bytes(b"synthetic fixture")
            manifest=p/"manifest.json";digest=create(model,manifest)
            cmd=[sys.executable,"-I","-c",VERIFY_CODE,str(model),str(manifest),digest]
            self.assertEqual(subprocess.run(cmd,capture_output=True).returncode,0)
            weights.write_bytes(b"changed contents")
            self.assertNotEqual(subprocess.run(cmd,capture_output=True).returncode,0)

    def test_cli_plan_scale_status(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);s=root/"spec.json";state=root/"state.json";s.write_text(json.dumps(fixture()))
            def run(*a):
                return json.loads(subprocess.check_output([sys.executable,"serving_lifecycle.py",*map(str,a)],text=True))
            p=run("plan",s);self.assertEqual(p["desired_replicas"],2)
            state.write_text(json.dumps(run("init",s)))
            scaled=run("scale",state,0,"--min-available",0);self.assertEqual(scaled["generation"],2)
            self.assertEqual(scaled["history"][-1]["spec"]["replicas"],0)


if __name__=="__main__":unittest.main()
