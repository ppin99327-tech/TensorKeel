"""Launch workflow CPU fixtures: filesystem, durable journals, no live GPU/K8s."""
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import serving_lifecycle as lc
from serving_launch import LaunchJournal,LaunchWorkflow,make_launch_plan,KubernetesLaunchAdapter
from model_install import ModelStore
from model_distribution import ArtifactRepository
from test_model_distribution import fixture
from test_serving_lifecycle import fixture as lifecycle_fixture

ROOT=Path(__file__).resolve().parents[1]
CONTROLLER="launch-controller"
OWNER={"deployment_uid":"owned-deployment","service_uid":"owned-service"}

class Gate:
    def __init__(self,plan):
        self.g={"state":"inactive","revision":0,"fence":0,"inflight":0,"uncertain":0,"identity_sha256":plan["identity_sha256"],"controller_id":CONTROLLER,"last_action_id":None,"plan_sha256":None,"apply_intent":None}
        self.calls=[];self.raise_activation=False;self.lose_response=False
    def status(self,rid):return dict(self.g)
    def __call__(self,a):
        self.calls.append(a["verb"])
        if a["verb"]=="activate" and self.raise_activation:raise OSError("before commit")
        assert a["expected_revision"]==self.g["revision"] and a["fence"]>self.g["fence"] and not self.g["apply_intent"]
        self.g.update(revision=self.g["revision"]+1,fence=a["fence"],last_action_id=a["action_id"],plan_sha256=a["plan_sha256"],state="active" if a["verb"]=="activate" else "inactive")
        if a["verb"]=="activate" and self.lose_response:raise OSError("after commit")
        return {"action_id":a["action_id"],"fence":a["fence"],"outcome":"confirmed","receipt":dict(self.g)}

class Adapter:
    def __init__(self,gate):
        self.gate=gate;self.state="absent";self.calls=[];self.fail_start=False;self.ambiguous=False;self.owner=OWNER.copy()
    def observe(self,p,stopping=False):
        lp=p["rollback_plan"] if stopping else p["lifecycle_plan"]
        out={"replica":p["replica"],"identity_sha256":p["identity_sha256"],"plan_sha256":lp["plan_sha256"],"observed_at":time.time(),"state":self.state}
        if self.state!="absent":out.update(self.owner)
        if self.state=="ready":out.update(kubernetes_ready=True,private_service=True,model_identity_verified=True)
        if self.state=="stopped":out.update(observed_stopped=True)
        return out
    def apply(self,p,a,stopping=False):
        self.calls.append("stop" if stopping else "start")
        g=self.gate.g
        assert a["expected_revision"]==g["revision"] and a["fence"]>g["fence"] and g["state"]=="inactive"
        g.update(state="applying",fence=a["fence"],revision=g["revision"]+1,apply_intent={"action_id":a["action_id"]},last_action_id=a["action_id"],plan_sha256=a["plan_sha256"])
        self.state="stopped" if stopping else ("failed" if self.fail_start else "ready")
        if self.ambiguous:raise OSError("ambiguous external commit")
        g.update(state="inactive",revision=g["revision"]+1,apply_intent=None)
        return {"confirmed":True,"owner":self.owner.copy()}

class LaunchTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.root=Path(self.temp.name)
        self.stage=self.root/"stage";self.source=self.root/"source";self.repo=self.root/"repo";self.jroot=self.root/"journal"
        for p in (self.stage,self.source,self.repo,self.jroot):p.mkdir(mode=0o700)
        fixture(self.stage/"a","a")
        store=ModelStore(self.stage,self.source);q={"stage_id":"a"};plan=store.plan(q)
        self.record=store.install(q,plan["plan_sha256"])
        self.template=lifecycle_fixture(2,1);self.template["profile"]=self.record["profile"]
        ar=self.template["artifact"];ar.update(id=self.record["artifact_id"],manifest_sha256=self.record["manifest_sha256"],review_sha256=self.record["review_sha256"])
        ar.update({k:self.record["slice_contract"][k] for k in ("kv_bytes_per_token","max_context","tokenizer_subpath")})
        self.template["slots"][0]["cluster_ip"]="10.20.0.8"
        self.template["slots"][1]["cluster_ip"]="10.20.0.9"
        slot=next(x for x in self.template["slots"] if x["replica"] in lc.active_slots(self.template))
        name=lc.deployment_name(self.template,slot);origin=f"https://{name}.{self.template['namespace']}.svc:8443"
        self.endpoint={"engine":"vllm","endpoint":origin,"model":self.record["profile"],"upstream_model":self.record["profile"],"max_inflight":2,"max_context":4096,"capabilities":["chat"],"connect_ip":"10.20.0.8","ca_file":"/operator/ca.pem","token_env":"FIXTURE_TOKEN"}
        self.plan=make_launch_plan(self.record,self.template,self.endpoint,CONTROLLER,allow_rollback=True)
        self.gate=Gate(self.plan);self.adapter=Adapter(self.gate);self.journal=LaunchJournal(self.jroot)
        self.flow=LaunchWorkflow(self.journal,self.source,self.repo,self.adapter,self.gate,self.gate.status)
        self.k={"confirm_launch_sha256":self.plan["launch_sha256"],"endpoint":self.endpoint,"template":self.template,"controller_id":CONTROLLER}
    def tearDown(self):
        for base,dirs,files in os.walk(self.root):os.chmod(base,0o700)
        self.temp.cleanup()
    def step(self):return self.flow.advance(self.plan,**self.k)
    def until(self,phase,limit=30):
        for _ in range(limit):
            state=self.step()
            if state["phase"]==phase:return state
        self.fail(f"did not reach {phase}: {state['phase']}")
    def test_publish_start_activate_and_idempotent_resume(self):
        out=self.until("active")
        self.assertEqual(self.adapter.calls,["start"]);self.assertEqual(self.gate.calls,["deny","activate"])
        self.assertTrue(ArtifactRepository(self.repo).verify(self.record["artifact_id"])["verified"])
        resumed=LaunchWorkflow(LaunchJournal(self.jroot),self.source,self.repo,self.adapter,self.gate,self.gate.status)
        self.assertEqual(resumed.advance(self.plan,**self.k),out)
        self.assertEqual(self.adapter.calls,["start"])
    def test_failed_start_rolls_back_single_verified_owner(self):
        self.adapter.fail_start=True
        out=self.until("rolled_back")
        self.assertEqual(self.adapter.calls,["start","stop"]);self.assertEqual(self.gate.calls,["deny","deny","stop"])
        self.assertEqual(out["details"]["owner"],OWNER)
    def test_ambiguous_apply_holds_and_never_reissues(self):
        self.adapter.ambiguous=True;self.until("apply_intent");g=self.gate.g
        # Ready appearance alone cannot reconcile the durable applying hold.
        self.assertEqual(self.adapter.state,"ready");self.assertEqual(g["state"],"applying")
        self.assertEqual(self.step()["phase"],"apply_intent")
        self.assertEqual(self.step()["phase"],"apply_intent")
        self.assertEqual(self.adapter.calls,["start"]);self.assertNotIn("activate",self.gate.calls)
        # Simulate separately verified operator reconciliation in the actual
        # ledger; launch observes exact fence and ready witness and resumes.
        g.update(state="inactive",revision=g["revision"]+1,apply_intent=None)
        self.until("active");self.assertEqual(self.adapter.calls,["start"])
    def test_live_or_ambiguous_work_prevents_automatic_stop(self):
        self.adapter.fail_start=True;self.until("applied");self.gate.g["uncertain"]=1
        self.assertEqual(self.step()["phase"],"uncertain")
        self.assertEqual(self.adapter.calls,["start"])
    def test_rollback_rejects_changed_deployment_uid(self):
        self.adapter.fail_start=True;self.until("applied");self.adapter.owner["deployment_uid"]="foreign"
        self.assertEqual(self.step()["phase"],"uncertain");self.assertEqual(self.adapter.calls,["start"])
    def test_activation_commit_response_lost_reconciles_exact_action(self):
        self.gate.lose_response=True;self.until("active")
        self.assertEqual(self.gate.calls.count("activate"),1)
    def test_activation_unconfirmed_never_reports_active(self):
        self.gate.raise_activation=True;self.until("uncertain")
        self.assertEqual(self.gate.calls.count("activate"),1)
        self.assertEqual(self.gate.g["state"],"inactive")
    def test_conflicting_fence_denies_apply(self):
        self.until("denied");self.gate.g["fence"]+=1;self.gate.g["revision"]+=1
        self.assertEqual(self.step()["phase"],"uncertain");self.assertEqual(self.adapter.calls,[])
    def test_existing_resources_and_wrong_approval_fail_closed(self):
        with self.assertRaisesRegex(ValueError,"digest"):self.flow.advance(self.plan,**{**self.k,"confirm_launch_sha256":"f"*64})
        changed=copy.deepcopy(self.endpoint);changed["connect_ip"]="10.20.0.9"
        with self.assertRaisesRegex(ValueError,"ClusterIP"):self.flow.advance(self.plan,**{**self.k,"endpoint":changed})
        self.adapter.state="ready";self.until("failed")
        self.assertFalse(self.adapter.calls)
    def test_operator_readonly_cli_plan_and_status(self):
        cfg={"schema":"gf-serving-launch-config-v1","journal_root":str(self.jroot),"artifact_source_root":str(self.source),"repository_root":str(self.repo),"template":self.template,
             "serving_plane":{"router":{"replicas":{self.plan["replica"]:self.endpoint}},"managed_replicas":{self.plan["replica"]:{"controller_id":CONTROLLER,"identity_sha256":self.plan["identity_sha256"]}}},
             "tenant_ids":["tenant"],"pg_dsn_env":"NO_TEST_DATABASE","allow_rollback":True}
        cfgpath=self.root/"config.json";cfgpath.write_text(json.dumps(cfg))
        cmd=[sys.executable,str(ROOT/"serving_launch.py"),"--config",str(cfgpath)]
        self.assertEqual(json.loads(subprocess.check_output(cmd+["plan"])),self.plan)
        self.assertIsNone(json.loads(subprocess.check_output(cmd+["status"])))
        path=self.root/"plan.json";path.write_text(json.dumps(self.plan))
        r=subprocess.run(cmd+["run",str(path),"--confirm-launch-sha256",self.plan["launch_sha256"]],capture_output=True)
        self.assertEqual(r.returncode,2);self.assertIsNone(self.journal.read(self.plan["launch_id"]))
    def test_adapter_exact_observation_ownership_service_endpoint(self):
        p=self.plan;lp=p["lifecycle_plan"];s=lp["spec"];rid=p["replica"]
        name=next(a["deployment"] for a in lp["actions"] if a["replica"]==rid)
        items={x["kind"]:copy.deepcopy(x) for x in lp["manifest"]["items"] if x["kind"]=="NetworkPolicy" or x["metadata"]["name"]==name}
        d=items["Deployment"];sv=items["Service"];net=items["NetworkPolicy"]
        d["metadata"].update(uid=OWNER["deployment_uid"],generation=1)
        d["status"]={"observedGeneration":1,"replicas":1,"readyReplicas":1,"availableReplicas":1}
        sv["metadata"]["uid"]=OWNER["service_uid"];sv["spec"]["clusterIP"]=self.endpoint["connect_ip"]
        rs={"metadata":{"uid":"rs-uid","ownerReferences":[{"kind":"Deployment","uid":OWNER["deployment_uid"],"controller":True}]}}
        pod={"metadata":{"uid":"pod-uid","namespace":s["namespace"],"ownerReferences":[{"kind":"ReplicaSet","uid":"rs-uid","controller":True}]},
             "spec":copy.deepcopy(d["spec"]["template"]["spec"]),"status":{"phase":"Running","podIP":"10.20.1.11","containerStatuses":[{"imageID":s["image"]}],"conditions":[{"type":"Ready","status":"True"}]}}
        ep={"metadata":{"ownerReferences":[{"kind":"Service","uid":OWNER["service_uid"],"controller":True}]},
            "ports":[{"name":"https","port":8443}],"endpoints":[{"targetRef":{"kind":"Pod","uid":"pod-uid","namespace":s["namespace"]},"conditions":{"ready":True},"addresses":["10.20.1.11"]}]}
        def runner(cmd,payload):
            for k,v in (("deployment",d),("service",sv),("networkpolicy",net),("replicasets",{"items":[rs]}),("pods",{"items":[pod]}),("endpointslices",{"items":[ep]})):
                if k in cmd:return copy.deepcopy(v)
            self.fail(cmd)
        adapter=KubernetesLaunchAdapter(self.endpoint,lambda a:None,runner=runner,probe=lambda p:True)
        self.assertEqual(adapter.observe(p)["state"],"ready")
        ep["endpoints"][0]["targetRef"]["uid"]="other-tenant"
        self.assertEqual(adapter.observe(p)["state"],"conflict")
        ep["endpoints"][0]["targetRef"]["uid"]="pod-uid"
        sv["spec"]["clusterIP"]="10.0.0.5"
        self.assertEqual(adapter.observe(p)["state"],"conflict")
    def test_integrated_real_ledger_runtime_and_launch(self):
        # Real serving ledger, gate begin/finish, lifecycle preflight and launch
        # journal execute; Kubernetes records and private model probe are
        # explicit local fixtures, never a real cluster or GPU.
        from serving_plane import ServingPlane
        from serving_runtime import KubeServingRuntime
        cfg={"schema":"gf-serving-plane-v1","router":{"replicas":{self.plan["replica"]:self.endpoint}},
             "tenant_policies":{"tenant":{"models":[self.record["profile"]],"daily_tokens":100000,"minute_requests":20,"max_inflight":2,"daily_requests":20}},
             "model_limits":{self.record["profile"]:{"context_tokens":4096,"max_output_tokens":256,"max_input_bytes":4096,"max_batch":1,"max_inflight":2}},
             "managed_replicas":{self.plan["replica"]:{"controller_id":CONTROLLER,"identity_sha256":self.plan["identity_sha256"]}}}
        class Router:
            def refresh_health(_,ids,**kw):return [{"id":x,"healthy":True} for x in ids]
        plane=ServingPlane(cfg,{"tenant"},router=Router())
        self.addCleanup(plane.close)
        objects={};calls=[];spec=self.plan["lifecycle_plan"]["spec"]
        kinds={"deployment":"Deployment","deployments":"Deployment","service":"Service","services":"Service","networkpolicy":"NetworkPolicy","networkpolicies":"NetworkPolicy","replicasets":"ReplicaSet","pods":"Pod","endpointslices":"EndpointSlice"}
        def reader(kind,args):
            entries=[x for (k,_),x in objects.items() if k==kinds[kind]]
            if "-l" in args:
                labels=[x.split("=",1) for x in args[args.index("-l")+1].split(",")]
                return {"items":[x for x in entries if all(x.get("metadata",{}).get("labels",{}).get(k)==v for k,v in labels)]}
            if kind=="pods" or kind.endswith("s"):return {"items":entries}
            return objects.get((kinds[kind],args[0]),{})
        def runner(cmd,payload):
            if "apply" in cmd:
                calls.append("dry" if "--dry-run=server" in cmd else "apply")
                if "--dry-run=server" in cmd:return {"ok":True}
                for obj0 in payload["items"]:
                    obj=copy.deepcopy(obj0);kind=obj["kind"];name=obj["metadata"]["name"]
                    obj["metadata"]["uid"]={"Deployment":OWNER["deployment_uid"],"Service":OWNER["service_uid"],"NetworkPolicy":"policy-uid"}[kind]
                    objects[kind,name]=obj
                    if kind=="Deployment":
                        obj["metadata"]["generation"]=1;obj["status"]={"observedGeneration":1,"replicas":1,"availableReplicas":1,"readyReplicas":1}
                        lab=obj["metadata"]["labels"];ns=spec["namespace"]
                        rs={"kind":"ReplicaSet","metadata":{"name":"replicaset","uid":"rs-uid","namespace":ns,"labels":lab,"ownerReferences":[{"kind":"Deployment","uid":OWNER["deployment_uid"],"controller":True}]}}
                        pod={"kind":"Pod","metadata":{"name":"pod","uid":"pod-uid","namespace":ns,"labels":lab,"ownerReferences":[{"kind":"ReplicaSet","uid":"rs-uid","controller":True}]},
                             "spec":copy.deepcopy(obj["spec"]["template"]["spec"]),"status":{"phase":"Running","podIP":"10.20.1.11","containerStatuses":[{"imageID":spec["image"]}],"conditions":[{"type":"Ready","status":"True"}]}}
                        ep={"kind":"EndpointSlice","metadata":{"name":"endpoint","namespace":ns,"labels":{"kubernetes.io/service-name":name},"ownerReferences":[{"kind":"Service","uid":OWNER["service_uid"],"controller":True}]},
                            "ports":[{"name":"https","port":8443}],"endpoints":[{"targetRef":{"kind":"Pod","uid":"pod-uid","namespace":ns},"conditions":{"ready":True},"addresses":["10.20.1.11"]}]}
                        objects["ReplicaSet","replicaset"]=rs;objects["Pod","pod"]=pod;objects["EndpointSlice","endpoint"]=ep
                return {"ok":True}
            args=cmd[cmd.index("get")+1:];kind=args[0]
            if kind=="node":
                return {"metadata":{"labels":{"kubernetes.io/hostname":args[1],"gpu-fabric.io/serving-pool":spec["pool"]["name"],"nvidia.com/gpu.sharing-strategy":"none","nvidia.com/mig.strategy":"none"}},"status":{"allocatable":{"nvidia.com/gpu":"8"},"conditions":[{"type":"Ready","status":"True"}]}}
            if "," in kind:return {"items":list(objects.values())}
            return copy.deepcopy(reader(kind,args[1:]))
        runtime=KubeServingRuntime(plane,context=spec["context"],namespace=spec["namespace"],pool_review_sha256=spec["pool"]["review_sha256"],execute=True,runner=runner,probe=lambda p:True)
        flow=LaunchWorkflow(self.journal,self.source,self.repo,KubernetesLaunchAdapter(self.endpoint,runtime,runner=runner,probe=lambda p:True),runtime,plane.gate_status)
        result=flow.run(self.plan,wait_seconds=5,**self.k)
        self.assertEqual(result["phase"],"active",result["details"])
        self.assertEqual(calls,["dry","apply"]);gate=plane.gate_status(self.plan["replica"])
        self.assertEqual(gate["state"],"active");self.assertEqual(gate["revision"],4);self.assertEqual(gate["fence"],3);self.assertIsNone(gate["apply_intent"])
        self.assertEqual(gate["last_action_id"],result["details"]["gate_action"]["action_id"])
    def test_journal_root_private_and_plan_cas(self):
        self.jroot.chmod(0o755)
        with self.assertRaisesRegex(ValueError,"private"):LaunchJournal(self.jroot)
        self.jroot.chmod(0o700);self.step()
        with self.assertRaisesRegex(ValueError,"changed"):self.journal.write(self.plan,0,"failed",{})

if __name__=="__main__":unittest.main()
