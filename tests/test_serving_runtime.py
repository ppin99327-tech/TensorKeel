"""Actual operator observer logic over explicit Kubernetes object fixtures."""
import copy,unittest
from serving_plane import ServingPlane
from serving_controller import new_controller,replica_identity
from serving_runtime import KubeServingRuntime
import serving_lifecycle as lc
from test_serving_lifecycle import fixture
from serving_gate import execute
import time

class RuntimeObserver(unittest.TestCase):
    def test_exact_private_pod_observation_and_unknown_queue_refusal(self):
        spec=fixture(2,1)
        for i,slot in enumerate(spec["slots"]):slot["cluster_ip"]=f"10.20.0.{10+i}"
        plan=lc.plan_service(spec);active=next(iter(lc.active_slots(spec)));items=[]
        for obj0 in plan["manifest"]["items"]:
            obj=copy.deepcopy(obj0);rid=obj["metadata"]["labels"].get(lc.WORKER)
            if rid and rid!=active:continue
            kind=obj["kind"];name=obj["metadata"]["name"];obj["metadata"]["uid"]=kind.lower()+"-uid";items.append(obj)
            if kind=="Deployment":
                obj["metadata"]["generation"]=1;obj["status"]={"observedGeneration":1,"replicas":1,"availableReplicas":1,"readyReplicas":1}
                lab=obj["metadata"]["labels"];ns=spec["namespace"]
                items.extend([
                    {"kind":"ReplicaSet","metadata":{"name":"rs","uid":"rs-uid","namespace":ns,"labels":lab,"ownerReferences":[{"kind":"Deployment","uid":"deployment-uid","controller":True}]}},
                    {"kind":"Pod","metadata":{"name":"pod","uid":"pod-uid","namespace":ns,"labels":lab,"ownerReferences":[{"kind":"ReplicaSet","uid":"rs-uid","controller":True}]},"spec":copy.deepcopy(obj["spec"]["template"]["spec"]),"status":{"phase":"Running","podIP":"10.20.1.11","containerStatuses":[{"imageID":spec["image"]}],"conditions":[{"type":"Ready","status":"True"}]}},
                    {"kind":"EndpointSlice","metadata":{"name":"ep","namespace":ns,"labels":{"kubernetes.io/service-name":name},"ownerReferences":[{"kind":"Service","uid":"service-uid","controller":True}]},"ports":[{"name":"https","port":8443}],"endpoints":[{"targetRef":{"kind":"Pod","uid":"pod-uid","namespace":ns},"conditions":{"ready":True},"addresses":["10.20.1.11"]}]}
                ])
        cfg={"schema":"gf-serving-plane-v1","router":{"replicas":{}},"tenant_policies":{"team":{"models":[spec["profile"]],"daily_tokens":100000,"minute_requests":10,"max_inflight":2,"daily_requests":50}},"model_limits":{spec["profile"]:{"context_tokens":4096,"max_output_tokens":512,"max_input_bytes":4096,"max_batch":1,"max_inflight":4}},"managed_replicas":{}}
        for sl in spec["slots"]:
            rid=sl["replica"];cfg["router"]["replicas"][rid]={"endpoint":f"https://{lc.deployment_name(spec,sl)}.{spec['namespace']}.svc:8443","connect_ip":sl["cluster_ip"],"model":spec["profile"],"upstream_model":spec["profile"],"engine":"vllm","max_context":4096,"max_inflight":2,"capabilities":["chat"]}
            cfg["managed_replicas"][rid]={"identity_sha256":replica_identity(spec,rid),"controller_id":"ctrl"}
        class Router:
            known=True
            def refresh_health(self,ids,**kwargs):return [{"id":rid,"healthy":rid==active,"observed_running":2 if self.known else None,"observed_waiting":10 if self.known else None} for rid in ids]
        router=Router();plane=ServingPlane(cfg,{"team"},router=router);self.addCleanup(plane.close)
        act={"action_id":"activate","verb":"activate","replica":active,"fence":1,"identity_sha256":replica_identity(spec,active),"controller_id":"ctrl","expected_revision":0,"plan_sha256":plan["plan_sha256"],"evidence":{"observed_at":time.time(),"identity_sha256":replica_identity(spec,active),"plan_sha256":plan["plan_sha256"],"kubernetes_ready":True,"private_service":True}}
        self.assertEqual(execute(plane.ledger,act,True)["outcome"],"confirmed")
        calls=[]
        def runner(cmd,payload):
            calls.append(cmd);self.assertIn("get",cmd);return {"items":copy.deepcopy(items)}
        rt=KubeServingRuntime(plane,context=spec["context"],namespace=spec["namespace"],pool_review_sha256=spec["pool"]["review_sha256"],runner=runner,probe=lambda p:True)
        st=new_controller(lc.new_state(spec),{"min_replicas":1,"max_replicas":2,"queue_high":8,"queue_low":0,"consecutive":2,"cooldown_s":30},controller_id="ctrl")
        obs=rt.observe(st);self.assertEqual(obs["waiting"],10);self.assertTrue(obs["replicas"][active]["identity_verified"])
        self.assertEqual(len(calls),1)
        router.known=False
        with self.assertRaisesRegex(ValueError,"queue metrics"):rt.observe(st)
        router.known=True
        pod=next(x for x in items if x["kind"]=="Pod");pod["status"]["containerStatuses"][0]["imageID"]="wrong"
        obs=rt.observe(st);self.assertFalse(obs["replicas"][active]["identity_verified"])
        # Read-only mode may never perform an apply even with plausible action object.
        self.assertEqual(rt({"source":"operator_actual","action_id":"a","fence":2})["outcome"],"rejected")
