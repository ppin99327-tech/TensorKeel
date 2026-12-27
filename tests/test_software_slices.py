"""Real local HTTP + independent trusted CPU processes; no GPU claim."""
import hashlib,json,threading,unittest,urllib.request,urllib.error,uuid
from dataclasses import replace
from unittest.mock import patch
from broker import describe,BrokerError
from gateway import create_server
from hub import Hub,Policy,WorkerPolicy,policy_dict
from worker import Worker,Client
from software_slices import parse_layout,group_jobs,MIB
from slice_executor import SliceExecutor,SliceFailure

def layout():
    return {"device_total_mib":8,"reserve_mib":2,"slices":[
        {"id":"alpha-slice","tenant":"alpha","memory_mib":1,"max_units":2,"max_jobs":1},
        {"id":"beta-slice","tenant":"beta","memory_mib":3,"max_units":4,"max_jobs":2}]}
P={"op":"matmul","a":[[1,2],[3,4]],"b":[[5,6],[7,8]]}
def tenants():
    return {"alpha":Policy(2,1000,100*MIB,1000000,("matmul",),software_slice_only=True),
            "beta":Policy(1,1000,100*MIB,1000000,("matmul",),software_slice_only=True),
            "normal":Policy(1,1000,100*MIB,1000000,("matmul",))}
def workers():
    return {"sliced":WorkerPolicy("n","demo-cpu-sliced","matmul",4*MIB,8,software_slices=layout()),
            "plain":WorkerPolicy("n","demo-cpu-plain","matmul",4*MIB,8)}

class Slices(unittest.TestCase):
    def test_layout_and_independent_budget_validation(self):
        l=parse_layout(layout(),"cpu")
        self.assertEqual(l.budget_mib,4)
        for change in ("overcommit","duplicate","boolean"):
            with self.subTest(change=change):
                raw=layout()
                if change=="overcommit":raw["slices"][1]["memory_mib"]=7
                elif change=="duplicate":raw["slices"][1]["tenant"]="alpha"
                else:raw["slices"][1]["max_jobs"]=True
                with self.assertRaises(ValueError):parse_layout(raw,"cpu")
        with self.assertRaises(ValueError):parse_layout(layout(),"cuda")
        self.assertNotIn("software_slices",policy_dict(workers()["plain"]))
        self.assertNotIn("software_slice_only",policy_dict(tenants()["normal"]))
        self.assertTrue(policy_dict(tenants()["alpha"])["software_slice_only"])
        a={"id":"a","payload":P,"slice_id":"alpha-slice","slice_layout_sha256":l.digest}
        self.assertEqual(set(group_jobs(l,[a],describe)),{"alpha-slice"})
        for bad in ([{**a,"slice_layout_sha256":"0"*64}],[{**a,"slice_id":"unknown"}],[a,{**a,"id":"b"}],[a,a],[{**a,"payload":{**P,"slice_id":"beta-slice"}}]):
            with self.assertRaises((ValueError,BrokerError)):group_jobs(l,bad,describe)

    def test_registration_enrollment_and_sql_slice_fit(self):
        h=Hub(":memory:",tenants(),workers());self.addCleanup(h.close)
        s=str(uuid.uuid4());q=str(uuid.uuid4())
        with self.assertRaisesRegex(BrokerError,"attestation"):h.register("sliced",s,"demo-cpu-sliced")
        l=parse_layout(layout(),"cpu")
        h.register("sliced",s,"demo-cpu-sliced",slice_layout_sha256=l.digest)
        h.register("plain",q,"demo-cpu-plain")
        a=h.submit("alpha","matmul",P,"a");b=h.submit("alpha","matmul",P,"b");c=h.submit("beta","matmul",P,"c");d=h.submit("normal","matmul",P,"d")
        # 512x512 consumes > alpha reservation and has >2 work units.
        large={"op":"matmul","a":[[1]*64 for _ in range(64)],"b":[[1]*64 for _ in range(64)]}
        self.assertLessEqual(describe(large)[2],2)
        too_large={"op":"matmul","a":[[1]*256 for _ in range(256)],"b":[[1]*256 for _ in range(256)]}
        with self.assertRaises(BrokerError):h.submit("alpha","matmul",too_large,"forbidden")
        self.assertEqual([j["id"] for j in h.claim("plain",q,"plain")["jobs"]],[d])
        jobs=h.claim("sliced",s,"sliced")["jobs"]
        self.assertEqual({j["id"] for j in jobs},{a,c})
        self.assertNotIn(b,{j["id"] for j in jobs})
        self.assertTrue(all(j["slice_layout_sha256"]==l.digest for j in jobs))
        self.assertEqual({j["slice_id"] for j in jobs},{"alpha-slice","beta-slice"})
        self.assertFalse(h.summary()["hardware_isolation"])

    def test_real_http_isolated_processes_fault_and_recovery(self):
        h=Hub(":memory:",tenants(),workers());self.addCleanup(h.close)
        tokens={k:"local-fixture-key-"+k for k in ("alpha","beta","normal","sliced","plain","admin")}
        principals={hashlib.sha256(v.encode()).digest():("worker" if k in workers() else "admin" if k=="admin" else "tenant",k) for k,v in tokens.items()}
        server=create_server(h,principals,"127.0.0.1",0)
        t=threading.Thread(target=server.serve_forever,daemon=True);t.start()
        self.addCleanup(server.server_close);self.addCleanup(t.join);self.addCleanup(server.shutdown)
        base=f"http://127.0.0.1:{server.server_port}"
        def call(tenant,path,data=None,idem=None):
            headers={"Authorization":"Bearer "+tokens[tenant]}
            if data is not None:headers["Content-Type"]="application/json";headers["Idempotency-Key"]=idem
            with urllib.request.urlopen(urllib.request.Request(base+path,data=json.dumps(data).encode() if data else None,headers=headers),timeout=8) as resp:return json.load(resp)
        backend=SliceExecutor(layout(),"cpu","demo-cpu-sliced",timeout=10)
        w=Worker(Client(base,tokens["sliced"]),backend,"demo-cpu-sliced");w.register()
        def submit(k,idem):return call(k,"/v1/jobs",{"profile":"matmul","payload":P},idem)["id"]
        a=submit("alpha","one");b=submit("beta","one")
        self.assertTrue(w.step())
        self.assertEqual(call("alpha","/v1/jobs/"+a)["result"],[[19,22],[43,50]])
        self.assertEqual(call("beta","/v1/jobs/"+b)["result"],[[19,22],[43,50]])
        self.assertEqual(len({x["pid"] for x in backend.last_run.values()}),2)
        self.assertEqual(submit("alpha","one"),a)
        with self.assertRaises(urllib.error.HTTPError) as e:call("beta","/v1/jobs/"+a)
        self.assertEqual(e.exception.code,404);e.exception.close()
        a2=submit("alpha","fault");b2=submit("beta","healthy")
        spawn=backend._spawn
        def terminate_alpha(s):
            child=spawn(s)
            if s.id=="alpha-slice":child.kill()
            return child
        with patch.object(backend,"_spawn",side_effect=terminate_alpha):
            self.assertTrue(w.step())
        self.assertEqual(call("alpha","/v1/jobs/"+a2)["status"],"failed")
        self.assertEqual(call("beta","/v1/jobs/"+b2)["result"],[[19,22],[43,50]])
        self.assertEqual(backend.last_run["alpha-slice"]["state"],"failed")
        self.assertEqual(backend.last_run["beta-slice"]["state"],"succeeded")
        a3=submit("alpha","recover");self.assertTrue(w.step())
        self.assertEqual(call("alpha","/v1/jobs/"+a3)["result"],[[19,22],[43,50]])

    def test_helm_worker_layout_read_only_and_gpu_still_one_whole_device(self):
        from deploy.helm_values import render
        c={"admin_token_env":"ADMIN_TOKEN","tenants":{
            k:{"token_env":k.upper()+"_TOKEN","weight":p.weight,"max_pending":p.max_pending,"max_bytes":p.max_bytes,"daily_units":p.daily_units,"profiles":list(p.profiles),"software_slice_only":p.software_slice_only}
            for k,p in tenants().items()},"workers":{
            k:{"token_env":k.upper()+"_TOKEN","node":p.node,"physical_id":p.physical_id,"profile":p.profile,"batch_bytes":p.batch_bytes,"batch_size":p.batch_size,"backend":p.backend,**({"software_slices":p.software_slices} if p.software_slices else {})}
            for k,p in workers().items()}}
        r=render(c,"gf-test","local/image:dev","existing-secret")
        worker=next(x for x in r["objects"] if x["kind"]=="Deployment" and x["metadata"]["name"]=="gf-sliced")
        pod=worker["spec"]["template"]["spec"];container=pod["containers"][0]
        self.assertIn("--slice-layout",container["args"])
        v=next(x for x in pod["volumes"] if x["name"]=="slice-layout")
        cm=next(x for x in r["objects"] if x["kind"]=="ConfigMap" and x["metadata"]["name"]==v["configMap"]["name"])
        self.assertTrue(cm["immutable"]);self.assertEqual(json.loads(cm["data"]["layout.json"]),layout())
        self.assertTrue(next(x for x in container["volumeMounts"] if x["name"]=="slice-layout")["readOnly"])
        c["workers"]["sliced"]["backend"]="cuda"
        c["workers"]["sliced"]["software_slices"]={"device_total_mib":81920,"reserve_mib":16384,"slices":[
            {"id":"alpha-slice","tenant":"alpha","memory_mib":16384,"max_units":2,"max_jobs":1},
            {"id":"beta-slice","tenant":"beta","memory_mib":16384,"max_units":4,"max_jobs":2}]}
        with self.assertRaisesRegex(ValueError,"CUDA requires TLS"):render(c,"gf-test","local/image:dev","existing-secret")
        c["transport_security"]={"tls_secret":"gf-tls","worker_ca_secret":"gf-ca","hub_credentials_secret":"gf-creds"}
        r=render(c,"gf-test","local/image:dev","existing-secret")
        p=next(x for x in r["objects"] if x["kind"]=="Deployment" and x["metadata"]["name"]=="gf-sliced")["spec"]["template"]["spec"]
        self.assertEqual(p["containers"][0]["resources"]["limits"]["nvidia.com/gpu"],1)
        self.assertEqual(p["nodeSelector"]["nvidia.com/gpu.sharing-strategy"],"none")
        self.assertEqual(p["nodeSelector"]["nvidia.com/mig.strategy"],"none")

    def test_different_shapes_run_on_separate_slices_in_one_lease(self):
        h=Hub(":memory:",tenants(),workers());self.addCleanup(h.close)
        b=SliceExecutor(layout(),"cpu","demo-cpu-sliced",timeout=10)
        sid=str(uuid.uuid4());h.register("sliced",sid,"demo-cpu-sliced",slice_layout_sha256=b.layout_digest)
        a=h.submit("alpha","matmul",P,"a")
        other={"op":"matmul","a":[[2,3,4]],"b":[[3],[4],[5]]}
        c=h.submit("beta","matmul",other,"b")
        lease=h.claim("sliced",sid,"mixed-shapes");self.assertEqual({x["id"] for x in lease["jobs"]},{a,c})
        values=b.batch_with_assignments(lease["jobs"])
        self.assertEqual({j["id"]:v for j,v in zip(lease["jobs"],values)},{a:[[19,22],[43,50]],c:[[38]]})
        self.assertEqual(len(b.last_run),2)
