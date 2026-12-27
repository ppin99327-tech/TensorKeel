"""End-to-end actual gateway and private HTTP fixture engines. No real GPU/model."""
import concurrent.futures,hashlib,http.client,json,os,threading,time,unittest
from gateway import create_server
from hub import Hub,Policy,WorkerPolicy
from serving_plane import ServingPlane,PlaneError
from serving_admin import ServingAdmin
from test_serving_engines import Fixture
from test_serving_lifecycle import fixture as deployment_template

def config(a,b):
    policy=lambda models:{"models":models,"daily_tokens":1000000,"minute_requests":60,"max_inflight":2,"daily_requests":500}
    limits=lambda:{"context_tokens":4096,"max_output_tokens":1024,"max_input_bytes":65536,"max_batch":32,"max_inflight":4}
    return {"schema":"gf-serving-plane-v1","router":{"replicas":{"engine-a":a.spec("chat-model","vllm"),"engine-b":b.spec("embed-model","sglang",tenant="team-b")},"prefix_affinity":True},"tenant_policies":{"team-a":policy(["chat-model"]),"team-b":policy(["embed-model"])},"model_limits":{"chat-model":limits(),"embed-model":limits()}}
def hub():
    return Hub(":memory:",{t:Policy(1,100,10**8,10000,("matmul",)) for t in ("team-a","team-b")},{"cpu":WorkerPolicy("node","demo-cpu-1","matmul",1<<20,1)})
class ServingLab:
    def __init__(self,pg=None,replica_limit=None,daily_tokens=None):
        self.a=Fixture("fixture-a");self.b=Fixture("fixture-b")
        self.config=config(self.a,self.b)
        if replica_limit:self.config["router"]["replicas"]["engine-a"]["max_inflight"]=replica_limit
        if daily_tokens:self.config["tenant_policies"]["team-a"]["daily_tokens"]=daily_tokens
        self.h=hub();self.p=ServingPlane(self.config,self.h.tenants,pg_dsn=pg)
        self.p.router.refresh_health()
        self.admin=ServingAdmin(self.p.ledger,{"reviewed-vllm":deployment_template()})
        self.tokens={k:"fixture-credential-"+k for k in ("admin","viewer","a","b","readonly","submit","worker")}
        roles={"admin":("admin","admin"),"viewer":("viewer","viewer"),"a":("tenant","team-a"),"b":("tenant","team-b"),"readonly":("tenant_read","team-a"),"submit":("tenant_submit","team-a"),"worker":("worker","cpu")}
        self.server=create_server(self.h,{hashlib.sha256(v.encode()).digest():roles[k] for k,v in self.tokens.items()},"127.0.0.1",0,serving=self.p,serving_admin=self.admin)
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start()
    def __enter__(self):return self
    def __exit__(self,*_):
        self.server.shutdown();self.server.server_close();self.thread.join();self.p.close();self.h.close();self.a.close();self.b.close()
    @property
    def url(self):return f"http://127.0.0.1:{self.server.server_port}"
    def request(self,path,body=None,token="a",idem=None,extra=None,anthropic=False):
        headers={}
        if token:headers["x-api-key" if anthropic else "Authorization"]=self.tokens[token] if anthropic else "Bearer "+self.tokens[token]
        if body is not None:headers["Content-Type"]="application/json"
        if idem:headers["Idempotency-Key"]=idem
        if extra:headers.update(extra)
        c=http.client.HTTPConnection("127.0.0.1",self.server.server_port,timeout=8)
        try:
            c.request("GET" if body is None else "POST",path,None if body is None else json.dumps(body),headers)
            r=c.getresponse();raw=r.read();typ=r.getheader("Content-Type")
            return r.status,raw.decode() if "text/event-stream" in typ else json.loads(raw)
        finally:c.close()
def chat(**kw):return {"model":"chat-model","messages":[{"role":"user","content":"private-fixture-prompt"}],"max_tokens":16,**kw}
class Integration(unittest.TestCase):
    def test_real_gateway_protocols_and_ledger(self):
        with ServingLab() as l:
            self.assertEqual([x["id"] for x in l.request("/v1/models")[1]["data"]],["chat-model"])
            self.assertEqual([x["id"] for x in l.request("/v1/models",token="b")[1]["data"]],["embed-model"])
            self.assertEqual(l.request("/v1/chat/completions",chat(),token="b",idem="forbidden")[0],404)
            self.assertEqual(l.request("/v1/chat/completions",chat(),token="readonly",idem="readonly")[0],403)
            self.assertEqual(l.request("/v1/chat/completions",chat(),idem="one")[0],200)
            self.assertEqual(l.request("/v1/chat/completions",chat(),idem="one")[0],409)
            self.assertEqual(len(l.a.posts),1)
            status,stream=l.request("/v1/chat/completions",chat(stream=True,stream_options={"include_usage":True}),idem="two")
            self.assertEqual(status,200);self.assertIn("hello",stream);self.assertIn("[DONE]",stream);self.assertIn('"total_tokens":8',stream)
            status,body=l.request("/v1/messages",chat(),idem="three",extra={"anthropic-version":"2023-06-01"},anthropic=True)
            self.assertEqual(status,200,body);self.assertEqual(body["usage"]["input_tokens"],6);self.assertEqual(body["content"][0]["text"],"fixture")
            self.assertEqual(l.request("/v1/messages",chat(stream=True),idem="four",extra={"anthropic-version":"2023-06-01"},anthropic=True)[0],400)
            self.assertEqual(l.request("/v1/messages",chat(),idem="conflict-auth",anthropic=True,extra={"Authorization":"Bearer "+l.tokens["a"],"anthropic-version":"2023-06-01"})[0],401)
            status,body=l.request("/v1/embeddings",{"model":"embed-model","input":["x","y"]},token="b",idem="emb")
            self.assertEqual(status,200,body);self.assertEqual(len(body["data"]),2)
            status,body=l.request("/v1/rerank",{"model":"embed-model","query":"x","documents":["a","b"],"top_n":1},token="b",idem="rank")
            self.assertEqual(status,200,body);self.assertEqual(len(body["results"]),1)
            l.a.usage=False
            status,body=l.request("/v1/chat/completions",chat(),idem="missing-usage")
            self.assertEqual(status,502)
            usage=l.request("/v1/serving/usage")[1]
            self.assertTrue(all(x["tenant"]=="team-a" for x in usage["recent"]))
            self.assertNotIn("private-fixture-prompt",json.dumps(usage))
            ambiguous=next(x for x in usage["recent"] if x["state"]=="uncertain")
            self.assertEqual(ambiguous["charged"],4096)
            self.assertEqual(l.request("/admin/serving/reconcile",{"id":ambiguous["id"],"confirmed":True,"reason":"isolated fixture stopped"},token="viewer")[0],403)
            self.assertEqual(l.request("/admin/serving/reconcile",{"id":ambiguous["id"],"confirmed":True,"reason":"isolated fixture stopped"},token="admin")[0],200)
            status,view=l.request("/admin/serving",token="viewer")
            self.assertEqual(status,200);self.assertEqual(len(view["replicas"]),2)
            self.assertNotIn("fixture-credential",json.dumps(view))
            c=http.client.HTTPConnection("127.0.0.1",l.server.server_port,timeout=5)
            try:
                c.request("GET","/admin/metrics",headers={"Authorization":"Bearer "+l.tokens["admin"]});mr=c.getresponse();metrics=mr.read().decode()
                self.assertEqual(mr.status,200);self.assertIn("gpu_fabric_serving_healthy_replicas 2",metrics);self.assertIn("gpu_fabric_serving_uncertain_requests 0",metrics);self.assertNotIn("private-fixture-prompt",metrics)
            finally:c.close()

    def test_api_key_issue_scope_revocation_and_no_secret_in_catalog(self):
        with ServingLab() as l:
            params={"action":"issue","tenant":"team-a","scope":"read","label":"integration key","days":2}
            self.assertEqual(l.request("/admin/serving/keys",params,token="viewer")[0],403)
            status,issued=l.request("/admin/serving/keys",params,token="admin")
            self.assertEqual(status,200,issued);self.assertTrue(issued["one_time"])
            secret=issued["secret"];key=issued["id"];l.tokens["dynamic"]=secret
            status,models=l.request("/v1/models",token="dynamic")
            self.assertEqual(status,200);self.assertEqual([r["id"] for r in models["data"]],["chat-model"])
            self.assertEqual(l.request("/v1/chat/completions",chat(),token="dynamic",idem="denied")[0],403)
            self.assertEqual(l.request("/admin/summary",token="dynamic")[0],401)
            self.assertEqual(l.request("/v1/jobs",{"profile":"matmul","payload":{}},token="dynamic",idem="denied")[0],401)
            listed=l.request("/admin/serving/keys",token="admin")[1]
            self.assertNotIn(secret,json.dumps(listed));self.assertNotIn("digest",json.dumps(listed))
            self.assertEqual(l.request("/admin/serving/keys",{"action":"revoke","id":key},token="admin")[0],200)
            self.assertEqual(l.request("/v1/models",token="dynamic")[0],401)
    def test_expired_issued_key_rejected(self):
        with ServingLab() as l:
            result=l.p.ledger.issue_key("team-a","read","temporary",1,"admin")
            self.assertIsNotNone(l.p.ledger.authenticate_key(result["secret"]))
            old=l.p.ledger.clock;l.p.ledger.clock=lambda:old()+2*86400
            self.assertIsNone(l.p.ledger.authenticate_key(result["secret"]))
    def test_service_plan_gui_api_generation_conflict(self):
        with ServingLab() as l:
            params={"action":"create","id":"model-service","template":"reviewed-vllm","expected_generation":0,"replicas":2,"min_available":1}
            self.assertEqual(l.request("/admin/serving/plan",params,token="viewer")[0],403)
            status,r=l.request("/admin/serving/plan",params,token="admin")
            self.assertEqual(status,200,r);self.assertEqual(r["generation"],1);self.assertEqual(r["plan"]["desired_replicas"],2)
            self.assertTrue(all(not x["router_activation_authorized"] for x in r["plan"]["actions"]))
            self.assertEqual(l.request("/admin/serving/plan",params,token="admin")[0],409)
            status,r=l.request("/admin/serving/plan",{"action":"scale","id":"model-service","expected_generation":1,"replicas":0,"min_available":0},token="admin")
            self.assertEqual(status,200,r);self.assertEqual(r["generation"],2)
            status,r=l.request("/admin/serving/plan",{"action":"rollback","id":"model-service","expected_generation":2,"generation":1},token="admin")
            self.assertEqual(status,200,r);self.assertEqual(r["generation"],3);self.assertEqual(r["plan"]["desired_replicas"],2)
            self.assertEqual(l.request("/admin/serving/plan",{"action":"get","id":"model-service"},token="admin")[1]["generation"],3)
            self.assertEqual(len(l.a.posts),0) # saved plan not applied or auto-activated
    def test_conservative_token_admission_limit_and_health_fail_closed(self):
        with ServingLab(daily_tokens=4096) as l:
            self.assertEqual(l.request("/v1/chat/completions",chat(),idem="first")[0],200)
            self.assertEqual(l.request("/v1/chat/completions",chat(),idem="second")[0],429)
            self.assertEqual(len(l.a.posts),1)
        with ServingLab() as l:
            l.a.health=False;l.p.router.refresh_health()
            self.assertEqual(l.request("/v1/chat/completions",chat(),idem="unavailable")[0],503)
            self.assertEqual(len(l.a.posts),0)
            self.assertEqual(l.p.ledger.usage("team-a")["recent"][0]["charged"],0)
    @unittest.skipUnless(os.environ.get("GPU_FABRIC_TEST_PG_DSN"),"real PostgreSQL DSN absent")
    def test_real_pg_cross_hub_dedup_and_accounting(self):
        from test_pg_real_extended import isolated
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn,ServingLab(dsn) as l:
            other=ServingPlane(l.config,l.h.tenants,pg_dsn=dsn)
            try:
                req={"operation":"chat","model":"chat-model","input":[{"role":"user","content":"test"}],"stream":False,"max_tokens":16}
                l.a.delay=.2
                def call(p):
                    try:return p.invoke("team-a",req,"race")["usage"]
                    except PlaneError as e:return e.status
                with concurrent.futures.ThreadPoolExecutor(2) as pool:
                    results=list(pool.map(call,(l.p,other)))
                self.assertIn(409,results);self.assertIn({"input_tokens":6,"output_tokens":2},results)
                self.assertEqual(len(l.a.posts),1)
                self.assertEqual(other.ledger.usage("team-a")["recent"][0]["charged"],8)
                self.assertEqual(other.ledger.usage("team-a")["recent"][0]["state"],"succeeded")
            finally:other.close()
    @unittest.skipUnless(os.environ.get("GPU_FABRIC_TEST_PG_DSN"),"real PostgreSQL DSN absent")
    def test_real_pg_cross_hub_replica_capacity_and_key_revoke(self):
        from test_pg_real_extended import isolated
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn,ServingLab(dsn,replica_limit=1) as l:
            other=ServingPlane(l.config,l.h.tenants,pg_dsn=dsn)
            try:
                other.router.refresh_health()
                req={"operation":"chat","model":"chat-model","input":[{"role":"user","content":"test"}],"stream":False,"max_tokens":16}
                l.a.delay=.4
                def call(i):
                    try:return (l.p,other)[i].invoke("team-a",req,"unique-"+str(i))["usage"]
                    except PlaneError as e:return e.status
                with concurrent.futures.ThreadPoolExecutor(2) as pool:
                    results=list(pool.map(call,range(2)))
                self.assertIn(429,results);self.assertIn({"input_tokens":6,"output_tokens":2},results)
                self.assertEqual(len(l.a.posts),1)
                key=l.p.ledger.issue_key("team-a","read","cross-hub",1,"admin")
                self.assertIsNotNone(other.ledger.authenticate_key(key["secret"]))
                other.ledger.revoke_key(key["id"],"admin")
                self.assertIsNone(l.p.ledger.authenticate_key(key["secret"]))
            finally:other.close()
if __name__=="__main__":unittest.main()
