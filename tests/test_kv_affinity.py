"""Actual loopback serving fixtures, no real engines/cache tensors or GPUs."""
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from serving_plane import ServingPlane,PlaneError
from serving_engines import RouterError
from test_serving_engines import Fixture
from test_pg_real_extended import isolated

PUBLIC_PREFIX="Public synthetic example, prepared for this reviewed fixture endpoint. "*8
PRIVATE_PREFIX="Tenant only prompt, deliberately absent from storage after completion. "*8
SECRET="8d"*32

def cfg(a,b,*,caps=8,managed=None,warm=False):
    metrics={"running":"fixture_running","waiting":"fixture_waiting"}
    spec=lambda f:f.spec("model",queue_metrics=metrics,**({"tenant":"alpha"} if warm else {}))
    return {"schema":"gf-serving-plane-v1","router":{"replicas":{"a":spec(a),"b":spec(b)}},"model_limits":{"model":{"context_tokens":4096,"max_output_tokens":32,"max_input_bytes":16384,"max_batch":2,"max_inflight":32}},"tenant_policies":{t:{"models":["model"],"daily_tokens":10**7,"minute_requests":100,"max_inflight":8,"daily_requests":100} for t in ("alpha","beta")},"kv_affinity":{"secret_env":"GF_TEST_LOCALITY_KEY","ttl_seconds":15,"max_entries":caps,"max_tenant_entries":min(4,caps),"prefix_bytes":128,"warmup_replicas":{"a":[hashlib.sha256(PUBLIC_PREFIX.encode()).hexdigest()]} if warm else {}},**({"managed_replicas":managed} if managed else {})}
def request(prefix=PRIVATE_PREFIX):
    return {"model":"model","operation":"completion","input":prefix,"max_tokens":8,"stream":False}

class LocalityTests(unittest.TestCase):
    def setUp(self):
        self.a=Fixture("fixture-a");self.b=Fixture("fixture-b")
        self.addCleanup(self.a.close);self.addCleanup(self.b.close)
        p=patch.dict(os.environ,{"GF_TEST_LOCALITY_KEY":SECRET});p.start();self.addCleanup(p.stop)
    def plane(self,*,pg=None,clock=time.time,**kw):
        p=ServingPlane(cfg(self.a,self.b,**kw),("alpha","beta"),pg_dsn=pg,clock=clock)
        self.addCleanup(p.close);p.router.refresh_health();return p
    def rows(self,p):
        with p.ledger.tx():return [dict(r) for r in p.ledger.db.execute("SELECT * FROM gf_serving_locality_hint ORDER BY k").fetchall()]
    def test_http_success_cross_tenant_prefix_and_privacy(self):
        p=self.plane()
        p.invoke("alpha",request(PRIVATE_PREFIX+"A"),"a")
        p.invoke("alpha",request(PRIVATE_PREFIX+"B"),"b")
        self.assertEqual(len(self.a.posts),2)
        p.invoke("beta",request(),"c")
        self.assertEqual(len(self.b.posts),1)
        rows=self.rows(p)
        self.assertEqual(len(rows),2);self.assertNotEqual(rows[0]["k"],rows[1]["k"])
        self.assertNotIn(PRIVATE_PREFIX,json.dumps(rows));self.assertNotIn(SECRET,json.dumps(rows))
        # Queue pressure beats advisory locality.
        self.a.waiting=3;p.router.refresh_health()
        p.invoke("alpha",request(),"d");self.assertEqual(len(self.b.posts),2)
        self.assertNotIn("k\"",json.dumps(p.status()["request_locality"]))
    def test_bounds_expiry_no_stale_or_failed_hints(self):
        now=[1000.]
        p=self.plane(caps=3,clock=lambda:now[0])
        for i in range(5):
            p.invoke("alpha",request(str(i)+PRIVATE_PREFIX),"r"+str(i));now[0]+=1
        self.assertEqual(len(self.rows(p)),3)
        now[0]+=20
        self.assertIsNone(p.locality.preferred(p.ledger,"alpha",p.locality.key("alpha",request("4"+PRIVATE_PREFIX))))
        p.invoke("beta",request(),"fresh")
        self.assertEqual(len(self.rows(p)),1)
        row=self.rows(p)[0];f=self.a if row["replica"]=="a" else self.b
        f.health=False;p.router.refresh_health()
        self.assertEqual(self.rows(p),[])
        f.health=True;p.router.refresh_health()
        self.a.mode=self.b.mode="bad_usage"
        with self.assertRaises((RouterError,PlaneError)):p.invoke("alpha",request(),"failed")
        self.assertEqual(self.rows(p),[])
    def test_cold_transition_race_does_not_repopulate_old_epoch(self):
        p=self.plane()
        rid,created=p._admit("alpha",request(),"inflight")
        lease=p._reserve("alpha",request(),rid)
        try:
            r=p.cold_locality(lease.replica_id)
            self.assertFalse(r["live_migration"]);self.assertFalse(r["engine_cache_evicted"])
            result=p.router.invoke(lease,request())
            p._normalize(result,rid,created,request(),locality=lease.locality)
            self.assertEqual(self.rows(p),[])
        finally:p.router.release(lease)
        p.invoke("alpha",request(),"new")
        self.assertEqual(len(self.rows(p)),1)
    def test_managed_gate_revision_fences_hint(self):
        managed={"a":{"identity_sha256":"a"*64,"controller_id":"controller"}}
        p=self.plane(managed=managed)
        action={"action_id":"active","fence":1,"verb":"activate","replica":"a","identity_sha256":"a"*64,"plan_sha256":"b"*64,"expected_revision":0,"controller_id":"controller","evidence":{"observed_at":time.time(),"identity_sha256":"a"*64,"plan_sha256":"b"*64,"kubernetes_ready":True,"private_service":True}}
        self.assertEqual(p.gate(action)["outcome"],"confirmed")
        self.b.waiting=3;p.router.refresh_health()
        p.invoke("alpha",request(),"initial")
        self.assertEqual(self.rows(p)[0]["replica"],"a")
        deny={k:v for k,v in action.items() if k!="evidence"};deny.update(action_id="deny",fence=2,verb="deny",expected_revision=1)
        self.assertEqual(p.gate(deny)["outcome"],"confirmed")
        key=p.locality.key("alpha",request())
        self.assertIsNone(p.locality.preferred(p.ledger,"alpha",key))
        self.assertEqual(self.rows(p),[])
        p.invoke("alpha",request(),"after-drain")
        self.assertEqual(len(self.a.posts),1)
    def test_reviewed_bounded_warmup_and_idempotency(self):
        p=self.plane(warm=True)
        with self.assertRaises(ValueError):p.warm_locality("a","completion",PRIVATE_PREFIX,"1"*32)
        with self.assertRaises(ValueError):p.warm_locality("b","completion",PUBLIC_PREFIX,"1"*32)
        result=p.warm_locality("a","completion",PUBLIC_PREFIX,"1"*32)
        self.assertEqual(result["state"],"request_completed_cache_unverified")
        self.assertEqual(len(self.a.posts),1);self.assertEqual(len(self.b.posts),0)
        with self.assertRaises(PlaneError) as e:p.warm_locality("a","completion",PUBLIC_PREFIX,"1"*32)
        self.assertEqual(e.exception.status,409);self.assertEqual(len(self.a.posts),1)
        self.assertNotIn(PUBLIC_PREFIX,json.dumps(self.rows(p)))
    def test_validate_and_chat_scope(self):
        p=self.plane()
        op={"model":"model","operation":"chat","input":[{"role":"system","content":PRIVATE_PREFIX},{"role":"user","content":"a"}],"stream":False}
        k=p.locality.key("alpha",op)
        op["input"][1]["content"]="b"
        self.assertEqual(p.locality.key("alpha",op),k)
        op["input"][0]["role"]="user";self.assertNotEqual(p.locality.key("alpha",op),k)
        op["input"][1]["content"]=[{"type":"image_url"}];self.assertIsNone(p.locality.key("alpha",op))
        c=cfg(self.a,self.b);c["router"]["prefix_affinity"]=True
        with self.assertRaises(ValueError):ServingPlane(c,("alpha","beta"))
        with patch.dict(os.environ,{"GF_TEST_LOCALITY_KEY":"short"}),self.assertRaises(ValueError):
            ServingPlane(cfg(self.a,self.b),("alpha","beta"))

    def test_actual_gateway_no_client_affinity_control(self):
        import http.client
        import threading
        from gateway import create_server
        from test_serving_integration import hub
        h=hub();self.addCleanup(h.close)
        c=cfg(self.a,self.b)
        c["tenant_policies"]={"team-a":c["tenant_policies"]["alpha"],"team-b":c["tenant_policies"]["beta"]}
        p=ServingPlane(c,h.tenants);self.addCleanup(p.close)
        server=create_server(h,{hashlib.sha256(("token-"+t).encode()).digest():("tenant",t) for t in ("team-a","team-b")},"127.0.0.1",0,serving=p)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            def call(tenant,idem,extra=None):
                conn=http.client.HTTPConnection("127.0.0.1",server.server_port,timeout=5)
                try:
                    body={"model":"model","prompt":PRIVATE_PREFIX,"max_tokens":8,**(extra or {})}
                    conn.request("POST","/v1/completions",json.dumps(body),{"Content-Type":"application/json","Authorization":"Bearer token-"+tenant,"Idempotency-Key":idem})
                    resp=conn.getresponse();return resp.status,json.loads(resp.read())
                finally:conn.close()
            self.assertEqual(call("team-a","one")[0],200)
            self.assertEqual(call("team-a","two")[0],200)
            self.assertEqual(call("team-b","one")[0],200)
            self.assertEqual((len(self.a.posts),len(self.b.posts)),(2,1))
            self.assertEqual(call("team-b","forced",{"preferred_replica":"a"})[0],400)
            self.assertEqual(len(self.rows(p)),2)
        finally:
            server.shutdown();server.server_close();thread.join()

    @unittest.skipUnless(os.environ.get("GPU_FABRIC_TEST_PG_DSN"),"real PostgreSQL DSN absent")
    def test_real_pg_cross_hub_and_cli_warmup(self):
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn:
            p=ServingPlane(cfg(self.a,self.b,warm=True),("alpha","beta"),pg_dsn=dsn)
            q=ServingPlane(cfg(self.a,self.b,warm=True),("alpha","beta"),pg_dsn=dsn)
            try:
                p.router.refresh_health();q.router.refresh_health()
                p.invoke("alpha",request(),"first")
                self.assertEqual(q.locality.preferred(q.ledger,"alpha",q.locality.key("alpha",request())),"a")
                self.assertIsNone(q.locality.preferred(q.ledger,"beta",q.locality.key("beta",request())))
                with tempfile.TemporaryDirectory() as tmp:
                    f=Path(tmp)/"locality.json";f.write_text(json.dumps({"schema":"gf-serving-locality-config-v1","serving_plane":cfg(self.a,self.b,warm=True),"tenant_ids":["alpha","beta"],"pg_dsn_env":"GF_TEST_LOCALITY_DSN"}))
                    env={**os.environ,"GF_TEST_LOCALITY_DSN":dsn}
                    command=[sys.executable,"kv_affinity.py","--config",str(f)]
                    self.assertEqual(subprocess.run(command+["cold","a","--execute"],env=env,capture_output=True).returncode,0)
                    self.assertEqual(self.rows(p),[])
                    result=subprocess.run(command+["warm","a","completion","--execute","--operation-id","2"*32],env=env,input=PUBLIC_PREFIX.encode(),capture_output=True)
                    self.assertEqual(result.returncode,0,result.stderr)
                    self.assertEqual(json.loads(result.stdout)["state"],"request_completed_cache_unverified")
                    self.assertEqual(len(self.a.posts),2)
                    self.assertEqual(subprocess.run(command+["warm","a","completion","--execute","--operation-id","2"*32],env=env,input=PUBLIC_PREFIX.encode(),capture_output=True).returncode,1)
                    self.assertEqual(len(self.a.posts),2)
            finally:q.close();p.close()

if __name__=="__main__":unittest.main()
