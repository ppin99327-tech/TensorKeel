"""Integrated versioned model artifacts, authenticated gateway, TLS and locality.

Tiny safetensors and synthetic fixture inference; no real engine, Kubernetes,
GPU or external services. Gate observations are explicitly fixture assertions.
"""
import hashlib
import http.client
import json
import os
from pathlib import Path
import shutil
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from gateway import create_server
from hub import Hub,Policy,WorkerPolicy
from model_admin import ModelAdmin
from model_install import ModelStore
from model_distribution import ArtifactRepository
from serving_admin import ServingAdmin
from serving_plane import ServingPlane
from serving_controller import replica_identity
from serving_lifecycle import plan_service
from test_model_install import fixture,safetensors
from test_serving_lifecycle import fixture as lifecycle
from test_serving_engines import Fixture

PREFIX="Synthetic enterprise model request with fixed public prefix. "*8
SECRET="f1"*32

@unittest.skipUnless(shutil.which("openssl"),"openssl required for loopback TLS fixture")
class EnterpriseModelFlow(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.stage,self.src,self.repo,self.cache=[self.root/k for k in ("stage","source","repo","cache")]
        for p in (self.stage,self.src,self.repo,self.cache):p.mkdir()
        self.addCleanup(self.permissions)
        fixture(self.stage/"blue","reviewed-model")
        fixture(self.stage/"green","reviewed-model")
        safetensors(self.stage/"green/model/model.safetensors",data=b"\1\2\3\4")
        store=ModelStore(self.stage,self.src)
        self.records={v:store.plan({"stage_id":v}) for v in ("blue","green")}
        self.specs={}
        for v,r in self.records.items():
            s=lifecycle(2,1);s["profile"]=r["profile"]
            s["artifact"].update(id=r["artifact_id"],manifest_sha256=r["manifest_sha256"],review_sha256=r["review_sha256"])
            self.specs[v]=s
        self.key=self.root/"tls-key.pem";self.cert=self.root/"tls-cert.pem"
        subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-keyout",str(self.key),"-out",str(self.cert),"-days","1","-subj","/CN=localhost","-addext","subjectAltName=DNS:localhost"],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        tls=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER);tls.load_cert_chain(self.cert,self.key)
        self.blue=Fixture("fixture-blue",tls=tls);self.green=Fixture("fixture-green",tls=tls)
        self.addCleanup(self.blue.close);self.addCleanup(self.green.close)
        def rs(f,host="localhost",**kw):
            return f.spec("reviewed-model",endpoint=f"https://{host}:{f.server.server_port}",connect_ip="127.0.0.1",ca_file=str(self.cert),queue_metrics={"running":"fixture_running","waiting":"fixture_waiting"},**kw)
        self.cfg={"schema":"gf-serving-plane-v1","router":{"replicas":{"blue":rs(self.blue),"green":rs(self.green,tenant="beta"),"invalid-cert":rs(self.green,host="wrong.invalid",tenant="beta")},"health_ttl_seconds":2},
            "model_limits":{"reviewed-model":{"context_tokens":4096,"max_output_tokens":64,"max_input_bytes":16384,"max_batch":1,"max_inflight":16}},
            "tenant_policies":{t:{"models":["reviewed-model"],"daily_tokens":1000000,"minute_requests":100,"max_inflight":4,"daily_requests":100} for t in ("alpha","beta")},
            "managed_replicas":{"blue":{"identity_sha256":replica_identity(self.specs["blue"],"r000"),"controller_id":"controller-blue"},"green":{"identity_sha256":replica_identity(self.specs["green"],"r000"),"controller_id":"controller-green"},"invalid-cert":{"identity_sha256":"f"*64,"controller_id":"controller-tls"}},
            "kv_affinity":{"secret_env":"TEST_ENTERPRISE_LOCALITY","ttl_seconds":15,"max_entries":16,"max_tenant_entries":8,"prefix_bytes":128,"warmup_replicas":{"green":[hashlib.sha256(PREFIX.encode()).hexdigest()]}}}
        op=patch.dict(os.environ,{"TEST_ENTERPRISE_LOCALITY":SECRET});op.start();self.addCleanup(op.stop)
        self.hub=Hub(":memory:",{t:Policy(1,100,10**8,10000,("matmul",)) for t in ("alpha","beta")},{"cpu":WorkerPolicy("node","demo-cpu-1","matmul",1<<20,1)})
        self.addCleanup(self.hub.close)
        self.plane=ServingPlane(self.cfg,self.hub.tenants);self.addCleanup(self.plane.close)
        self.admin=ModelAdmin(store,self.hub.model_audit,str(self.repo),str(self.cache));self.addCleanup(self.admin.stop,10)
        self.serving_admin=ServingAdmin(self.plane.ledger,self.specs)
        self.tokens={t:"local-fixture-"+t for t in ("alpha","beta","admin")}
        self.gateway=create_server(self.hub,{hashlib.sha256(tok.encode()).digest():("admin" if t=="admin" else "tenant",t) for t,tok in self.tokens.items()},"127.0.0.1",0,serving=self.plane,model_admin=self.admin,serving_admin=self.serving_admin)
        self.thread=threading.Thread(target=self.gateway.serve_forever,daemon=True);self.thread.start()
        self.addCleanup(self.gateway.server_close);self.addCleanup(self.thread.join);self.addCleanup(self.gateway.shutdown)
    def permissions(self):
        for base,_,_ in os.walk(self.root):os.chmod(base,0o700)
    def request(self,path,tenant="admin",body=None,idem=None):
        h={"Authorization":"Bearer "+self.tokens[tenant]}
        if body is not None:h["Content-Type"]="application/json"
        if idem:h["Idempotency-Key"]=idem
        c=http.client.HTTPConnection("127.0.0.1",self.gateway.server_port,timeout=8)
        try:
            c.request("GET" if body is None else "POST",path,None if body is None else json.dumps(body),h)
            r=c.getresponse();raw=r.read()
            return r.status,raw.decode() if (r.getheader("Content-Type") or "").startswith("text/event-stream") else json.loads(raw)
        finally:c.close()
    def task(self,action,spec):
        status,r=self.request("/admin/model-center",body={"action":action,"spec":spec})
        self.assertEqual(status,202,(action,r))
        end=time.monotonic()+8
        while time.monotonic()<end:
            job=self.request("/admin/model-center")[1]["job"]
            if job["id"]==r["id"] and job["status"]!="running":return job
            time.sleep(.025)
        self.fail("model task timeout")
    def action(self,rid,verb,aid,**evidence):
        gate=self.plane.gate_status(rid)
        plan=plan_service(self.specs[rid])["plan_sha256"] if rid in self.specs else "c"*64
        a={"action_id":aid,"fence":gate["fence"]+1,"verb":verb,"replica":rid,"identity_sha256":gate["identity_sha256"],"plan_sha256":plan,"expected_revision":gate["revision"],"controller_id":gate["controller_id"]}
        if verb!="deny":a["evidence"]={"observed_at":time.time(),"identity_sha256":gate["identity_sha256"],"plan_sha256":plan,"kubernetes_ready":True,"private_service":True,**evidence}
        return a
    def gate(self,rid,verb,aid,**ev):return self.plane.gate(self.action(rid,verb,aid,**ev))
    def infer(self,tenant,idem,**kw):
        return self.request("/v1/completions",tenant,{"model":"reviewed-model","prompt":PREFIX,"max_tokens":8,**kw},idem)
    def usage(self,t):return self.request("/v1/serving/usage",t)[1]["recent"]
    def hints(self):
        with self.plane.ledger.tx():return [dict(r) for r in self.plane.ledger.db.execute("SELECT * FROM gf_serving_locality_hint").fetchall()]

    def test_reviewed_artifact_canary_rollback_receipt_and_cache_chain(self):
        # Actual authenticated model installation/distribution of distinct weights.
        self.assertNotEqual(self.records["blue"]["artifact_id"],self.records["green"]["artifact_id"])
        self.assertEqual(self.request("/admin/model-center","alpha",{"action":"list","spec":{}})[0],403)
        for v in ("blue","green"):
            plan=self.task("plan",{"stage_id":v})["result"]
            installed=self.task("install",{"spec":{"stage_id":v},"expected_plan_sha256":plan["plan_sha256"]})
            self.assertEqual(installed["status"],"succeeded")
            aid=installed["result"]["artifact_id"]
            self.assertEqual(aid,self.records[v]["artifact_id"])
            for op in ("publish","fetch"):self.assertEqual(self.task(op,{"artifact_id":aid})["status"],"succeeded")
            self.assertTrue(ArtifactRepository(self.cache).verify(aid)["verified"])
        # Desired-state plan versions and rollback. None authorizes live router mutation.
        def change(verb,**kw):return self.request("/admin/serving/plan",body={"action":verb,"id":"model-service",**kw})
        _,v1=change("create",template="blue",expected_generation=0)
        _,v2=change("change",template="green",expected_generation=1)
        self.assertTrue(any(a["action"]=="replace" and a["requires_router_drain"] for a in v2["plan"]["actions"]))
        self.assertTrue(all(not a["router_activation_authorized"] for a in v2["plan"]["actions"]))
        self.assertEqual(v1["generation"],1);self.assertEqual(v2["generation"],2)
        self.assertEqual(change("rollback",generation=1,expected_generation=1)[0],409)
        _,v3=change("rollback",generation=1,expected_generation=2)
        self.assertEqual(v3["generation"],3);self.assertEqual(v3["plan"]["spec"]["artifact"]["id"],self.records["blue"]["artifact_id"])
        # Admission: both artifacts initially inactive; candidate TLS/SNI and
        # stale observation are refused. Actual HTTP endpoint identity checked.
        self.assertEqual(self.infer("alpha","closed")[0],503)
        self.assertEqual(self.gate("invalid-cert","activate","bad-cert")["outcome"],"rejected")
        self.assertEqual(self.gate("green","activate","stale",observed_at=time.time()-60)["outcome"],"rejected")
        self.assertEqual(self.gate("blue","activate","blue-start")["outcome"],"confirmed")
        self.assertEqual(self.infer("alpha","one")[0],200)
        self.assertEqual(self.infer("beta","one")[0],200)  # idempotency scoped by tenant
        self.assertEqual(self.infer("alpha","one")[0],409)
        self.assertEqual(len(self.blue.posts),2)
        # Explicitly beta-dedicated green canary. Bounded operator warmup.
        self.assertEqual(self.gate("green","activate","green-start")["outcome"],"confirmed")
        warmed=self.plane.warm_locality("green","completion",PREFIX,"a"*32)
        self.assertEqual(warmed["state"],"request_completed_cache_unverified")
        self.assertEqual(self.infer("beta","green-canary")[0],200)
        self.assertEqual(self.infer("alpha","alpha-blue")[0],200)
        self.assertEqual(len(self.green.posts),2);self.assertEqual(len(self.blue.posts),3)
        # Existing affinity never supersedes observed queue load.
        self.green.waiting=4;self.plane.router.refresh_health()
        self.assertEqual(self.infer("beta","pressure-fallback")[0],200)
        self.assertEqual(len(self.blue.posts),4)
        self.green.waiting=0;self.blue.waiting=4;self.plane.router.refresh_health()
        # Partial candidate stream does not produce success, fallback or replay.
        self.green.mode="partial"
        before=(len(self.blue.posts),len(self.green.posts))
        status,body=self.infer("beta","partial",stream=True,stream_options={"include_usage":True})
        self.assertEqual(status,200);self.assertNotIn("[DONE]",body)
        self.assertEqual((len(self.blue.posts),len(self.green.posts)),(before[0],before[1]+1))
        receipt=next(r for r in self.usage("beta") if r["state"]=="uncertain")
        self.assertEqual(receipt["replica"],"green");self.assertEqual(receipt["charged"],4096)
        self.assertTrue(all(r["tenant"]=="alpha" for r in self.usage("alpha")))
        self.assertNotIn(receipt["id"],json.dumps(self.usage("alpha")))
        self.assertFalse(any(r["replica"]=="green" for r in self.hints()))
        # Rollback drains candidate and refuses stop with ambiguous spend,
        # then resumes known blue after explicit fixture stop reconciliation.
        self.assertEqual(self.gate("green","deny","rollback-deny")["outcome"],"confirmed")
        self.assertEqual(self.gate("green","stop","rollback-held",observed_stopped=True)["outcome"],"rejected")
        self.assertEqual(self.request("/admin/serving/reconcile","beta",{"id":receipt["id"],"confirmed":True,"reason":"fixture"})[0],403)
        self.assertEqual(self.request("/admin/serving/reconcile","admin",{"id":receipt["id"],"confirmed":True,"reason":"fixture explicitly stopped"})[0],200)
        self.green.health=False;self.blue.waiting=0;self.plane.router.refresh_health()
        self.assertEqual(self.gate("green","stop","rollback-stop",observed_stopped=True)["outcome"],"confirmed")
        self.assertEqual(self.infer("beta","after-rollback")[0],200)
        self.assertEqual(len(self.green.posts),before[1]+1)
        self.assertEqual(self.plane.gate_status("green")["state"],"inactive")
        self.assertTrue(all(r["tenant"]=="beta" for r in self.usage("beta")))
        combined=json.dumps(self.usage("beta")+self.usage("alpha")+self.hints())
        self.assertNotIn(PREFIX,combined);self.assertNotIn(SECRET,combined)
        self.assertTrue(any(e["action"]=="model_fetch_succeeded" for e in self.hub.events()))

    def test_busy_health_probe_never_activates_cached_healthy_candidate(self):
        self.plane.router.refresh_health()
        self.assertTrue(next(r for r in self.plane.router.status() if r["id"]=="green")["healthy"])
        self.green.health=False
        # Simulate another health refresh already in progress. Cached healthy
        # status must not be accepted as a fresh activation witness.
        self.plane.router.probe_lock.acquire()
        try:
            self.assertEqual(self.gate("green","activate","busy-probe")["outcome"],"rejected")
        finally:self.plane.router.probe_lock.release()
        self.assertEqual(self.gate("green","activate","failed-fresh-probe")["outcome"],"rejected")
        self.assertEqual(self.plane.gate_status("green")["state"],"inactive")
        self.assertEqual(len(self.green.posts),0)
        self.green.health=True
        self.assertEqual(self.gate("green","activate","fresh-good")["outcome"],"confirmed")
        # Freshness expiry with no available probe: reject before dispatch,
        # even though this managed gate remains active.
        with self.plane.router.lock:
            self.plane.router.stats["green"]["checked"]=time.monotonic()-10
        self.green.health=False
        self.plane.router.probe_lock.acquire()
        try:
            self.assertEqual(self.infer("beta","expired-health")[0],503)
        finally:self.plane.router.probe_lock.release()
        rows=self.usage("beta")
        self.assertEqual(len(rows),1);self.assertEqual(rows[0]["state"],"rejected");self.assertEqual(rows[0]["charged"],0)
        self.assertEqual(len(self.green.posts),0)
