import unittest,uuid,tempfile,os
from hub import Hub,Policy,WorkerPolicy
from telemetry import parse,validate
from broker import BrokerError
P={"op":"matmul","a":[[2]],"b":[[3]]}
A="GPU-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
B="GPU-bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
def sample(uid,free=1024,temp=65):
    return dict(uuid=uid,model="NVIDIA test fixture",driver="fixture",mig="Disabled",total_mib=4096,free_mib=free,temperature_c=temp,util_pct=12)
def create(db=":memory:",clock=lambda:1000,**kw):
    return Hub(db,{"t":Policy(1,20,10**9,10000,("matmul",))},{"large":WorkerPolicy("big",A,"matmul",800*1024**2,1,backend="cuda"),"small":WorkerPolicy("small",B,"matmul",300*1024**2,1,backend="cuda")},clock=clock,**kw)
class Inventory(unittest.TestCase):
    def setUp(self):
        self.now=1000;self.h=create(clock=lambda:self.now)
        self.a,self.b=str(uuid.uuid4()),str(uuid.uuid4())
    def tearDown(self):self.h.close()
    def enroll(self):
        self.h.register("large",self.a,A,sample(A));self.h.register("small",self.b,B,sample(B))
    def test_parse(self):
        r=parse(f"{A}, NVIDIA test, 555, 4096, 1024, 65, 12, Disabled\n")
        self.assertEqual(r["free_mib"],1024)
        for output in (f"{A}, NVIDIA test, 555, 4096, 1024, 65, 12, Enabled",f"MIG-test, NVIDIA test, 555, 4096, 1024, 65, 12, Disabled"):
            with self.assertRaises((BrokerError,RuntimeError)):parse(output)
        with self.assertRaises(RuntimeError):parse(f"{A}, test, 555, 4096, 1024, 65, 12, Disabled\n{B}, test, 555, 4096, 1024, 65, 12, Disabled")
    def test_best_fit(self):
        self.enroll();j=self.h.submit("t","matmul",P,"x")
        self.assertFalse(self.h.claim("large",self.a,"1")["jobs"])
        l=self.h.claim("small",self.b,"2");self.assertEqual(l["jobs"][0]["id"],j)
        self.assertEqual(self.h.claim("small",self.b,"2"),l)
    def test_bounded_preference(self):
        self.enroll();j=self.h.submit("t","matmul",P,"x");self.now+=3
        self.assertEqual(self.h.claim("large",self.a,"1")["jobs"][0]["id"],j)
    def test_stale_or_invalid_blocks_without_losing_queue(self):
        self.h.register("large",self.a,A,None);j=self.h.submit("t","matmul",P,"x")
        self.assertFalse(self.h.claim("large",self.a,"1")["jobs"])
        self.h.heartbeat("large",self.a,sample(B))
        self.assertFalse(self.h.claim("large",self.a,"2")["jobs"])
        self.h.heartbeat("large",self.a,sample(A,temp=86))
        self.assertFalse(self.h.claim("large",self.a,"3")["jobs"])
        self.h.heartbeat("large",self.a,sample(A,free=256))
        self.assertFalse(self.h.claim("large",self.a,"4")["jobs"])
        self.h.heartbeat("large",self.a,sample(A));self.now+=10
        self.assertEqual(self.h.get("t",j)["status"],"queued")
        self.assertTrue(self.h.claim("large",self.a,"5")["jobs"])
    def test_telemetry_expires_despite_polls(self):
        self.h.register("large",self.a,A,sample(A));self.now+=10
        self.h.claim("large",self.a,"keepalive")
        self.now+=7;j=self.h.submit("t","matmul",P,"x")
        self.assertFalse(self.h.claim("large",self.a,"2")["jobs"])
        self.assertEqual(self.h.get("t",j)["status"],"queued")
        self.h.heartbeat("large",self.a,sample(A))
        self.assertTrue(self.h.claim("large",self.a,"3")["jobs"])
    def test_drain_preserves_inflight_and_audit(self):
        self.h.register("large",self.a,A,sample(A));j=self.h.submit("t","matmul",P,"x");lease=self.h.claim("large",self.a,"1")
        self.h.maintenance("large",True,"planned maintenance");self.h.maintenance("large",True,"retry")
        self.assertEqual(self.h.claim("large",self.a,"1"),lease)
        self.h.finish("large",self.a,lease["lease"],[{"id":j,"status":"succeeded","result":6}],0)
        self.h.submit("t","matmul",P,"y")
        self.assertFalse(self.h.claim("large",self.a,"2")["jobs"])
        self.h.maintenance("large",False,"checked")
        self.assertTrue(self.h.claim("large",self.a,"3")["jobs"])
        self.assertEqual(len(self.h.events()),2)
    def test_quarantine_cannot_resume(self):
        self.h.register("large",self.a,A,sample(A));self.h.submit("t","matmul",P,"x");self.h.claim("large",self.a,"1");self.now+=16
        with self.assertRaises(BrokerError):self.h.maintenance("large",False,"not safe")
    def test_shared_replica_drain(self):
        with tempfile.TemporaryDirectory() as d:
            p=os.path.join(d,"h.db");a=create(p,shared_sqlite_test=True);b=create(p,shared_sqlite_test=True)
            try:
                a.register("large",self.a,A,sample(A));a.submit("t","matmul",P,"x");a.maintenance("large",True,"drain")
                self.assertFalse(b.claim("large",self.a,"1")["jobs"])
                self.assertTrue(b.summary()["workers"][0]["drained"])
                self.assertEqual(b.events()[0]["action"],"drain")
            finally:a.close();b.close()

class TestMaintenanceHTTP(unittest.TestCase):
    def test_admin_only_and_actual_cpu_work(self):
        import hashlib,json,threading,urllib.request,urllib.error
        from gateway import create_server
        from worker import Worker,Client
        from broker import CPUBackend
        p={"t":Policy(1,20,10**9,10000,("matmul",))}
        h=Hub(":memory:",p,{"one":WorkerPolicy("node","demo-cpu-one","matmul",1000000,1)})
        keys={name:"private-test-token-"+name for name in ("admin","tenant","worker","metrics")}
        principals={hashlib.sha256(key.encode()).digest():(name,{"admin":"admin","tenant":"t","worker":"one","metrics":"monitor"}[name]) for name,key in keys.items()}
        s=create_server(h,principals,"127.0.0.1",0);t=threading.Thread(target=s.serve_forever,daemon=True);t.start();url=f"http://127.0.0.1:{s.server_port}"
        def request(path,role,body=None):
            req=urllib.request.Request(url+path,data=json.dumps(body).encode() if body is not None else None,headers={"Authorization":"Bearer "+keys[role],"Content-Type":"application/json","Idempotency-Key":"a"})
            with urllib.request.urlopen(req) as r:return json.load(r)
        try:
            w=Worker(Client(url,keys["worker"]),CPUBackend(),"demo-cpu-one");w.register()
            j=request("/v1/jobs","tenant",{"profile":"matmul","payload":P})["id"]
            body={"worker":"one","drained":True,"reason":"maintenance"}
            for role in ("tenant","worker","metrics"):
                with self.assertRaises(urllib.error.HTTPError) as err:request("/admin/maintenance",role,body)
                self.assertEqual(err.exception.code,403)
            self.assertTrue(request("/admin/maintenance","admin",body)["drained"])
            for role in ("admin","metrics"):
                with urllib.request.urlopen(urllib.request.Request(url+"/admin/metrics",headers={"Authorization":"Bearer "+keys[role]})) as resp:
                    self.assertIn(b"gpu_fabric_queued_jobs 1",resp.read())
            for path in ("/admin/summary","/admin/events"):
                with self.assertRaises(urllib.error.HTTPError) as err:request(path,"metrics")
                self.assertEqual(err.exception.code,403)
            with self.assertRaises(urllib.error.HTTPError) as err:request("/admin/metrics","tenant")
            self.assertEqual(err.exception.code,403)
            self.assertFalse(w.step())
            summary=request("/admin/summary","admin")
            self.assertEqual(summary["queues"][0]["queued"],1)
            self.assertTrue(summary["workers"][0]["drained"])
            self.assertEqual(request("/admin/events","admin")[0]["reason"],"maintenance")
            self.assertFalse(request("/admin/maintenance","admin",{**body,"drained":False})["drained"])
            self.assertTrue(w.step());self.assertEqual(request("/v1/jobs/"+j,"tenant")["result"],[[6]])
        finally:s.shutdown();s.server_close();t.join();h.close()

if __name__=="__main__":unittest.main()
