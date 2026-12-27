import unittest,uuid,tempfile,os,hashlib,json,threading,urllib.request,urllib.error
from hub import Hub,Policy,WorkerPolicy
from broker import BrokerError,CPUBackend
from gateway import create_server
from worker import Worker,Client
P={"op":"matmul","a":[[1,2],[3,4]],"b":[[5,6],[7,8]]}
def policies():return {"a":Policy(2,10,10000000,100,("matmul",),30),"b":Policy(1,10,10000000,100,("matmul",),30)}
def workers():return {"x":WorkerPolicy("n1","demo-cpu-x","matmul",10000000,1),"y":WorkerPolicy("n2","demo-cpu-y","matmul",10000000,1)}
class Test(unittest.TestCase):
    def setUp(self):
        self.now=1000;self.h=Hub(":memory:",policies(),workers(),clock=lambda:self.now,timeout=5,max_run=30)
        self.x=str(uuid.uuid4());self.y=str(uuid.uuid4());self.h.register("x",self.x,"demo-cpu-x");self.h.register("y",self.y,"demo-cpu-y")
    def tearDown(self):self.h.close()
    def test_two_worker_unique_dispatch(self):
        j1=self.h.submit("a","matmul",P,"1");j2=self.h.submit("b","matmul",P,"2")
        a=self.h.claim("x",self.x,"p1");b=self.h.claim("y",self.y,"p2");self.assertNotEqual(a["jobs"][0]["id"],b["jobs"][0]["id"])
        self.assertEqual({j1,j2},{a["jobs"][0]["id"],b["jobs"][0]["id"]})
        self.assertEqual(self.h.claim("x",self.x,"p1"),a)
        with self.assertRaises(BrokerError):self.h.claim("x",self.x,"p-new")
    def test_fencing_and_no_retry(self):
        j=self.h.submit("a","matmul",P,"1");a=self.h.claim("x",self.x,"p")
        self.now+=6
        with self.assertRaises(BrokerError):self.h.finish("x",self.x,a["lease"],[{"id":j,"status":"succeeded","result":3}],1)
        self.assertEqual(self.h.get("a",j)["status"],"lost")
        with self.assertRaises(BrokerError):self.h.register("x",str(uuid.uuid4()),"demo-cpu-x")
    def test_result_idempotence_and_metering(self):
        j=self.h.submit("a","matmul",P,"1");a=self.h.claim("x",self.x,"p");self.now+=2
        out=[{"id":j,"status":"succeeded","result":42}]
        self.assertTrue(self.h.finish("x",self.x,a["lease"],out,1.5)["accepted"])
        self.assertTrue(self.h.finish("x",self.x,a["lease"],out,1.5)["duplicate"])
        self.assertEqual(self.h.get("a",j)["seconds"],1.5);self.assertEqual(self.h.get("a",j)["cost"],0)
        self.assertIsNone(self.h.get("b",j))
        with self.assertRaises(BrokerError):self.h.finish("x",self.x,a["lease"],out,1)
    def test_queue_sla(self):
        j=self.h.submit("a","matmul",P,"1");self.now+=31;self.assertEqual(self.h.get("a",j)["status"],"expired")
    def test_wrong_worker_and_result(self):
        j=self.h.submit("a","matmul",P,"1");a=self.h.claim("x",self.x,"p")
        with self.assertRaises(BrokerError):self.h.finish("y",self.y,a["lease"],[{"id":j,"status":"succeeded","result":42}],1)
        with self.assertRaises(BrokerError):self.h.finish("x",self.x,a["lease"],[],1)
    def test_worker_duplicate_rejected(self):
        with self.assertRaises(BrokerError):self.h.register("x",str(uuid.uuid4()),"demo-cpu-x")
        w=workers();w["z"]=w["x"]
        with self.assertRaises(ValueError):Hub(":memory:",policies(),w)
    def test_quota_cancel(self):
        j=self.h.submit("a","matmul",P,"1");self.assertTrue(self.h.cancel("a",j));self.assertEqual(self.h.get("a",j)["status"],"cancelled")
    def test_lease_restored_on_restart(self):
        with tempfile.TemporaryDirectory() as d:
            path=os.path.join(d,"h.db");h=Hub(path,policies(),workers(),clock=lambda:self.now)
            h.register("x",self.x,"demo-cpu-x");j=h.submit("a","matmul",P,"1");b=h.claim("x",self.x,"p");h.close()
            h=Hub(path,policies(),workers(),clock=lambda:self.now)
            try:self.assertEqual(h.claim("x",self.x,"p"),b);self.assertEqual(h.get("a",j)["status"],"running")
            finally:h.close()
class EndToEnd(unittest.TestCase):
    def test_two_cpu_workers_http(self):
        hub=Hub(":memory:",policies(),workers());secrets={x:"test-secret-token-"+x for x in ("x","y","a","admin")}
        principals={hashlib.sha256(v.encode()).digest():("worker" if k in ("x","y") else "tenant" if k=="a" else "admin",k) for k,v in secrets.items()}
        srv=create_server(hub,principals,"127.0.0.1",0);thread=threading.Thread(target=srv.serve_forever,daemon=True);thread.start();url=f"http://127.0.0.1:{srv.server_port}"
        try:
            a=Worker(Client(url,secrets["x"]),CPUBackend(),"demo-cpu-x");b=Worker(Client(url,secrets["y"]),CPUBackend(),"demo-cpu-y");a.register();b.register()
            ids=[]
            for n in ("1","2"):
                req=urllib.request.Request(url+"/v1/jobs",data=json.dumps({"profile":"matmul","payload":P}).encode(),headers={"Authorization":"Bearer "+secrets["a"],"Idempotency-Key":n,"Content-Type":"application/json"},method="POST")
                with urllib.request.urlopen(req) as r:ids.append(json.load(r)["id"])
            self.assertTrue(a.step());self.assertTrue(b.step())
            for jid in ids:self.assertEqual(hub.get("a",jid)["result"],[[19,22],[43,50]])
            with urllib.request.urlopen(urllib.request.Request(url+"/admin/summary",headers={"Authorization":"Bearer "+secrets["admin"]})) as r:self.assertEqual(len(json.load(r)["workers"]),2)
            with self.assertRaises(urllib.error.HTTPError) as e:urllib.request.urlopen(urllib.request.Request(url+"/admin/summary",headers={"Authorization":"Bearer "+secrets["a"]}))
            self.assertEqual(e.exception.code,403)
        finally:srv.shutdown();srv.server_close();thread.join();hub.close()
if __name__=="__main__":unittest.main()
