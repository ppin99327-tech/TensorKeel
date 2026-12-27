import unittest,tempfile,os,threading,hashlib,json,urllib.request,urllib.error,time
from broker import Broker,Tenant,CPUBackend,BrokerError,describe
from server import create_server
P={"op":"matmul","a":[[1,2],[3,4]],"b":[[5,6],[7,8]]}
def quotas():return {"a":Tenant(2,32,10000000,1000000,100000),"b":Tenant(1,32,10000000,1000000,100000)}
class Test(unittest.TestCase):
    def setUp(self):self.b=Broker(":memory:",quotas(),CPUBackend(),batch_size=3)
    def tearDown(self):self.b.close();self.b.destroy()
    def test_actual_cpu_result(self):
        a=self.b.submit("a",P,"1");z=self.b.submit("b",P,"2")
        self.assertEqual(self.b.run_once(),2);self.assertEqual(self.b.get("a",a)["result"],[[19,22],[43,50]]);self.assertEqual(self.b.get("b",z)["status"],"succeeded")
    def test_weighted_batch(self):
        for i in range(3):
            self.b.submit("a",P,str(i));self.b.submit("b",P,str(i))
        self.assertEqual(self.b.run_once(),3)
        rows=self.b.db.execute("SELECT tenant,COUNT(*) FROM jobs WHERE status='succeeded' GROUP BY tenant").fetchall()
        self.assertEqual(dict(rows),{"a":2,"b":1})
    def test_auth_scope(self):
        a=self.b.submit("a",P,"1");self.assertIsNone(self.b.get("b",a));self.assertFalse(self.b.cancel("b",a))
    def test_idempotency(self):
        a=self.b.submit("a",P,"1");self.assertEqual(a,self.b.submit("a",P,"1"))
        with self.assertRaises(BrokerError):self.b.submit("a",{"op":"matmul","a":[[1]],"b":[[2]]},"1")
    def test_budget(self):
        q={"a":Tenant(1,1,200000,200000,1)}
        b=Broker(":memory:",q,CPUBackend())
        try:
            a=b.submit("a",P,"1")
            with self.assertRaises(BrokerError):b.submit("a",P,"2")
            b.run_once()
            with self.assertRaises(BrokerError):b.submit("a",P,"2")
        finally:b.destroy()
    def test_cancel_releases(self):
        a=self.b.submit("a",P,"1");self.assertTrue(self.b.cancel("a",a));self.assertEqual(self.b.usage("a")["outstanding"],0);self.assertEqual(self.b.usage("a")["daily_normalized_units"],0)
    def test_validation(self):
        for p in [{"op":"exec","a":[], "b":[]},{"op":"matmul","a":[[1,2]],"b":[[1]]},{"op":"matmul","a":[[float('nan')]],"b":[[1]]}]:
            with self.assertRaises(BrokerError):describe(p)
    def test_mix_shapes(self):
        a=self.b.submit("a",P,"1");z=self.b.submit("b",{"op":"matmul","a":[[1]],"b":[[2]]},"2")
        self.assertEqual(self.b.run_once(),1);self.assertEqual(self.b.run_once(),1)
        self.assertEqual(self.b.get("b",z)["result"],[[2]])
    def test_single_executor_and_restart(self):
        with tempfile.TemporaryDirectory() as d:
            path=os.path.join(d,"ledger.db");b=Broker(path,quotas(),CPUBackend())
            jid=b.submit("a",P,"1")
            with self.assertRaises(RuntimeError):Broker(path,quotas(),CPUBackend())
            b.db.execute("UPDATE jobs SET status='running' WHERE id=?",(jid,));b.destroy()
            b=Broker(path,quotas(),CPUBackend());self.assertEqual(b.get("a",jid)["status"],"failed");self.assertEqual(b.run_once(),0);b.destroy()
    def test_http(self):
        token="valid-tenant-test-token";srv=create_server(self.b,{hashlib.sha256(token.encode()).digest():"a"},"127.0.0.1",0)
        t=threading.Thread(target=srv.serve_forever,daemon=True);t.start();base=f"http://127.0.0.1:{srv.server_port}"
        try:
            req=urllib.request.Request(base+"/v1/jobs",data=json.dumps(P).encode(),headers={"Authorization":"Bearer "+token,"Content-Type":"application/json","Idempotency-Key":"1"},method="POST")
            with urllib.request.urlopen(req) as r:jid=json.load(r)["id"]
            self.b.run_once()
            with urllib.request.urlopen(urllib.request.Request(base+"/v1/jobs/"+jid,headers={"Authorization":"Bearer "+token})) as r:self.assertEqual(json.load(r)["result"],[[19,22],[43,50]])
            with self.assertRaises(urllib.error.HTTPError) as e:urllib.request.urlopen(base+"/v1/usage")
            self.assertEqual(e.exception.code,401)
        finally:srv.shutdown();srv.server_close();t.join()
if __name__=="__main__":unittest.main()
