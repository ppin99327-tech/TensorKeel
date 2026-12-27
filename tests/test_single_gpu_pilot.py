import json,unittest
from unittest.mock import patch
from io import BytesIO
from urllib.error import HTTPError
from single_gpu_pilot import EXPECTED,exact_result,tenant_pilot

class Fixture:
    def __init__(self):self.jobs={};self.keys={};self.denied=0;self.calls=0
    def error(self,code,reason):
        raise HTTPError("http://127.0.0.1",code,reason,{},BytesIO(json.dumps({"error":reason}).encode()))
    def call(self,path,token,body=None,key=None):
        if path=="/admin/summary":return {}
        if path=="/admin/worker-completions":return {"day":1,"completed":{"w":len(self.jobs)}}
        if path=="/v1/usage":return {"tenant":token,"today":[],"quota":{"daily_units":1 if token=="a" else 2}}
        if path=="/v1/jobs":
            if (token,key) in self.keys:return {"id":self.keys[token,key]}
            if token=="a" and any(owner=="a" for owner in self.jobs.values()):self.denied+=1;self.error(400,"tenant quota exceeded")
            jid=str(len(self.jobs)+1);self.jobs[jid]=token;self.keys[token,key]=jid;return {"id":jid}
        jid=path.rsplit("/",1)[-1]
        if self.jobs[jid]!=token:self.error(404,"not found")
        return {"result":EXPECTED,"status":"succeeded"}
class SingleCard(unittest.TestCase):
    def test_numeric_reference(self):
        self.assertTrue(exact_result(EXPECTED))
        self.assertFalse(exact_result([[True,0],[0,0]]))
        self.assertFalse(exact_result([[float("nan"),0],[0,0]]))
        self.assertFalse(exact_result([[0,0],[0,0]]))
    def test_two_tenant_logic_fixture_only(self):
        f=Fixture()
        with patch("single_gpu_pilot.inventory_gate",return_value={"eligible":True,"workers":["w"],"scope":"TEST FIXTURE"}):
            r=tenant_pilot(f,{},"admin","a","b")
        self.assertEqual(r["results"],3);self.assertEqual(f.denied,1);self.assertTrue(r["cross_tenant_denied"])
    def test_duplicate_credentials_and_non_cuda_block(self):
        with self.assertRaises(ValueError):tenant_pilot(Fixture(),{},"a","a","b")
        with patch("single_gpu_pilot.inventory_gate",return_value={"eligible":False,"errors":["not CUDA"]}):
            with self.assertRaises(RuntimeError):tenant_pilot(Fixture(),{},"admin","a","b")

    def test_real_loopback_cpu_http_quota_and_idempotency(self):
        # Deliberate CPU test of API orchestration, never physical CUDA proof.
        import hashlib,threading,time,uuid
        from hub import Hub,Policy,WorkerPolicy
        from gateway import create_server
        from broker import CPUBackend
        from single_gpu_pilot import HTTP
        a,b,admin="tenant-a-test-token","tenant-b-test-token","admin-test-token"
        tenants={"a":Policy(1,8,1000000,1,("matmul",)),"b":Policy(1,8,1000000,2,("matmul",))}
        h=Hub(":memory:",tenants,{"w":WorkerPolicy("n","demo-cpu-1","matmul",1000000,2)})
        keys={hashlib.sha256(tok.encode()).digest():principal for tok,principal in ((a,("tenant","a")),(b,("tenant","b")),(admin,("admin","admin")))}
        s=create_server(h,keys,"127.0.0.1",0);server=threading.Thread(target=s.serve_forever,daemon=True);server.start()
        sess=str(uuid.uuid4());h.register("w",sess,"demo-cpu-1");stop=threading.Event();errors=[]
        def work():
            try:
                while not stop.is_set():
                    batch=h.claim("w",sess,str(uuid.uuid4()))
                    jobs=batch.get("jobs",[])
                    if jobs:
                        results=CPUBackend().batch([j["payload"] for j in jobs])
                        h.finish("w",sess,batch["lease"],[{"id":j["id"],"status":"succeeded","result":r} for j,r in zip(jobs,results)],0.0)
                    else:
                        time.sleep(.03)
            except BaseException as e:errors.append(e)
        t=threading.Thread(target=work);t.start()
        try:
            c=HTTP(f"http://127.0.0.1:{s.server_port}",None)
            with patch("single_gpu_pilot.inventory_gate",return_value={"eligible":True,"workers":["w"],"scope":"REAL CPU HTTP TEST ONLY"}):
                out=tenant_pilot(c,{},admin,a,b,10)
            self.assertEqual(out["results"],3);self.assertEqual(out["coverage"]["completion_delta"],3)
        finally:
            stop.set();t.join(5);s.shutdown();s.server_close();server.join(5);h.close()
        self.assertFalse(errors);self.assertFalse(t.is_alive())
