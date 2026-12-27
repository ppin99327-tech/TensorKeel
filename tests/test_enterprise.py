import unittest,threading,json,urllib.request,urllib.error,hashlib,time,ssl,tempfile,subprocess,os,uuid,shutil
from hub import Hub,Policy,WorkerPolicy,OrgPolicy
from broker import BrokerError
from inference import VLLMBackend
from gateway import create_server,tls_context,auth_config
from worker import Worker,Client
from unittest.mock import patch
A="GPU-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
P={"op":"generate","prompt":"hi","max_tokens":4,"stream":True}
def sample():return dict(uuid=A,model="GPU synthetic-only fixture",driver="simulated",mig="Disabled",total_mib=81920,free_mib=70000,temperature_c=60,util_pct=10)
class TestSSE(unittest.TestCase):
    def test_real_gateway_streaming_and_tenant_scopes(self):
        gate=threading.Event()
        def model(body):
            self.assertTrue(body["stream"]);self.assertTrue(body["stream_options"]["include_usage"])
            yield {"choices":[{"text":"first","finish_reason":None}]}
            if not gate.wait(5):raise RuntimeError("client did not observe streaming")
            yield {"choices":[{"text":" second","finish_reason":"stop"}]}
            yield {"choices":[],"usage":{"prompt_tokens":2,"completion_tokens":2}}
            yield "[DONE]"
        b=VLLMBackend("fixed-model","none",1024,128,tokenize=lambda x:list(map(ord,x)),stream_transport=model)
        t={k:Policy(1,10,1000000,100,("llm",),routing_mode="cost_sla") for k in ("a","b")}
        h=Hub(":memory:",t,{"w":WorkerPolicy("n",A,"llm",1000000,1,backend="vllm",engine_revision="fixture")},estimators={"llm":b.describe})
        roles={"worker":("worker","w"),"submit":("tenant_submit","a"),"read":("tenant_read","a"),"other":("tenant_read","b"),"viewer":("viewer","auditor"),"operator":("operator","operator-alice")}
        keys={k:"test-secret-token-"+k for k in roles};principals={hashlib.sha256(keys[k].encode()).digest():v for k,v in roles.items()}
        s=create_server(h,principals,"127.0.0.1",0);th=threading.Thread(target=s.serve_forever,daemon=True);th.start();url=f"http://127.0.0.1:{s.server_port}"
        def req(role,path,body=None):
            return urllib.request.urlopen(urllib.request.Request(url+path,data=json.dumps(body).encode() if body is not None else None,headers={"Authorization":"Bearer "+keys[role],"Content-Type":"application/json","Idempotency-Key":"one"}),timeout=7)
        try:
            w=Worker(Client(url,keys["worker"]),b,A);w.report=sample;w.register()
            with req("submit","/v1/jobs",{"profile":"llm","payload":P}) as r:j=json.load(r)["id"]
            for role,path,body,code in (("submit","/v1/jobs/"+j,None,403),("read","/v1/jobs",{"profile":"llm","payload":P},403),("other","/v1/jobs/"+j+"/events",None,404),("viewer","/admin/maintenance",{"worker":"w","drained":True,"reason":"no"},403)):
                with self.assertRaises(urllib.error.HTTPError) as e:req(role,path,body)
                self.assertEqual(e.exception.code,code)
            calc=threading.Thread(target=w.step,daemon=True);calc.start()
            with req("read","/v1/jobs/"+j+"/events") as r:
                seen=[]
                for _ in range(10):
                    line=r.readline().decode();seen.append(line)
                    if "first" in line:break
                self.assertIn("first","".join(seen));self.assertTrue(calc.is_alive())
                gate.set();tail=r.read().decode()
                self.assertIn("second",tail);self.assertIn('"status": "succeeded"',tail)
            calc.join(timeout=5);self.assertFalse(calc.is_alive())
            with req("read","/v1/usage") as r:self.assertEqual(json.load(r)["llm_usage"]["completion_tokens"],2)
            with req("viewer","/admin/llm-metrics") as r:
                metrics=json.load(r);self.assertEqual(metrics[0]["completion_tokens"],2);self.assertEqual(metrics[0]["ttft_samples"],1)
            with req("operator","/admin/maintenance",{"worker":"w","drained":True,"reason":"checked"}) as r:self.assertTrue(json.load(r)["drained"])
            with req("viewer","/admin/events") as r:self.assertEqual(json.load(r)[0]["actor"],"operator-alice")
            with req("read","/v1/jobs/"+j+"/events?after=1") as r:replay=r.read().decode();self.assertNotIn('"text": "first"',replay);self.assertIn("second",replay)
        finally:gate.set();s.shutdown();s.server_close();th.join();h.close()
    def test_event_fence_idempotency_ttl(self):
        b=VLLMBackend("m","none",1024,128,tokenize=lambda x:list(map(ord,x)),stream_transport=lambda _:[])
        now=[1000];h=Hub(":memory:",{"a":Policy(1,10,1000000,100,("llm",),result_retention_seconds=2)},{"w":WorkerPolicy("n",A,"llm",1000000,1,backend="vllm")},estimators={"llm":b.describe},clock=lambda:now[0])
        try:
            sess=str(uuid.uuid4());h.register("w",sess,A,sample());j=h.submit("a","llm",P,"test");l=h.claim("w",sess,"poll")
            self.assertTrue(h.append_event("w",sess,l["lease"],j,1,"a")["accepted"])
            self.assertTrue(h.append_event("w",sess,l["lease"],j,1,"a")["duplicate"])
            for seq,text in ((1,"b"),(3,"c")):
                with self.assertRaises(BrokerError):h.append_event("w",sess,l["lease"],j,seq,text)
            now[0]+=1;h.finish("w",sess,l["lease"],[{"id":j,"status":"succeeded","result":{"text":"a"}}],1)
            with self.assertRaises(BrokerError):h.append_event("w",sess,l["lease"],j,2,"late")
            self.assertEqual(h.stream_events("a",j)["events"][0]["content"],"a");self.assertIsNone(h.stream_events("b",j))
            now[0]+=3;self.assertTrue(h.stream_events("a",j)["expired"]);self.assertFalse(h.stream_events("a",j)["events"])
        finally:h.close()
    def test_model_requires_done_and_partial_worker_isolation(self):
        b=VLLMBackend("m","none",1024,128,tokenize=lambda s:list(map(ord,s)),stream_transport=lambda body:[{"choices":[{"text":"partial"}]}])
        with self.assertRaises(RuntimeError):b.stream_one(P,lambda x:None)
        v=b.batch_with_events([P,P],lambda i,x:None);self.assertTrue(all(isinstance(x,Exception) for x in v))
class Organization(unittest.TestCase):
    def test_group_limits_across_tenants(self):
        t={name:Policy(1,10,1000000,100,("matmul",),organization="division") for name in ("a","b")}
        w={k:WorkerPolicy(k,"demo-cpu-"+k,"matmul",1000000,4) for k in ("x","y")}
        h=Hub(":memory:",t,w,organizations={"division":OrgPolicy(2,1,1000000,100)})
        p={"op":"matmul","a":[[2]],"b":[[3]]}
        try:
            x,y=str(uuid.uuid4()),str(uuid.uuid4());h.register("x",x,"demo-cpu-x");h.register("y",y,"demo-cpu-y")
            j=h.submit("a","matmul",p,"a");h.submit("b","matmul",p,"b")
            with self.assertRaises(BrokerError):h.submit("a","matmul",p,"extra")
            r=h.claim("x",x,"1");self.assertEqual(len(r["jobs"]),1);self.assertFalse(h.claim("y",y,"2")["jobs"])
            h.finish("x",x,r["lease"],[{"id":r["jobs"][0]["id"],"status":"succeeded","result":6}],0)
            self.assertEqual(len(h.claim("y",y,"3")["jobs"]),1);self.assertEqual(h.summary()["organizations"][0]["running"],1)
        finally:h.close()
@unittest.skipUnless(shutil.which("openssl"),"openssl unavailable")
class TLS(unittest.TestCase):
    def test_verified_https_and_client_worker(self):
        with tempfile.TemporaryDirectory() as d:
            cert,key=os.path.join(d,"cert.pem"),os.path.join(d,"key.pem")
            subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-keyout",key,"-out",cert,"-days","1","-subj","/CN=localhost","-addext","subjectAltName=DNS:localhost,IP:127.0.0.1"],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,check=True)
            h=Hub(":memory:",{"t":Policy(1,10,1000000,100,("matmul",))},{"w":WorkerPolicy("n","demo-cpu-w","matmul",1000000,1)})
            secret="test-long-worker-secret";s=create_server(h,{hashlib.sha256(secret.encode()).digest():("worker","w")},"127.0.0.1",0,tls_context(cert,key));th=threading.Thread(target=s.serve_forever,daemon=True);th.start()
            try:
                url=f"https://127.0.0.1:{s.server_port}"
                with urllib.request.urlopen(url+"/readyz",context=ssl.create_default_context(cafile=cert)) as r:self.assertTrue(json.load(r)["ready"])
                with self.assertRaises(urllib.error.URLError):urllib.request.urlopen(url+"/readyz",context=ssl.create_default_context())
                self.assertEqual(Client(url,secret,ca_file=cert).post("/worker/register",{"session":str(uuid.uuid4()),"physical_id":"demo-cpu-w"})["state"],"ready")
            finally:s.shutdown();s.server_close();th.join();h.close()

class History(unittest.TestCase):
    def test_shared_snapshot_once_per_minute_and_coverage(self):
        with tempfile.TemporaryDirectory() as d:
            path=os.path.join(d,"db");clock=[1000.0]
            t={"a":Policy(1,10,1000000,100,("matmul",))}
            w={"w":WorkerPolicy("n",A,"matmul",1000000,1,backend="cuda")}
            h1=Hub(path,t,w,clock=lambda:clock[0],shared_sqlite_test=True);h2=Hub(path,t,w,clock=lambda:clock[0],shared_sqlite_test=True)
            try:
                ss=str(uuid.uuid4());h1.register("w",ss,A,sample());self.assertTrue(h1.record_monitor());self.assertFalse(h2.record_monitor())
                row=h2.monitor_history("__cluster__",1)[0];self.assertEqual(row["telemetry_count"],1);self.assertEqual(row["online"],1);self.assertEqual(row["free_mib"],70000)
                clock[0]+=60;self.assertTrue(h2.record_monitor());history=h1.monitor_history("n",1);self.assertEqual(len(history),2)
                self.assertEqual(history[-1]["telemetry_count"],0);self.assertIsNone(history[-1]["free_mib"])
            finally:h1.close();h2.close()

if __name__=="__main__":unittest.main()
