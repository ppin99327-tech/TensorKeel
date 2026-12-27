"""Local deterministic scheduler and authenticated HTTP/engine-fixture tests."""
import hashlib,json,threading,unittest,urllib.request,urllib.error,uuid
from dataclasses import replace
from broker import BrokerError
from gateway import create_server
from hub import Hub,Policy,WorkerPolicy,policy_dict
from inference import VLLMBackend
from worker import Worker,Client

def gpu(i):return "GPU-"+str(uuid.UUID(int=i))
def telemetry(i):return dict(uuid=gpu(i),model="synthetic H100",driver="fixture",mig="Disabled",total_mib=81920,free_mib=10000,temperature_c=50,util_pct=10)
def request(n=64):return {"op":"generate","prompt":"x"*n,"max_tokens":64}
def engine():
    return VLLMBackend("fixed-model","none",1024,16384,tokenize=lambda s:list(s),transport=lambda body:{"choices":[{"text":"fixture","finish_reason":"stop"}],"usage":{"prompt_tokens":len(body["prompt"]),"completion_tokens":1}})
def policy(weight=1,**kw):
    return Policy(weight,1000,500000000,1000000,("llm",),**kw)
def worker(i,**kw):
    return WorkerPolicy("node-"+str(i),gpu(i),"llm",4000000,8,backend="vllm",engine_revision="approved-fixture",max_kv_utilization=.8,kv_capacity_bytes=4000000,**kw)
def cache(f=.1,r=0,w=0):return {"used_fraction":f,"running":r,"waiting":w}
class Dynamic(unittest.TestCase):
    def setUp(self):
        self.now=1000;self.backend=engine()
    def hub(self,tenants,workers):
        h=Hub(":memory:",tenants,workers,estimators={"llm":self.backend.describe,"other":self.backend.describe},clock=lambda:self.now,timeout=10)
        self.addCleanup(h.close);sessions={}
        for k,w in workers.items():
            sid=sessions[k]=str(uuid.uuid4());h.register(k,sid,w.physical_id,telemetry(int(uuid.UUID(w.physical_id[4:]))),cache())
        return h,sessions
    def test_weighted_priority_bounded_units_and_overload(self):
        h,s=self.hub({"high":policy(3,max_running_units=4),"low":policy(1,max_running_units=2,max_pending_units=10)},{"x":worker(1),"y":worker(2)})
        hi=[h.submit("high","llm",request(),"h"+str(i)) for i in range(12)]
        lo=[h.submit("low","llm",request(),"l"+str(i)) for i in range(5)]
        with self.assertRaises(BrokerError):h.submit("low","llm",request(),"overflow")
        self.assertEqual(h.submit("low","llm",request(),"l1"),lo[1])
        with self.assertRaises(BrokerError):h.submit("low","llm",request(192),"too-big")
        lease=h.claim("x",s["x"],"first");ids=[j["id"] for j in lease["jobs"]]
        self.assertEqual(len(ids),3);self.assertEqual(ids[:2],hi[:2]);self.assertIn(lo[0],ids)
        self.assertFalse(h.claim("y",s["y"],"second")["jobs"])
        h.finish("x",s["x"],lease["lease"],[{"id":i,"status":"succeeded","result":{"text":"fixture"}} for i in ids],1)
        self.assertTrue(h.claim("y",s["y"],"third")["jobs"])
    def test_profile_pressure_headroom_and_bounded_fallback(self):
        workers={"hot":worker(1),"cool":worker(2),"other":replace(worker(3),profile="other"),"other-trust":worker(4,trust_domain="different")}
        h,s=self.hub({"a":policy()},workers)
        h.heartbeat("hot",s["hot"],telemetry(1),cache(.55,2,3))
        h.heartbeat("cool",s["cool"],telemetry(2),cache(.10,0,0))
        a=h.submit("a","llm",request(200),"a");b=h.submit("a","llm",request(400),"b")
        self.assertFalse(h.claim("hot",s["hot"],"hot-early")["jobs"])
        self.assertFalse(h.claim("other",s["other"],"wrong-model")["jobs"])
        self.assertFalse(h.claim("other-trust",s["other-trust"],"wrong-domain")["jobs"])
        l=h.claim("cool",s["cool"],"cool");self.assertEqual({j["id"] for j in l["jobs"]},{a,b})
        # Hot worker can serve a small new job while cool engine is leased.
        c=h.submit("a","llm",request(),"c");self.assertEqual(h.claim("hot",s["hot"],"hot-now")["jobs"][0]["id"],c)
    def test_high_backlog_spillover_without_snapshot_or_headroom_violation(self):
        from unittest.mock import patch
        h,s=self.hub({"a":policy()},{"hot":worker(1),"cool":worker(2)})
        h.heartbeat("hot",s["hot"],telemetry(1),cache(.55,2,3))
        for i in range(24):h.submit("a","llm",request(),"backlog"+str(i))
        # Every application lease is <=16 jobs, so no cluster-wide routing
        # snapshot is necessary to prove backlog cannot fit one peer's lease.
        with patch.object(h,"_snapshot",side_effect=AssertionError("unnecessary snapshot")):
            lease=h.claim("hot",s["hot"],"work")
        self.assertTrue(lease["jobs"])
        cap=int(4000000*(.8-.55))
        self.assertLessEqual(sum(self.backend.describe(j["payload"])[1] for j in lease["jobs"]),cap)
        self.assertTrue(h.claim("cool",s["cool"],"rest")["jobs"])
    def test_large_requests_reserved_for_peer_do_not_idle_small_capacity(self):
        h,s=self.hub({"a":policy()},{"hot":worker(1),"cool":worker(2)})
        h.heartbeat("hot",s["hot"],telemetry(1),cache(.7,2,3))
        small=h.submit("a","llm",request(),"small")
        big=h.submit("a","llm",request(1024),"big")
        hot=h.claim("hot",s["hot"],"hot")
        self.assertEqual([j["id"] for j in hot["jobs"]],[small])
        cool=h.claim("cool",s["cool"],"cool")
        self.assertEqual([j["id"] for j in cool["jobs"]],[big])
    def test_capacity_is_projected_and_stale_fails_closed(self):
        h,s=self.hub({"a":policy()},{"w":worker(1)})
        h.heartbeat("w",s["w"],telemetry(1),cache(.75))
        big=h.submit("a","llm",request(512),"big")
        # .05 * 4 MB gives <200 KB of projected pressure headroom.
        self.assertFalse(h.claim("w",s["w"],"1")["jobs"])
        self.now+=1;h.heartbeat("w",s["w"],telemetry(1),None)
        self.assertFalse(h.claim("w",s["w"],"2")["jobs"])
        h.heartbeat("w",s["w"],telemetry(1),cache(.1))
        self.assertEqual(h.claim("w",s["w"],"3")["jobs"][0]["id"],big)
    def test_bounded_deferral_and_legacy_policy_hash(self):
        h,s=self.hub({"a":policy()},{"w":worker(1),"better":worker(2)})
        h.heartbeat("w",s["w"],telemetry(1),cache(.4,1,1))
        j=h.submit("a","llm",request(),"one")
        self.assertFalse(h.claim("w",s["w"],"early")["jobs"])
        self.now+=2
        self.assertEqual(h.claim("w",s["w"],"fallback")["jobs"][0]["id"],j)
        self.assertNotIn("max_pending_units",policy_dict(policy()))
        self.assertNotIn("kv_capacity_bytes",policy_dict(replace(worker(1),kv_capacity_bytes=0)))
    def test_flood_does_not_hide_small_eligible_tenant(self):
        h,s=self.hub({"flood":policy(1000,max_running_units=3),"small":policy()}, {"x":worker(1),"y":worker(2)})
        busy=h.submit("flood","llm",request(),"busy")
        self.assertEqual(h.claim("x",s["x"],"first")["jobs"][0]["id"],busy)
        # 600 lower virtual finish jobs cannot fit the flood tenant's one
        # remaining unit. They must be filtered before the 512-row window.
        for i in range(600):h.submit("flood","llm",request(),"flood"+str(i))
        small=h.submit("small","llm",request(),"small")
        self.assertEqual([j["id"] for j in h.claim("y",s["y"],"second")["jobs"]],[small])
    def test_http_mixed_length_batch_and_overload(self):
        backend=self.backend
        backend.cache_report=lambda:cache(.1)
        h=Hub(":memory:",{"a":policy(2,max_running_units=10,max_pending_units=10),"b":policy(max_pending_units=10)},{"w":worker(1)},estimators={"llm":backend.describe})
        keys={x:"test-secret-token-"+x for x in ("a","b","w","admin")}
        principals={hashlib.sha256(v.encode()).digest():(("worker" if x=="w" else "admin" if x=="admin" else "tenant"),x) for x,v in keys.items()}
        server=create_server(h,principals,"127.0.0.1",0)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        url=f"http://127.0.0.1:{server.server_port}"
        def submit(t,n,id):
            req=urllib.request.Request(url+"/v1/jobs",data=json.dumps({"profile":"llm","payload":request(n)}).encode(),headers={"Authorization":"Bearer "+keys[t],"Content-Type":"application/json","Idempotency-Key":id})
            with urllib.request.urlopen(req,timeout=5) as r:return json.load(r)["id"]
        try:
            w=Worker(Client(url,keys["w"]),backend,gpu(1));w.report=lambda:telemetry(1);w.register()
            a=submit("a",192,"a");b=submit("b",64,"b");c=submit("a",256,"c")
            with self.assertRaises(urllib.error.HTTPError) as err:submit("a",64,"overflow")
            self.assertIn(err.exception.code,(400,429))
            self.assertTrue(w.step())
            for t,j in (("a",a),("b",b),("a",c)):self.assertEqual(h.get(t,j)["result"]["text"],"fixture")
            self.assertTrue(submit("a",64,"after-release"))
        finally:server.shutdown();server.server_close();thread.join();h.close()

    def test_actual_metrics_http_to_worker_admission_fail_closed(self):
        """Actual HTTP transport and scheduler; model/GPU readings are fixtures."""
        from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
        from kv import parse_metrics,validate_kv
        metric={"body":b"vllm:kv_cache_usage_perc{rank=\"a\"} 0.1\n"}
        posts=[]
        class H(BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def do_GET(self):
                if self.path!="/metrics":self.send_error(404);return
                data=metric["body"]
                self.send_response(200);self.send_header("Content-Length",str(len(data)));self.end_headers();self.wfile.write(data)
            def do_POST(self):
                self.send_error(404)
        engine_http=ThreadingHTTPServer(("127.0.0.1",0),H)
        engine_thread=threading.Thread(target=engine_http.serve_forever,daemon=True);engine_thread.start()
        backend=VLLMBackend("fixture","unused",1024,16384,
            tokenize=lambda s:list(s),endpoint=f"http://127.0.0.1:{engine_http.server_port}",
            transport=lambda body:(posts.append(body) or {"choices":[{"text":"fixture","finish_reason":"stop"}],"usage":{"prompt_tokens":len(body["prompt"]),"completion_tokens":1}}))
        h=Hub(":memory:",{"a":policy()},{"w":worker(1)},estimators={"llm":backend.describe})
        keys={k:"test-secret-token-"+k for k in ("a","w")}
        auth={hashlib.sha256(v.encode()).digest():("tenant" if k=="a" else "worker",k) for k,v in keys.items()}
        server=create_server(h,auth,"127.0.0.1",0)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        url=f"http://127.0.0.1:{server.server_port}"
        w=Worker(Client(url,keys["w"]),backend,gpu(1));w.report=lambda:telemetry(1)
        try:
            w.register()
            j=h.submit("a","llm",request(),"pending-on-bad-observation")
            # Each recognized malformed line must invalidate the full scrape,
            # despite the valid low-occupancy first rank.
            bad=(b"vllm:kv_cache_usage_perc{rank=\"b\"} NaN",
                 b"vllm:kv_cache_usage_perc{rank=\"b\"} -0.1",
                 b"vllm:kv_cache_usage_perc{rank=\"b\"} 1.1",
                 b"vllm:kv_cache_usage_perc{rank=\"b\"} .1 1234",
                 b"vllm:num_requests_waiting 0.5",
                 b"vllm:external_prefix_cache_hits_total +Inf",
                 b"vllm:kv_cache_usage_perc{rank=\"b\"} garbage")
            for sample in bad:
                with self.subTest(sample=sample):
                    metric["body"]=b"vllm:kv_cache_usage_perc{rank=\"a\"} 0.1\n"+sample+b"\n"
                    self.assertIsNone(w.cache_report())
                    w.call("heartbeat",{"telemetry":w.report(),"kv_cache":w.cache_report()})
                    self.assertEqual(h.summary()["workers"][0]["block_reason"],"KV telemetry unavailable")
                    self.assertFalse(w.step());self.assertEqual(h.get("a",j)["status"],"queued")
            metric["body"]=b"vllm:kv_cache_usage_perc 0.1\nvllm:gpu_cache_usage_perc 0.95\n"
            self.assertEqual(w.cache_report()["used_fraction"],.95)
            w.call("heartbeat",{"telemetry":w.report(),"kv_cache":w.cache_report()})
            self.assertEqual(h.summary()["workers"][0]["block_reason"],"KV cache occupancy limit")
            self.assertFalse(w.step());self.assertEqual(posts,[])
            metric["body"]=b"vllm:gpu_cache_usage_perc 0.1\nvllm:num_requests_waiting 0\n"
            w.call("heartbeat",{"telemetry":w.report(),"kv_cache":w.cache_report()})
            self.assertTrue(w.step())
            self.assertEqual(h.get("a",j)["result"]["text"],"fixture")
            self.assertEqual(len(posts),1)
            for value in (10**500,float("inf"),float("nan"),True):
                with self.assertRaises(BrokerError):validate_kv({"used_fraction":value})
            for key in ("running","waiting","external_hits"):
                with self.assertRaises(BrokerError):validate_kv({"used_fraction":.1,key:0.5})
        finally:
            server.shutdown();server.server_close();thread.join();h.close()
            engine_http.shutdown();engine_http.server_close();engine_thread.join()

if __name__=="__main__":unittest.main()
