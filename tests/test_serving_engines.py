"""Actual private HTTP engines on loopback; synthetic outputs, no model/GPU."""
import json,math,threading,time,unittest,ssl,tempfile,subprocess,shutil,base64,struct,zlib
from pathlib import Path
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from serving_engines import ServingRouter,RouterError,validate_inline_image,VISION_MAX_IMAGE_BYTES

class Fixture:
    def __init__(self,model="fixture",queued=0,running=0,tls=None):
        self.model=model;self.waiting=queued;self.running=running;self.posts=[];self.gets=[]
        self.mode="normal";self.health=True;self.usage=True;self.delay=0
        owner=self
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*_):pass
            def send_json(self,v,code=200):
                data=json.dumps(v).encode();self.send_response(code);self.send_header("Content-Type","application/json");self.send_header("Content-Length",str(len(data)));self.end_headers();self.wfile.write(data)
            def do_GET(self):
                owner.gets.append(self.path)
                if self.path in ("/health","/healthz","/readyz"):self.send_json({},200 if owner.health else 503)
                elif self.path=="/v1/models":self.send_json({"data":[{"id":owner.model}]})
                elif self.path=="/metrics":
                    raw=(f'fixture_running{{rank="0"}} {owner.running}\nfixture_waiting{{rank="0"}} {owner.waiting}\n').encode()
                    self.send_response(200);self.send_header("Content-Type","text/plain");self.send_header("Content-Length",str(len(raw)));self.end_headers();self.wfile.write(raw)
                else:self.send_json({},404)
            def do_POST(self):
                req=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                owner.posts.append((self.path,req,self.headers.get("Authorization")))
                if owner.delay:time.sleep(owner.delay)
                try:
                    if owner.mode=="redirect":
                        self.send_response(302);self.send_header("Location","http://127.0.0.1:"+str(owner.server.server_port)+"/redirected");self.end_headers();return
                    if owner.mode=="rejected":self.send_json({},503);return
                    if owner.mode=="wrong_model":self.send_json({"model":"wrong","choices":[{"text":"bad","finish_reason":"stop"}]});return
                    usage={"prompt_tokens":6,"completion_tokens":2,"total_tokens":8} if owner.usage else None
                    if owner.mode=="bad_usage":usage={"prompt_tokens":True,"completion_tokens":2,"total_tokens":3}
                    if self.path in ("/v1/completions","/v1/chat/completions"):
                        if req.get("stream"):
                            chat=self.path.endswith("chat/completions")
                            choice={"index":0,"delta":{"content":"hello"}} if chat else {"index":0,"text":"hello"}
                            end={"index":0,"delta":{},"finish_reason":"stop"} if chat else {"index":0,"text":"","finish_reason":"stop"}
                            events=[{"model":owner.model,"choices":[choice]},{"model":owner.model,"choices":[end]},{"choices":[],"usage":usage}]
                            if owner.mode=="early_usage":
                                events[0]["usage"]=usage;events=events[:2]
                            data=b"".join(b"data: "+json.dumps(e).encode()+b"\r\n\r\n" for e in events)
                            if owner.mode!="partial":data+=b"data: [DONE]\n\n"
                            self.send_response(200);self.send_header("Content-Type","text/event-stream");self.send_header("Content-Length",str(len(data)));self.end_headers()
                            if owner.mode=="trickle":
                                for byte in data:
                                    self.wfile.write(bytes([byte]));self.wfile.flush();time.sleep(.03)
                            else:self.wfile.write(data);self.wfile.flush()
                            return
                        choice={"message":{"role":"assistant","content":"fixture"},"finish_reason":"stop"} if self.path.endswith("chat/completions") else {"text":"fixture","finish_reason":"stop"}
                        self.send_json({"model":owner.model,"choices":[choice],"usage":usage})
                    elif self.path=="/v1/embeddings":
                        self.send_json({"model":owner.model,"data":[{"index":i,"embedding":[float(i),.5]} for i in reversed(range(len(req["input"])))],"usage":{"prompt_tokens":6,"total_tokens":6}})
                    elif self.path in ("/v1/rerank","/rerank","/reranking"):
                        self.send_json({"results":[{"index":i,"relevance_score":1.0-i/10} for i in range(req["top_n"])],"usage":{"total_tokens":6}})
                    else:self.send_json({},404)
                except (BrokenPipeError,ConnectionResetError):pass
        self.server=ThreadingHTTPServer(("127.0.0.1",0),Handler)
        if tls:self.server.socket=tls.wrap_socket(self.server.socket,server_side=True)
        self.thread=threading.Thread(target=self.server.serve_forever);self.thread.start()
    def spec(self,alias,engine="vllm",**kw):
        return {"engine":engine,"model":alias,"upstream_model":self.model,"endpoint":f"http://127.0.0.1:{self.server.server_port}","capabilities":["completion","chat","embedding","rerank"],"max_inflight":4,"max_context":4096,**kw}
    def close(self):self.server.shutdown();self.server.server_close();self.thread.join()

def completion(alias="model",stream=False):return {"operation":"completion","model":alias,"input":"A stable fairly long prompt for scoped affinity verification.","max_tokens":8,"stream":stream}
def chat(alias="model",stream=False):return {"operation":"chat","model":alias,"input":[{"role":"system","content":"fixture"},{"role":"user","content":"hello"}],"max_tokens":8,"stream":stream}
class Engines(unittest.TestCase):
    def fixture(self,*args,**kw):
        f=Fixture(*args,**kw);self.addCleanup(f.close);return f
    def test_actual_four_engine_adapters_and_usage(self):
        fs={engine:self.fixture(model="upstream-"+engine) for engine in ("vllm","sglang","llama_cpp","openai")}
        router=ServingRouter({"replicas":{engine:f.spec(engine,engine,token_env="ENGINE_TOKEN",rerank_path="/rerank" if engine=="sglang" else "/v1/rerank") for engine,f in fs.items()}},env={"ENGINE_TOKEN":"fixture-secret"})
        self.assertTrue(all(s["healthy"] for s in router.refresh_health()))
        for engine,f in fs.items():
            for req in (completion(engine),chat(engine)):
                result=router.execute("tenant",req)
                self.assertEqual(result["text"],"fixture");self.assertEqual(result["model"],engine);self.assertEqual(result["usage"],{"input_tokens":6,"output_tokens":2})
            emb=router.execute("tenant",{"model":engine,"operation":"embedding","input":["a","b"],"stream":False})
            self.assertEqual(emb["embeddings"],[[0.0,.5],[1.0,.5]])
            ranked=router.execute("tenant",{"model":engine,"operation":"rerank","input":{"query":"x","documents":["a","b"],"top_n":1},"stream":False})
            self.assertEqual(ranked["results"],[{"index":0,"relevance_score":1.0}])
            self.assertTrue(all(p[1]["model"]==f.model and p[2]=="Bearer fixture-secret" for p in f.posts))
        self.assertNotIn("fixture-secret",json.dumps(router.status()))
        self.assertTrue(all(x["local_inflight"]==0 for x in router.status()))
    def test_queue_pressure_fresh_health_capacity_and_tenant_bound(self):
        hot=self.fixture("hot",queued=3,running=1);cool=self.fixture("cool")
        metrics={"running":"fixture_running","waiting":"fixture_waiting"}
        router=ServingRouter({"replicas":{"hot":hot.spec("model",queue_metrics=metrics),"cool":cool.spec("model",queue_metrics=metrics,max_inflight=1)}, "tenant_max_inflight":{"a":1}})
        self.assertEqual(router.replica_limits,{"hot":4,"cool":1})
        router.refresh_health()
        first=router.reserve("a",completion());self.assertEqual(first.replica_id,"cool")
        with self.assertRaises(RouterError) as e:router.reserve("a",completion())
        self.assertEqual(e.exception.status,429);self.assertFalse(e.exception.dispatched)
        second=router.reserve("b",completion());self.assertEqual(second.replica_id,"hot")
        router.release(first);router.release(second)
        cool.health=False;router.refresh_health()
        l=router.reserve("a",completion());self.assertEqual(l.replica_id,"hot");router.release(l)
        hot.health=False;router.refresh_health()
        with self.assertRaises(RouterError) as e:router.reserve("a",completion())
        self.assertEqual(e.exception.status,503)
        isolated=ServingRouter({"replicas":{"cool":cool.spec("private",tenant="owner")}})
        with self.assertRaises(RouterError):isolated.reserve("stranger",completion("private"))
    def test_affinity_is_tenant_scoped_and_only_tie_break(self):
        a=self.fixture("first");b=self.fixture("second")
        router=ServingRouter({"replicas":{"a":a.spec("model"),"b":b.spec("model")},"prefix_affinity":True})
        r=router.execute("alice",completion());self.assertEqual(r["replica"],"a")
        r=router.execute("alice",completion());self.assertEqual(r["replica"],"a")
        # Same text from a different tenant must not inherit affinity.
        r=router.execute("bob",completion());self.assertEqual(r["replica"],"b")
        self.assertEqual(router.execute("bob",completion())["replica"],"b")
        lease=router.reserve("alice",completion());self.assertEqual(lease.replica_id,"a")
        # Capacity/queue pressure wins over affinity.
        other=router.reserve("alice",completion());self.assertEqual(other.replica_id,"b")
        router.release(lease);router.release(other)
    def test_sse_stream_authoritative_done_and_partial_no_retry(self):
        a=self.fixture("a");b=self.fixture("b")
        router=ServingRouter({"replicas":{"a":a.spec("model"),"b":b.spec("model")}})
        l=router.reserve("t",chat(stream=True));events=list(router.stream(l,chat(stream=True)));router.release(l)
        self.assertEqual(events[0],{"type":"delta","text":"hello"})
        self.assertEqual(events[-1]["result"]["usage"],{"input_tokens":6,"output_tokens":2})
        self.assertEqual(events[-1]["result"]["text"],"hello")
        a.mode=b.mode="partial";seen=[];n=len(a.posts)+len(b.posts)
        with self.assertRaises(RouterError) as e:router.execute("t",completion(stream=True),seen.append)
        self.assertTrue(e.exception.dispatched);self.assertTrue(e.exception.ambiguous);self.assertEqual(seen,["hello"])
        self.assertEqual(len(a.posts)+len(b.posts),n+1)
    def test_stream_needs_terminal_usage_and_absolute_deadline(self):
        f=self.fixture();router=ServingRouter({"replicas":{"r":f.spec("model")}})
        f.mode="early_usage";r=router.execute("tenant",chat(stream=True),lambda _:None)
        self.assertIsNone(r["usage"])
        # Closing the generator after a normal terminal result must not
        # quarantine its healthy replica.
        self.assertTrue(router.status()[0]["healthy"])
        f.mode="trickle";start=time.monotonic()
        with self.assertRaises(RouterError) as e:router.execute("tenant",chat(stream=True),lambda _:None,timeout_seconds=.15)
        self.assertEqual(e.exception.status,504);self.assertTrue(e.exception.dispatched)
        self.assertLess(time.monotonic()-start,.9)
    def test_connect_failure_before_dispatch_is_distinct(self):
        f=self.fixture();router=ServingRouter({"replicas":{"r":f.spec("model")}})
        l=router.reserve("tenant",completion());f.close()
        try:
            with self.assertRaises(RouterError) as e:router.invoke(l)
            self.assertFalse(e.exception.dispatched);self.assertFalse(e.exception.ambiguous)
        finally:router.release(l)
    @unittest.skipUnless(shutil.which("openssl"),"openssl required for local TLS fixture")
    def test_pinned_private_https_and_hostname_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);key=p/"key.pem";crt=p/"cert.pem"
            subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-keyout",str(key),"-out",str(crt),"-days","1","-subj","/CN=localhost","-addext","subjectAltName=DNS:localhost"],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            tls=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER);tls.load_cert_chain(crt,key)
            f=self.fixture(tls=tls)
            cfg=f.spec("model",endpoint=f"https://localhost:{f.server.server_port}",connect_ip="127.0.0.1",ca_file=str(crt))
            router=ServingRouter({"replicas":{"r":cfg}})
            self.assertEqual(router.execute("t",completion())["text"],"fixture")
            # Fixed pinned address still requires matching certificate identity.
            wrong=dict(cfg,endpoint=f"https://wrong.internal:{f.server.server_port}")
            other=ServingRouter({"replicas":{"r":wrong}})
            self.assertFalse(other.refresh_health()[0]["healthy"])
            with self.assertRaises(RouterError) as e:other.reserve("t",completion())
            self.assertFalse(e.exception.dispatched)
    def test_transport_security_no_redirect_proxy_or_vision(self):
        f=self.fixture()
        for cfg in (f.spec("model",endpoint="http://169.254.169.254"),f.spec("model",endpoint="http://10.0.0.1"),
                    f.spec("model",endpoint="https://example.org"),f.spec("model",endpoint="https://example.org",connect_ip="8.8.8.8"),
                    f.spec("model",endpoint=f"http://127.0.0.1:{f.server.server_port}/arbitrary"),
                    f.spec("model",capabilities=["chat","vision"])):
            with self.assertRaises(ValueError):ServingRouter({"replicas":{"r":cfg}})
        router=ServingRouter({"replicas":{"r":f.spec("model",capabilities=["chat","completion"])}},env={"HTTPS_PROXY":"http://10.0.0.99"})
        with self.assertRaises(RouterError):router.reserve("t",{"model":"model","operation":"vision","input":"http://evil.invalid","stream":False})
        bad=chat();bad["input"]=[{"role":"user","content":[{"type":"image_url","image_url":{"url":"http://evil.invalid"}}]}]
        with self.assertRaises(RouterError):router.reserve("t",bad)
        with self.assertRaises(RouterError):router.reserve("t",{"model":"model","operation":"embedding","input":["hi"],"stream":False})
        router.refresh_health();f.mode="redirect"
        with self.assertRaises(RouterError) as e:router.execute("t",completion())
        self.assertTrue(e.exception.dispatched);self.assertEqual(len(f.posts),1);self.assertNotEqual(f.posts[0][0],"/redirected")
    def test_vision_inline_png_only_routes_capable_engine(self):
        def make(w=1,h=1,data=b"\0\0\0\0",extra=b""):
            def chunk(t,d):return struct.pack(">I",len(d))+t+d+struct.pack(">I",zlib.crc32(t+d)&0xffffffff)
            raw=b"\x89PNG\r\n\x1a\n"+chunk(b"IHDR",struct.pack(">IIBBBBB",w,h,8,2,0,0,0))+extra+chunk(b"IDAT",zlib.compress(data))+chunk(b"IEND",b"")
            return "data:image/png;base64,"+base64.b64encode(raw).decode()
        png=make();self.assertEqual(validate_inline_image(png),png)
        plain=self.fixture("text-only");vision=self.fixture("vision")
        router=ServingRouter({"replicas":{"plain":plain.spec("model"),"vision":vision.spec("model",capabilities=["chat","vision"],vision_context_units=512,max_input_bytes=512*1024)}})
        req=chat();req["input"]=[{"role":"user","content":[{"type":"text","text":"describe"},{"type":"image_url","image_url":{"url":png}}]}]
        result=router.execute("t",req)
        self.assertEqual(result["replica"],"vision")
        self.assertEqual(len(plain.posts),0);self.assertEqual(len(vision.posts),1)
        self.assertEqual(vision.posts[0][1]["messages"],req["input"])
        for invalid in ("https://example.invalid/image.png","file:///etc/passwd","data:image/jpeg;base64,AAAA",png+"=",make(2048,2048),make(data=b"\0"*10000),make(data=b"\x05\0\0\0"),
                        "data:image/png;base64,"+base64.b64encode(b"x"*(VISION_MAX_IMAGE_BYTES+1)).decode()):
            with self.subTest(invalid=invalid[:30]),self.assertRaises(ValueError):validate_inline_image(invalid)
        for bad in ({**req,"stream":True},{**req,"input":[{"role":"system","content":req["input"][0]["content"]}]},
                    {**req,"input":[{"role":"user","content":[req["input"][0]["content"][1]]*3}]},
                    {**req,"input":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://evil.invalid/photo"}}]}]}):
            with self.assertRaises(RouterError):router.execute("t",bad)
        self.assertEqual(len(vision.posts),1)
        other=ServingRouter({"replicas":{"plain":plain.spec("model")}})
        with self.assertRaises(RouterError):other.reserve("t",req)
    def test_malformed_usage_missing_usage_and_timeout(self):
        f=self.fixture();router=ServingRouter({"replicas":{"r":f.spec("model")}})
        f.usage=False
        self.assertIsNone(router.execute("t",completion())["usage"])
        f.mode="bad_usage"
        with self.assertRaises(RouterError) as e:router.execute("t",completion())
        self.assertTrue(e.exception.dispatched)
        f.mode="normal";f.usage=True;router.refresh_health();f.delay=.35
        with self.assertRaises(RouterError) as e:router.execute("t",completion(),timeout_seconds=.1)
        self.assertEqual(e.exception.status,504);self.assertTrue(e.exception.dispatched)
if __name__=="__main__":unittest.main()
