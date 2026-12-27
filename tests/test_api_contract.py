import unittest,json,uuid,threading,hashlib,http.client,socket,time
from pathlib import Path
from api_contract import document,route,ROUTES,validate
from gateway import create_server,strict_json
from worker import Client
from hub import Hub,Policy,WorkerPolicy

PROFILES={"a":Policy(1,50,1000000,10000,("matmul",)),"b":Policy(1,50,1000000,10000,("matmul",))}
WORKERS={"w":WorkerPolicy("n","demo-cpu-w","matmul",1000000,1)}
ROLES={"a":("tenant","a"),"b":("tenant","b"),"read":("tenant_read","a"),"submit":("tenant_submit","a"),"admin":("admin","admin"),"viewer":("viewer","v"),"operator":("operator","op"),"metrics":("metrics","m"),"worker":("worker","w")}
TOKENS={k:("secret-fixture-token-"+k) for k in ROLES}
P={"profile":"matmul","payload":{"op":"matmul","a":[[2]],"b":[[3]]}}

class Contract(unittest.TestCase):
    def setUp(self):
        self.h=Hub(":memory:",PROFILES,WORKERS)
        self.s=create_server(self.h,{hashlib.sha256(TOKENS[k].encode()).digest():v for k,v in ROLES.items()},"127.0.0.1",0)
        self.t=threading.Thread(target=self.s.serve_forever,daemon=True);self.t.start()
    def tearDown(self):
        self.s.shutdown();self.s.server_close();self.t.join();self.h.close()
    def call(self,method,path,role=None,body=None,headers=None,raw=None):
        h=dict(headers or {})
        if role:h["Authorization"]="Bearer "+TOKENS[role]
        if body is not None:raw=json.dumps(body).encode();h.setdefault("Content-Type","application/json")
        conn=http.client.HTTPConnection("127.0.0.1",self.s.server_port,timeout=3)
        try:
            conn.request(method,path,body=raw,headers=h);r=conn.getresponse();data=r.read()
            return r.status,data,r.getheader("Content-Type")
        finally:conn.close()
    def valid(self,method,path,role=None,body=None,headers=None):
        status,raw,ct=self.call(method,path,role,body,headers)
        r=route(method,path);self.assertEqual(status,r["status"],raw)
        result=json.loads(raw) if r["media"]=="application/json" else raw.decode()
        validate(result,r["result"]);return result
    def test_public_document_matches_all_registered_routes(self):
        spec=self.valid("GET","/openapi.json")
        status,html,_=self.call("GET","/")
        self.assertEqual(status,200);self.assertIn(("TensorKeel v"+spec["info"]["version"]).encode(),html);self.assertNotIn(b"__GPU_FABRIC_VERSION__",html)
        self.assertEqual(spec,document());self.assertEqual(spec,json.loads(Path("openapi.json").read_text()))
        operations=[op for methods in spec["paths"].values() for op in methods.values()]
        self.assertEqual(len(operations),len(ROUTES));self.assertEqual(len({op["operationId"] for op in operations}),len(operations))
        self.valid("GET","/healthz");self.valid("GET","/readyz")
        for p in ("/admin/summary","/admin/worker-completions","/admin/identity","/admin/faults","/admin/metrics","/admin/performance","/admin/decisions","/admin/events","/admin/history?node=__cluster__&hours=24","/admin/llm-metrics"):self.valid("GET",p,"viewer")
        self.valid("GET","/v1/usage","read")
    def test_tenant_worker_contract(self):
        j=self.valid("POST","/v1/jobs","submit",P,{"Idempotency-Key":"one"})["id"]
        self.assertEqual(self.call("GET","/v1/jobs/"+j,"b")[0],404)
        self.assertEqual(self.call("GET","/v1/jobs/"+j,"submit")[0],403)
        self.assertEqual(self.call("POST","/v1/jobs","read",P,{"Idempotency-Key":"bad"})[0],403)
        s=str(uuid.uuid4())
        self.valid("POST","/worker/register","worker",{"session":s,"physical_id":"demo-cpu-w","telemetry":None,"kv_cache":None})
        self.valid("POST","/worker/heartbeat","worker",{"session":s})
        b=self.valid("POST","/worker/claim","worker",{"session":s,"poll_id":"p","wait_seconds":0})
        self.valid("POST","/worker/finish","worker",{"session":s,"lease":b["lease"],"outcomes":[{"id":j,"status":"succeeded","result":[[6]]}],"elapsed":.01})
        self.assertEqual(self.valid("GET","/v1/jobs/"+j,"read")["result"],[[6]])
        self.assertEqual(self.valid("GET","/admin/worker-completions","viewer")["completed"],{"w":1})
        self.assertEqual(self.call("GET","/admin/worker-completions","a")[0],403)
        j2=self.valid("POST","/v1/jobs","a",P,{"Idempotency-Key":"two"})["id"]
        self.assertTrue(self.valid("POST","/v1/jobs/"+j2+"/cancel","a",{})["cancelled"])
    def test_strict_inputs_and_path_roles(self):
        for raw in (b'{"profile":"matmul","profile":"matmul","payload":{}}',b'{"profile":"matmul","payload":NaN}',b'{"profile":"matmul","payload":{"x":1e999}}',b'{"profile":"matmul","payload":{"x":"\\uD800"}}',b'['*1000+b'0'+b']'*1000,b'null',b'{"profile":"matmul","payload":{},"unexpected":1}',b'\xff'):
            with self.subTest(raw=raw[:60]):self.assertEqual(self.call("POST","/v1/jobs","a",raw=raw,headers={"Content-Type":"application/json","Idempotency-Key":"bad"})[0],400)
        self.assertEqual(self.call("POST","/v1/jobs","a",raw=b"{}",headers={"Content-Type":"application/jsonz"})[0],415)
        self.assertEqual(self.call("POST","/v1/jobs","a",raw=b"{}",headers={"Content-Type":"application/json","Content-Length":str(10*1024*1024)})[0],413)
        self.assertEqual(self.call("GET","/admin/history-extra","admin")[0],404)
        self.assertEqual(self.call("POST","/v1/jobs/x/other/cancel","a",{})[0],404)
        self.assertEqual(self.call("POST","/admin/maintenance","viewer",{"worker":"w","drained":True,"reason":"x"})[0],403)
        self.assertEqual(self.call("GET","/admin/summary")[0],401)
        self.assertEqual(self.h.usage("a")["today"],[])
    def test_duplicate_length_and_transfer_encoding(self):
        for extra in ("Content-Length: 2\r\n","Transfer-Encoding: chunked\r\n"):
            with socket.create_connection(("127.0.0.1",self.s.server_port),timeout=3) as sock:
                data=("POST /v1/jobs HTTP/1.0\r\nAuthorization: Bearer "+TOKENS["a"]+"\r\nContent-Type: application/json\r\nContent-Length: 2\r\n"+extra+"\r\n{}").encode()
                sock.sendall(data);self.assertIn(b" 400 ",sock.recv(4096))

class ConnectionBounds(unittest.TestCase):
    def test_limit_recovers_after_slow_client(self):
        h=Hub(":memory:",PROFILES,WORKERS);s=create_server(h,{},"127.0.0.1",0,max_connections=1);t=threading.Thread(target=s.serve_forever,daemon=True);t.start()
        slow=socket.create_connection(("127.0.0.1",s.server_port),timeout=3)
        try:
            slow.sendall(b"GET /healthz HTTP/1.0\r\n")
            time.sleep(.1)
            with socket.create_connection(("127.0.0.1",s.server_port),timeout=2) as extra:
                try:extra.sendall(b"GET /healthz HTTP/1.0\r\n\r\n");self.assertEqual(extra.recv(4096),b"")
                except ConnectionResetError:pass
            slow.sendall(b"\r\n");self.assertIn(b" 200 ",slow.recv(4096));slow.close()
            time.sleep(.1)
            conn=http.client.HTTPConnection("127.0.0.1",s.server_port,timeout=3)
            conn.request("GET","/healthz");r=conn.getresponse();self.assertEqual(r.status,200);r.read();conn.close()
        finally:slow.close();s.shutdown();s.server_close();t.join();h.close()
    def test_origin_validation(self):
        for u in ("http://127.0.0.1:80@evil.test","https://foo@evil.test","https://host/path","https://host?x=y","http://evil.test"):
            with self.subTest(u=u),self.assertRaises(ValueError):Client(u,"fixture")
        Client("http://127.0.0.1:8090","fixture")
