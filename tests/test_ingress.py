import hashlib,http.client,json,socket,threading,time,unittest
from gateway import create_server,strict_json
from hub import Hub
from ingress import MAX_BODY,MIB,Ingress
from test_api_contract import PROFILES,WORKERS,ROLES,TOKENS,P

class IngressHTTP(unittest.TestCase):
    def setUp(self):
        self.h=Hub(":memory:",PROFILES,WORKERS)
        self.s=create_server(self.h,{hashlib.sha256(TOKENS[k].encode()).digest():v for k,v in ROLES.items()},"127.0.0.1",0,header_seconds=.8,body_seconds=1.1,large_body_budget=MAX_BODY,stream_per_tenant=1,stream_total=3)
        self.t=threading.Thread(target=self.s.serve_forever,kwargs={"poll_interval":.05},daemon=True);self.t.start()
    def tearDown(self):
        self.s.shutdown();self.s.server_close();self.t.join();self.h.close()
    def conn(self):
        return socket.create_connection(("127.0.0.1",self.s.server_port),timeout=2)
    def call(self,p,method="GET",role=None,body=None):
        c=http.client.HTTPConnection("127.0.0.1",self.s.server_port,timeout=3)
        hdr={}
        if role:hdr["Authorization"]="Bearer "+TOKENS[role]
        if body is not None:hdr.update({"Content-Type":"application/json","Idempotency-Key":"test"})
        try:
            c.request(method,p,headers=hdr,body=json.dumps(body).encode() if body is not None else None)
            r=c.getresponse();return r.status,r.read()
        finally:c.close()
    def wait_for(self,pred):
        stop=time.monotonic()+2
        while time.monotonic()<stop:
            if pred():return
            time.sleep(.02)
        self.fail("condition not reached")
    def test_aggregate_header_limit(self):
        with self.conn() as s:
            raw=b"GET /healthz HTTP/1.0\r\n"+b"".join(b"X-Test: "+b"x"*5000+b"\r\n" for _ in range(8))+b"\r\n"
            s.sendall(raw);self.assertIn(b" 431 ",s.recv(4096))
        self.assertEqual(self.call("/healthz")[0],200)
    def test_slow_header_absolute_deadline(self):
        with self.conn() as s:
            s.sendall(b"GET /healthz HTTP/1.0\r\nX-Slow: ")
            start=time.monotonic()
            for _ in range(15):
                try:s.sendall(b"x")
                except OSError:break
                time.sleep(.10)
            try:self.assertEqual(s.recv(1),b"")
            except ConnectionResetError:pass
            self.assertLess(time.monotonic()-start,2)
        self.wait_for(lambda:self.s.ingress.counts["input_timeout_header"]==1)
        self.assertEqual(self.call("/healthz")[0],200)
    def partial(self,role,path,n):
        s=self.conn();s.sendall((f"POST {path} HTTP/1.0\r\nAuthorization: Bearer {TOKENS[role]}\r\nContent-Type: application/json\r\nContent-Length: {n}\r\nIdempotency-Key: hold\r\n\r\n{{").encode());return s
    def test_slow_large_client_does_not_block_worker_or_small_requests(self):
        with self.partial("a","/v1/jobs",MAX_BODY) as a:
            self.wait_for(lambda:self.s.ingress.bytes["client"]==MAX_BODY)
            with self.partial("b","/v1/jobs",MAX_BODY) as b:
                self.assertIn(b" 503 ",b.recv(4096))
            with self.partial("worker","/worker/finish",MAX_BODY) as w:
                self.wait_for(lambda:self.s.ingress.bytes["worker"]==MAX_BODY)
                self.assertEqual(self.call("/healthz")[0],200)
                self.assertEqual(self.call("/v1/jobs","POST","b",P)[0],202)
                for _ in range(15):
                    try:a.sendall(b" ");w.sendall(b" ")
                    except OSError:break
                    time.sleep(.1)
                try:self.assertEqual(a.recv(1),b"")
                except ConnectionResetError:pass
            self.wait_for(lambda:sum(self.s.ingress.bytes.values())==0)
            self.assertGreaterEqual(self.s.ingress.counts["input_timeout_body"],1)
            self.assertEqual(self.call("/healthz")[0],200)
            status,metrics=self.call("/admin/metrics",role="metrics")
            self.assertEqual(status,200);self.assertIn(b"gpu_fabric_ingress_body_rejected_client_total 1",metrics)
    def test_stream_limit_is_per_tenant_and_releases(self):
        job=self.h.submit("a","matmul",P["payload"],"a");other=self.h.submit("b","matmul",P["payload"],"b")
        def stream(role,j):
            s=self.conn();s.sendall((f"GET /v1/jobs/{j}/events HTTP/1.0\r\nAuthorization: Bearer {TOKENS[role]}\r\n\r\n").encode())
            return s
        with stream("a",job) as s:
            self.assertIn(b" 200 ",s.recv(4096))
            with stream("read",job) as t:self.assertIn(b" 503 ",t.recv(4096))
            with stream("b",other) as u:self.assertIn(b" 200 ",u.recv(4096))
            self.assertEqual(self.call("/healthz")[0],200)
            # Finish/cancel queued jobs; both admitted streams relinquish slots.
            self.h.cancel("a",job);self.h.cancel("b",other)
            self.wait_for(lambda:self.s.ingress.stream_count==0)
        with stream("a",job) as s:self.assertIn(b" 200 ",s.recv(4096))

class IngressBudget(unittest.TestCase):
    def test_declared_byte_budget_exact_release_and_principal(self):
        b=Ingress(large_budget=18*MIB)
        a=b.body(MAX_BODY,"tenant","a");self.assertIsNotNone(a)
        self.assertIsNone(b.body(MAX_BODY,"tenant_submit","a"))
        c=b.body(MAX_BODY,"tenant","b");self.assertIsNotNone(c)
        self.assertIsNone(b.body(MAX_BODY,"tenant","c"))
        w=b.body(MAX_BODY,"worker","w");self.assertIsNotNone(w)
        for t in(a,c,w):b.release_body(t)
        self.assertEqual(sum(b.bytes.values()),0);self.assertEqual(len(b.big),0)
    def test_depth_first_json_and_nonfinite(self):
        self.assertEqual(len(strict_json(b"["+b"0,"*200000+b"0]")),200001)
        for raw in (b"["*33+b"0"+b"]"*33,b"[1e999]"):
            with self.assertRaises(ValueError):strict_json(raw)

class IngressTLS(unittest.TestCase):
    def test_tls_handshake_deadline_and_recovery(self):
        import ssl,tempfile,subprocess,shutil,os,urllib.request
        from gateway import tls_context
        if not shutil.which("openssl"):self.skipTest("openssl absent")
        with tempfile.TemporaryDirectory() as d:
            cert,key=os.path.join(d,"cert.pem"),os.path.join(d,"key.pem")
            subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-keyout",key,"-out",cert,"-days","1","-subj","/CN=localhost","-addext","subjectAltName=IP:127.0.0.1"],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,check=True)
            h=Hub(":memory:",PROFILES,WORKERS);s=create_server(h,{},"127.0.0.1",0,tls_context(cert,key),max_connections=1,header_seconds=.8)
            t=threading.Thread(target=s.serve_forever,kwargs={"poll_interval":.05},daemon=True);t.start()
            try:
                with socket.create_connection(("127.0.0.1",s.server_port),timeout=3) as stalled:
                    # Valid connection, no handshake bytes. Must release the sole slot.
                    self.assertEqual(stalled.recv(1),b"")
                stop=time.monotonic()+2
                while time.monotonic()<stop:
                    if s.ingress.counts["input_timeout_header"]==1 and s.connections.acquire(blocking=False):
                        s.connections.release();break
                    time.sleep(.02)
                else:self.fail("handshake slot not released")
                with urllib.request.urlopen(f"https://127.0.0.1:{s.server_port}/healthz",context=ssl.create_default_context(cafile=cert),timeout=3) as r:self.assertEqual(r.status,200)
            finally:s.shutdown();s.server_close();t.join();h.close()
