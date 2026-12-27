import argparse,os,json,threading,hmac,hashlib
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from broker import Broker,Tenant,BrokerError,CPUBackend,TorchBackend
def load_config(path):
    cfg=json.load(open(path));tenants={};tokens={}
    for name,val in cfg.items():
        v=dict(val);env=v.pop("token_env");token=os.environ.get(env,"")
        if len(token)<16:raise ValueError("token environment variable missing or too short")
        digest=hashlib.sha256(token.encode()).digest()
        if digest in tokens:raise ValueError("duplicate tenant bearer token")
        tokens[digest]=name;tenants[name]=Tenant(**v)
    return tenants,tokens
def create_server(broker,tokens,host,port):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def reply(self,status,value):
            raw=json.dumps(value,ensure_ascii=False).encode();self.send_response(status);self.send_header("Content-Type","application/json");self.send_header("Cache-Control","no-store");self.send_header("Content-Length",str(len(raw)));self.end_headers();self.wfile.write(raw)
        def auth(self):
            token=self.headers.get("Authorization","")
            if not token.startswith("Bearer "):return None
            digest=hashlib.sha256(token[7:].encode()).digest()
            return next((name for key,name in tokens.items() if hmac.compare_digest(key,digest)),None)
        def do_GET(self):
            if self.path=="/healthz":return self.reply(200,{"status":"ok","backend":broker.backend.name,"hardware_verified":False})
            if self.path=="/readyz":
                ready=broker.backend.ready() if hasattr(broker.backend,"ready") else True
                return self.reply(200 if ready else 503,{"ready":ready,"hardware_verified":False})
            tenant=self.auth()
            if not tenant:return self.reply(401,{"error":"authentication required"})
            if self.path=="/v1/usage":return self.reply(200,broker.usage(tenant))
            if self.path.startswith("/v1/jobs/"):
                val=broker.get(tenant,self.path.removeprefix("/v1/jobs/"))
                return self.reply(200,val) if val else self.reply(404,{"error":"not found"})
            self.reply(404,{"error":"not found"})
        def do_POST(self):
            t=self.auth()
            if not t:return self.reply(401,{"error":"authentication required"})
            try:
                if self.path=="/v1/jobs":
                    n=int(self.headers.get("Content-Length","0"))
                    if not 1<=n<=4*1024*1024 or not self.headers.get("Content-Type","").startswith("application/json"):raise BrokerError("JSON request 1..4MiB required")
                    payload=json.loads(self.rfile.read(n))
                    jid=broker.submit(t,payload,self.headers.get("Idempotency-Key"))
                    return self.reply(202,{"id":jid})
                if self.path.endswith("/cancel") and self.path.startswith("/v1/jobs/"):
                    ok=broker.cancel(t,self.path.split("/")[3]);return self.reply(200,{"cancelled":True}) if ok else self.reply(404,{"error":"not found"})
                self.reply(404,{"error":"not found"})
            except (BrokerError,ValueError,TypeError,KeyError) as e:self.reply(400,{"error":str(e)})
    return ThreadingHTTPServer((host,port),Handler)
def main():
    p=argparse.ArgumentParser();p.add_argument("--config",required=True);p.add_argument("--db",default="./jobs.db");p.add_argument("--backend",choices=["cpu","cuda","vllm"],required=True);p.add_argument("--host",default="127.0.0.1");p.add_argument("--port",type=int,default=8080);p.add_argument("--allow-private-network",action="store_true");p.add_argument("--model");p.add_argument("--tokenizer-path");p.add_argument("--kv-bytes-per-token",type=int);p.add_argument("--max-context",type=int,default=4096);p.add_argument("--batch-bytes",type=int,default=64*1024*1024)
    a=p.parse_args()
    if a.host!="127.0.0.1" and not a.allow_private_network:p.error("non-loopback requires explicit private network mode and TLS ingress")
    os.umask(0o077)
    t,keys=load_config(a.config)
    if a.backend=="vllm":
        from inference import VLLMBackend
        backend=VLLMBackend(a.model,a.tokenizer_path,a.kv_bytes_per_token,a.max_context)
    else:backend=CPUBackend() if a.backend=="cpu" else TorchBackend()
    b=Broker(a.db,t,backend,batch_bytes=a.batch_bytes);worker=threading.Thread(target=b.loop,daemon=True);worker.start()
    srv=create_server(b,keys,a.host,a.port)
    try:srv.serve_forever()
    finally:srv.server_close();b.close();worker.join(timeout=10)
    if not worker.is_alive():b.destroy()
if __name__=="__main__":main()
