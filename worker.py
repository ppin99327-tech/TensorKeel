"""Private outbound application worker; no inbound remote code/CUDA call execution."""
import argparse,json,os,re,time,uuid,threading,urllib.request,urllib.error,subprocess,ssl,signal,sys
from urllib.parse import urlsplit
from broker import CPUBackend,TorchBackend
from inference import VLLMBackend
from telemetry import discover
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None
class Client:
    def __init__(self,url,token,allow_http=False,ca_file=None,client_cert=None,client_key=None):
        parsed=urlsplit(url)
        if parsed.scheme not in ("https","http") or not parsed.hostname or parsed.username is not None or parsed.password is not None or parsed.query or parsed.fragment or parsed.path not in ("","/") or any(c.isspace() for c in url):raise ValueError("invalid Hub origin")
        _=parsed.port # reject malformed ports
        if parsed.scheme!="https" and not(parsed.hostname=="127.0.0.1" or allow_http):raise ValueError("HTTPS required outside loopback unless administrator explicitly selects local private test")
        self.url=url.rstrip("/");self.token=token;self.ssl=ssl.create_default_context(cafile=ca_file) if parsed.scheme=="https" else None
        if client_cert or client_key:
            if not self.ssl or not client_cert or not client_key:raise ValueError("HTTPS client certificate and key required")
            self.ssl.load_cert_chain(client_cert,client_key)
        self.opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect(),urllib.request.HTTPSHandler(context=self.ssl))
    def post(self,path,data):
        r=urllib.request.Request(self.url+path,data=json.dumps(data).encode(),headers={"Authorization":"Bearer "+self.token,"Content-Type":"application/json"},method="POST")
        try:
            with self.opener.open(r,timeout=8) as response:return json.loads(response.read(12*1024*1024))
        except urllib.error.HTTPError as e:
            if e.code in (502,503,504):raise OSError("temporary control-plane unavailable") from e
            raise
def physical_uuid():
    p=subprocess.run(["nvidia-smi","--query-gpu=uuid","--format=csv,noheader"],text=True,capture_output=True,timeout=10)
    ids=[x.strip() for x in p.stdout.splitlines() if x.strip()]
    if p.returncode or len(ids)!=1 or not re.fullmatch(r"GPU-[0-9a-fA-F-]{36}",ids[0]):raise RuntimeError("require exactly one visible physical NVIDIA GPU")
    return ids[0]
class Worker:
    def __init__(self,client,backend,physical):
        self.c=client;self.backend=backend;self.physical=physical;self.session=str(uuid.uuid4());self.dead=threading.Event();self.stop_requested=threading.Event();self.stopping=False
    def call(self,path,data=None):
        return self.c.post("/worker/"+path,{"session":self.session,**(data or {})})
    def report(self):
        if self.physical.startswith("demo-cpu-"):return None
        try:
            r=discover()
            if r["uuid"].lower()!=self.physical.lower():return None
            if hasattr(self.backend,"lifecycle"):r["software_slice_status"]=self.backend.lifecycle()
            return r
        except (OSError,ValueError,RuntimeError,subprocess.SubprocessError):return None
    def cache_report(self):
        if hasattr(self.backend,"cache_report"):return self.backend.cache_report()
        return None
    def register(self):
        data={"physical_id":self.physical,"telemetry":self.report(),"kv_cache":self.cache_report()}
        if hasattr(self.backend,"layout_digest"):data["slice_layout_sha256"]=self.backend.layout_digest
        return self.call("register",data)
    def wait_for_registration(self,timeout=90):
        """Retry only transient startup transport failures with one stable session.
        No work is claimed before an acknowledged registration. Authentication,
        authorization, certificate and protocol failures remain fatal.
        """
        deadline=time.monotonic()+timeout;delay=.25;reported=False
        while not self.stopping:
            if time.monotonic()>=deadline:raise RuntimeError("Hub startup registration deadline exceeded")
            try:
                self.register()
                return True
            except (urllib.error.HTTPError,ssl.SSLError):raise
            except OSError as e:
                if isinstance(getattr(e,"reason",None),ssl.SSLError):raise
                if not reported:
                    print("Hub unavailable during registration; retrying the same session",file=sys.stderr,flush=True);reported=True
                remaining=deadline-time.monotonic()
                if remaining<=0:raise RuntimeError("Hub startup registration deadline exceeded") from e
                if self.stop_requested.wait(min(delay,remaining)):return False
                delay=min(3,delay*2)
        return False
    def beat(self):
        while not self.dead.wait(3):
            try:self.call("heartbeat",{"telemetry":self.report(),"kv_cache":self.cache_report()})
            except urllib.error.HTTPError:
                self.dead.set();return
            except OSError:pass # transient network failure, hub fences if timeout
    def step(self,wait_seconds=0):
        if self.dead.is_set() or self.stopping:return False
        poll=str(uuid.uuid4());batch=None
        for _ in range(8):
            try:batch=self.call("claim",{"poll_id":poll,"wait_seconds":wait_seconds});break
            except urllib.error.HTTPError:raise
            except OSError:time.sleep(1)
        if batch is None:raise RuntimeError("claim ambiguous; stop rather than execute twice")
        if not batch["jobs"]:return False
        jobs=batch["jobs"];start=time.monotonic()
        try:
            if hasattr(self.backend,"batch_with_assignments"):
                result=self.backend.batch_with_assignments(jobs)
            elif any("slice_id" in j or "slice_layout_sha256" in j for j in jobs):
                raise ValueError("slice assignment requires reviewed slice executor")
            elif hasattr(self.backend,"batch_with_events"):
                sequence=[0]*len(jobs)
                def emit(i,text):
                    sequence[i]+=1
                    msg={"lease":batch["lease"],"job":jobs[i]["id"],"seq":sequence[i],"text":text}
                    for _ in range(4):
                        try:self.call("event",msg);return
                        except urllib.error.HTTPError:raise
                        except OSError:time.sleep(.25)
                    raise RuntimeError("stream event receipt unconfirmed")
                result=self.backend.batch_with_events([j["payload"] for j in jobs],emit)
            else:result=self.backend.batch([j["payload"] for j in jobs])
            if len(result)!=len(jobs):raise ValueError("invalid worker result count")
            out=[{"id":j["id"],"status":"failed"} if isinstance(v,Exception) else {"id":j["id"],"status":"succeeded","result":v} for j,v in zip(jobs,result)]
            json.dumps(out,allow_nan=False)
        except Exception:
            out=[{"id":j["id"],"status":"failed"} for j in jobs]
        msg={"lease":batch["lease"],"outcomes":out,"elapsed":time.monotonic()-start}
        for _ in range(8):
            try:self.call("finish",msg);return True
            except urllib.error.HTTPError:raise
            except OSError:time.sleep(1)
        raise RuntimeError("completion unconfirmed; stop and preserve lease fence")
    def request_stop(self,*_):self.stopping=True;self.stop_requested.set()
    def depart(self):
        for _ in range(3):
            try:
                result=self.call("depart")
                if result.get("departed") is True:return result
                raise RuntimeError("unexpected departure receipt")
            except urllib.error.HTTPError:raise
            except OSError:time.sleep(1)
        raise RuntimeError("departure unconfirmed; leave lease state to Hub fencing")
    def loop(self):
        if self.stopping:return
        if not self.wait_for_registration():return
        t=threading.Thread(target=self.beat,daemon=True);t.start()
        clean=False
        try:
            while not self.dead.is_set() and not self.stopping:
                # A claim already in flight may have committed: finish it, with
                # heartbeats, rather than abandoning it or claiming a second batch.
                if not self.step(5):time.sleep(.05)
            clean=self.stopping and not self.dead.is_set()
        finally:
            self.dead.set();t.join(timeout=5)
            if clean:self.depart()
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--hub",required=True);p.add_argument("--backend",choices=["cpu","cuda","vllm"],required=True);p.add_argument("--demo-id");p.add_argument("--token-env",default="WORKER_TOKEN");p.add_argument("--private-test-http",action="store_true");p.add_argument("--model");p.add_argument("--tokenizer-path");p.add_argument("--kv-bytes",type=int);p.add_argument("--max-context",type=int,default=4096)
    p.add_argument("--ca-file");p.add_argument("--client-cert");p.add_argument("--client-key");p.add_argument("--slice-layout");p.add_argument("--slice-idle-seconds",type=int,default=0);p.add_argument("--model-manifest");p.add_argument("--expected-manifest-sha256");p.add_argument("--model-profile-config")
    a=p.parse_args()
    if a.model_profile_config and not (a.slice_layout and a.backend=="vllm"):p.error("profile config requires vLLM software slice layout")
    if a.slice_layout:
        from slice_executor import SliceExecutor
        if a.backend=="cpu":
            if not a.demo_id or not a.demo_id.startswith("demo-cpu-"):p.error("CPU reference requires demo-cpu- ID")
            physical=a.demo_id
        elif a.backend in ("cuda","vllm"):
            if not a.hub.startswith("https://"):p.error("CUDA model/matrix slice execution requires HTTPS")
            physical=discover()["uuid"]
        else:p.error("unsupported software slices")
        with open(a.slice_layout,encoding="utf-8") as f:layout=json.load(f)
        if a.backend=="vllm":
            from vllm_slice_executor import ModelSlices
            if "models" in layout:
                if not a.model_profile_config or any((a.model,a.tokenizer_path,a.model_manifest,a.expected_manifest_sha256,a.kv_bytes)):
                    p.error("heterogeneous slices require only reviewed model profile config")
                with open(a.model_profile_config,encoding="utf-8") as f:profile_configs=json.load(f)
                backend=ModelSlices(layout,physical,None,None,None,profile_configs=profile_configs,idle_seconds=a.slice_idle_seconds)
            else:
                if a.model_profile_config or not all((a.model,a.tokenizer_path,a.model_manifest,a.expected_manifest_sha256)) or layout.get("model_manifest_sha256")!=a.expected_manifest_sha256 or layout.get("kv_bytes_per_token")!=a.kv_bytes or layout.get("max_context")!=a.max_context:p.error("reviewed model slice contract and manifest required")
                backend=ModelSlices(layout,physical,a.model,a.model_manifest,a.tokenizer_path,idle_seconds=a.slice_idle_seconds)
        else:
            if a.slice_idle_seconds:p.error("idle engine reclamation is for vLLM slices only")
            backend=SliceExecutor(layout,a.backend,physical)
    elif a.backend=="cpu":
        if not a.demo_id or not a.demo_id.startswith("demo-cpu-"):p.error("CPU reference requires demo-cpu- ID")
        backend=CPUBackend();physical=a.demo_id
    elif a.backend=="cuda":physical=discover()["uuid"];backend=TorchBackend()
    else:physical=discover()["uuid"];backend=VLLMBackend(a.model,a.tokenizer_path,a.kv_bytes,a.max_context)
    token=os.environ.get(a.token_env,"")
    if len(token)<16:p.error("worker token missing")
    w=Worker(Client(a.hub,token,a.private_test_http,a.ca_file,a.client_cert,a.client_key),backend,physical)
    signal.signal(signal.SIGTERM,w.request_stop);signal.signal(signal.SIGINT,w.request_stop)
    try:w.loop()
    finally:
        if hasattr(backend,"close"):backend.close()
