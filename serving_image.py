"""Dedicated NVIDIA serving image preparation, startup and private TLS front end.

Build context is operator-reviewed and source-only; no downloads or model
execution during build. Real GPU check happens only on explicit run.
"""
import argparse,contextlib,ctypes,hashlib,hmac,http.server,importlib.metadata as md,json,os,platform,re,signal,socket,ssl,stat,struct,subprocess,sys,threading,time,uuid,shutil
from pathlib import Path,PurePosixPath
from model_manifest import digest,verify
from model_install import review_schema,inspect_tree,directory,regular
from serving_engines import ServingRouter,Replica,response,read_bounded,normalize,wire,RouterError,MAX_REQUEST,MAX_RESPONSE,MAX_STREAM,decode,canonical as canon

ROOT=Path(__file__).resolve().parent
SCHEMA="gf-dedicated-serving-runtime-v1"
BASE=re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,254}@sha256:[0-9a-f]{64}")
HASH=re.compile(r"[0-9a-f]{64}")
VERSION=re.compile(r"[A-Za-z0-9][A-Za-z0-9.+!_-]{0,127}")
PROFILE=re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
GPU=re.compile(r"GPU-[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
ENGINES={"vllm","sglang","llama_cpp"}
# 2026-12-27 exact upstream SGLang lane: the official 1.0.1 wheel
# requires Pillow <13 and Transformers==5.19.0, incompatible with the
# reviewed Critical/High dependency fixes. Its upstream OCI base also failed
# strict scanning.
# Preserve evaluation contexts for audit, but never launch that lane merely
# because an operator provided a non-evaluation reference.
# Exact vLLM CUDA13 base has unresolved strict dependency metadata conflicts.
BLOCKED_VLLM_BASE="c2e25b009b8319d13555ef770547208444d6d5d8ab6eed6ef407871863a32ec1"
BLOCKED_SGLANG_BASE="a16ff533a5371d52e283766f4aac59e6b63c745fb61faec87f8ea0a0c3821c90"
# All files are original project source (no model, secrets or upstream dependencies).
APP={"serving_image.py","serving_engines.py","model_install.py","model_manifest.py","LICENSE","NOTICE","THIRD_PARTY_NOTICES.md"}
TLS_CERT="/engine-tls/tls.crt";TLS_KEY="/engine-tls/tls.key";TOKEN="/engine-token/token";SPEC="/app/serving-runtime.json"
UPSTREAM_PORT=8000;PUBLIC_PORT=8443

def need(ok,message):
    if not ok:raise ValueError(message)
def check_hash(v):need(type(v) is str and HASH.fullmatch(v),"invalid reviewed digest");return v
def sha(data):return hashlib.sha256(data).hexdigest()
def version_tuple(v):
    need(type(v) is str and re.fullmatch(r"[0-9]+(?:\.[0-9]+){1,3}",v),"invalid numeric version")
    return tuple(int(x) for x in v.split("."))+(0,)*(4-len(v.split(".")))
def read_json(path,max_bytes=16*1024*1024):
    p=Path(path);need(p.is_file() and not p.is_symlink() and 0<p.stat().st_size<=max_bytes,"bounded regular JSON file required")
    obj=decode(p.read_bytes());need(type(obj) is dict,"expected JSON object")
    return obj
def validate_runtime(s):
    fields={"schema","engine","base_image","python","cuda","minimum_driver","compute_capabilities","packages","engine_binary","engine_binary_sha256","engine_revision","review_reference","mode"}
    need(type(s) is dict and set(s)==fields and s["schema"]==SCHEMA and s["engine"] in ENGINES,"invalid dedicated runtime contract")
    need(type(s["base_image"]) is str and BASE.fullmatch(s["base_image"]),"immutable reviewed base image digest required")
    need(s["python"] in ("3.10","3.11","3.12","3.13","3.14"),"exact supported Python version required")
    cuda=s["cuda"];need(type(cuda) is str and re.fullmatch(r"(?:12|13)\.[0-9]+",cuda),"reviewed CUDA 12.x/13.x required")
    # A CUDA family floor is not a per-engine certification. A stronger
    # reviewed minimum is mandatory and may reflect toolkit/kernel constraints.
    floor="525.60.13" if cuda.startswith("12.") else "580.0"
    need(version_tuple(s["minimum_driver"])>=version_tuple(floor),"driver review below CUDA compatibility family floor")
    cc=s["compute_capabilities"];need(type(cc) is list and 1<=len(cc)<=32 and all(type(x) is str and re.fullmatch(r"[0-9]{1,2}\.[0-9]",x) for x in cc) and len(set(cc))==len(cc),"explicit reviewed GPU compute capabilities required")
    need(all(type(s[k]) is str and 1<=len(s[k])<=256 and not any(ord(c)<32 for c in s[k]) for k in ("engine_revision","review_reference")),"reviewed release and provenance reference required")
    need(s["mode"] in ("generate","embedding","rerank"),"unsupported reviewed serving mode")
    if s["engine"] in ("vllm","sglang"):
        p=s["packages"];need(type(p) is dict and set(p)=={s["engine"],"torch","transformers"} and all(type(x) is str and VERSION.fullmatch(x) for x in p.values()),"exact engine/Torch/Transformers versions required")
        need(s["engine_binary"] is None and s["engine_binary_sha256"] is None,"Python engine cannot substitute an arbitrary executable")
        if s["engine"]=="vllm" and not s["review_reference"].startswith("evaluation-only:"):
            blocked_version=re.fullmatch(r"(?:0!)?0\.36\.0(?:\.0)*(?:\+[^+]+)?",p["vllm"])
            need(not blocked_version and s["base_image"].rsplit("@sha256:",1)[1]!=BLOCKED_VLLM_BASE,
                 "vLLM 0.36.0/blocked upstream image cannot qualify: strict dependency gate unresolved; independently reviewed release required")
        if s["engine"]=="sglang" and not s["review_reference"].startswith("evaluation-only:"):
            # Exact known-bad release (including rebuilt local aliases); a
            # different revision needs independent package and image review.
            blocked_version=re.fullmatch(r"(?:0!)?1\.0\.1(?:\.0)*(?:\+[^+]+)?",p["sglang"])
            need(not blocked_version and s["base_image"].rsplit("@sha256:",1)[1]!=BLOCKED_SGLANG_BASE,
                 "SGLang 1.0.1/blocked upstream image cannot qualify: Pillow/Transformers dependencies and strict OCI scan unresolved")
    else:
        need(s["packages"]=={} and type(s["engine_binary"]) is str and s["engine_binary"].startswith("/") and PurePosixPath(s["engine_binary"]).name=="llama-server" and ".." not in PurePosixPath(s["engine_binary"]).parts,"reviewed absolute llama-server binary required")
        check_hash(s["engine_binary_sha256"])
    return s

def prepare(runtime_spec,output):
    s=validate_runtime(read_json(runtime_spec,1024*1024));out=Path(output)
    need(not out.exists() and not out.is_symlink(),"new build context required")
    out.mkdir(mode=0o700);(out/"app").mkdir()
    try:
        for n in sorted(APP):
            p=ROOT/n;need(p.is_file() and not p.is_symlink(),"trusted source file missing");shutil.copyfile(p,out/"app"/n)
        shutil.copyfile(ROOT/"deploy/images/Dockerfile.serving",out/"Dockerfile")
        (out/"serving-runtime.json").write_bytes(canon(s))
        m={"schema":"gf-dedicated-serving-context-v1","runtime":s,"files":{p.relative_to(out).as_posix():digest(p) for p in sorted(out.rglob("*")) if p.is_file()}}
        (out/"build-manifest.json").write_bytes(canon(m));verify_context(out)
        return {"scope":"OFFLINE_CONTEXT_ONLY","engine":s["engine"],"context_sha256":digest(out/"build-manifest.json"),"base_image":s["base_image"],"image_built":False,"gpu_validated":False}
    except BaseException:shutil.rmtree(out);raise

def verify_context(path):
    p=Path(path);need(p.is_dir() and not p.is_symlink(),"invalid context")
    d=read_json(p/"build-manifest.json",1024*1024);need(set(d)=={"schema","runtime","files"} and d["schema"]=="gf-dedicated-serving-context-v1","invalid context schema")
    expected={"Dockerfile","serving-runtime.json"}|{"app/"+n for n in APP}
    need(not any(x.is_symlink() for x in p.rglob("*")) and {x.relative_to(p).as_posix() for x in p.rglob("*") if x.is_file()}==expected|{"build-manifest.json"} and set(d["files"])==expected,"nonminimal or symlinked build context")
    for n,h in d["files"].items():check_hash(h);need(digest(p/n)==h,"context file changed")
    for n in APP:need(digest(p/"app"/n)==digest(ROOT/n),"context source differs from trusted checkout")
    need(digest(p/"Dockerfile")==digest(ROOT/"deploy/images/Dockerfile.serving"),"context Dockerfile differs")
    need(validate_runtime(read_json(p/"serving-runtime.json"))==d["runtime"],"context runtime differs")
    return d

def check_build(spec,get_version=md.version,python=None,machine=None,system=None,binary_digest=digest):
    s=validate_runtime(spec)
    need((python or f"{sys.version_info.major}.{sys.version_info.minor}")==s["python"] and (machine or platform.machine())=="x86_64" and (system or platform.system())=="Linux","runtime Python/platform mismatch")
    if s["engine"]=="llama_cpp":
        p=Path(s["engine_binary"]);need(p.is_file() and os.access(p,os.X_OK) and binary_digest(p)==s["engine_binary_sha256"],"llama-server binary digest mismatch")
    else:
        for k,v in s["packages"].items():need(get_version(k)==v,"installed package version mismatch: "+k)
    return {"scope":"BUILD_METADATA_ONLY","engine":s["engine"],"image_scan_verified":False,"gpu_validated":False}

def parse_gpu(raw,spec):
    rows=[x for x in raw.strip().splitlines() if x.strip()]
    need(len(rows)==1,"exactly one visible whole NVIDIA GPU required")
    parts=[x.strip() for x in rows[0].split(",")]
    need(len(parts)==6 and GPU.fullmatch(parts[0]),"invalid GPU telemetry")
    uid,name,driver,memory,mig,cc=parts
    need(mig.lower() in ("disabled","n/a","[n/a]","not supported","[not supported]"),"MIG enabled or unknown")
    need(version_tuple(driver)>=version_tuple(spec["minimum_driver"]) and cc in spec["compute_capabilities"] and memory.isdecimal() and int(memory)>0,"GPU driver/compute capability outside reviewed runtime")
    return {"uuid":uid,"model":name,"driver":driver,"total_mib":int(memory),"compute_capability":cc,"mig":mig}

def probe_gpu(spec,run=subprocess.run,torch=None,cudart=None):
    raw=run(["nvidia-smi","--query-gpu=uuid,name,driver_version,memory.total,mig.mode.current,compute_cap","--format=csv,noheader,nounits"],capture_output=True,text=True,check=True,timeout=10).stdout
    report=parse_gpu(raw,spec)
    if spec["engine"]!="llama_cpp":
        if torch is None:import torch
        need(torch.cuda.is_available() and torch.cuda.device_count()==1 and torch.version.cuda==spec["cuda"],"PyTorch visible NVIDIA GPU/CUDA mismatch")
        a,b=torch.cuda.get_device_capability(0);need(f"{a}.{b}"==report["compute_capability"],"CUDA capability mismatch")
    else:
        if cudart is None:cudart=ctypes.CDLL("libcudart.so."+spec["cuda"].split(".")[0])
        count=ctypes.c_int();ver=ctypes.c_int()
        need(cudart.cudaGetDeviceCount(ctypes.byref(count))==0 and count.value==1 and cudart.cudaRuntimeGetVersion(ctypes.byref(ver))==0,"llama CUDA runtime not available on one GPU")
        need(f"{ver.value//1000}.{(ver.value%1000)//10}"==spec["cuda"],"llama compiled/loaded CUDA runtime mismatch")
        listing=run([spec["engine_binary"],"--list-devices"],capture_output=True,text=True,check=True,timeout=15)
        need(set(re.findall(r"\bCUDA[0-9]+\s*:",listing.stdout+listing.stderr))=={"CUDA0:"},"llama binary must expose exactly CUDA0")
    return report

def artifact_contract(path,engine,manifest_sha,review_sha,profile,context,tokenizer_subpath,kv_bytes):
    check_hash(manifest_sha);check_hash(review_sha);need(type(profile) is str and PROFILE.fullmatch(profile),"invalid profile")
    p=Path(path);expected=sha(canon({"manifest_sha256":manifest_sha,"review_sha256":review_sha}))
    need(p.is_absolute() and p.name==expected and p.is_dir() and not p.is_symlink(),"artifact root identity mismatch")
    manifest=p/"manifest.json";review=p/"review.json";model=p/"model"
    with directory(p) as fd:
        need(not os.fstat(fd).st_mode&0o222,"published artifact directory must be read-only")
        for n in ("manifest.json","review.json"):
            st=os.stat(n,dir_fd=fd,follow_symlinks=False)
            need(stat.S_ISREG(st.st_mode) and not st.st_mode&0o222,"published metadata must be read-only regular files")
    with directory(model):pass  # reject symlink ancestors
    r=review_schema(read_json(review,1024*1024))
    need(sha(canon(r))==review_sha,"artifact reviewed metadata hash mismatch")
    need(r["runtime"]=={"profile":profile,"max_context":context,"tokenizer_subpath":tokenizer_subpath,"kv_bytes_per_token":kv_bytes},"artifact runtime contract mismatch")
    m=read_json(manifest);need(digest(manifest)==manifest_sha and m.get("schema")=="gpu-fabric-model-manifest-v1","artifact manifest hash mismatch")
    if engine=="llama_cpp":
        # Existing ModelStore is safetensors-only. Operators must supply
        # separately reviewed single GGUF and root license, not a conversion.
        names=set(m["files"]);lic=r["license"]["file"]
        need(tokenizer_subpath=="." and names=={"model.gguf",lic},"only reviewed single GGUF plus license accepted")
        with directory(model) as fd:
            need(not os.fstat(fd).st_mode&0o222 and set(os.listdir(fd))==names,"GGUF model directory must be immutable and exact")
            with regular(fd,lic) as (f,st):
                need(not st.st_mode&0o222 and 32<=st.st_size<=2*1024*1024,"reviewed license text required")
                data=f.read();need(sha(data)==r["license"]["sha256"] and len(data.decode("utf-8").strip())>=32,"reviewed license mismatch")
            with regular(fd,"model.gguf") as (f,st):
                need(not st.st_mode&0o222 and st.st_size>24,"read-only complete GGUF artifact required")
                raw=f.read(8);need(len(raw)==8 and raw[:4]==b"GGUF" and struct.unpack("<I",raw[4:])[0] in (2,3),"unsupported GGUF header")
        verify(model,manifest,manifest_sha)
        return {"model":str(model/"model.gguf"),"tokenizer":str(model),"artifact_id":expected}
    with directory(model) as fd:
        actual,_,_=inspect_tree(fd,r,readonly=True)
    need(actual==m,"safetensors model tree differs from reviewed bytes")
    verify(model,manifest,manifest_sha)
    return {"model":str(model),"tokenizer":str(model/tokenizer_subpath),"artifact_id":expected}

def engine_command(spec,artifact,profile,context):
    e=spec["engine"];m=artifact["model"];t=artifact["tokenizer"];mode=spec["mode"]
    if e=="vllm":
        args=[sys.executable,"-m","vllm.entrypoints.openai.api_server","--model",m,"--tokenizer",t,"--host","127.0.0.1","--port","8000","--served-model-name",profile,"--max-model-len",str(context),"--tensor-parallel-size","1","--pipeline-parallel-size","1","--load-format","safetensors"]
        if spec["packages"]["vllm"].split("+",1)[0]=="0.36.0":
            # Exact reviewed upstream version: legacy --swap-space removed.
            # KV offloading_size defaults to None (off); setting 0 is not
            # equivalent to None. Explicitly disable both weight offload paths,
            # prefix reuse and extensible VMM cache; no runtime flag fallback.
            args+=["--no-enable-log-requests","--no-enable-prefix-caching","--no-enable-extensible-kv-cache","--cpu-offload-gb","0","--offload-group-size","0"]
        else:
            args+=["--disable-log-requests","--disable-prefix-caching","--swap-space","0","--cpu-offload-gb","0"]
        if mode!="generate":args+=["--runner","pooling"]
    elif e=="sglang":
        args=[sys.executable,"-m","sglang.launch_server","--model-path",m,"--tokenizer-path",t,"--host","127.0.0.1","--port","8000","--served-model-name",profile,"--context-length",str(context),"--tp-size","1","--pp-size","1","--load-format","safetensors","--disable-radix-cache","--enable-metrics"]
        if mode=="embedding":args+=["--is-embedding"]
        # Rerank is model-specific, no speculative custom-code flag.
    else:
        args=[spec["engine_binary"],"--model",m,"--host","127.0.0.1","--port","8000","--alias",profile,"--ctx-size",str(context),"--parallel","1","--n-gpu-layers","all","--split-mode","none","--device","CUDA0","--fit","off","--no-webui","--no-cache-prompt","--cache-reuse","0","--no-slots","--metrics"]
        if spec["engine_revision"]=="b580dc116e822c85138c7dfcfc396ec60645cb23":
            args+=["--cache-ram","0","--no-cache-idle-slots","--ctx-checkpoints","0","--no-kv-unified","--no-kv-unified-preempt"]
        if mode=="embedding":args+=["--embedding"]
        if mode=="rerank":args+=["--reranking"]
    return args

def safe_env():
    # Strip inherited engine flag overrides, secrets, proxies and remote model
    # credentials. Keep the image's reviewed library/device search variables.
    allowed=("PATH","LD_LIBRARY_PATH","CUDA_HOME","CUDA_VISIBLE_DEVICES","NVIDIA_VISIBLE_DEVICES","NVIDIA_DRIVER_CAPABILITIES","LANG","LC_ALL")
    e={k:os.environ[k] for k in allowed if k in os.environ}
    e.update(HOME="/tmp",XDG_CACHE_HOME="/tmp",HF_HOME="/tmp/gf-hf",HF_HUB_OFFLINE="1",TRANSFORMERS_OFFLINE="1",HF_DATASETS_OFFLINE="1",PYTHONDONTWRITEBYTECODE="1",PYTHONUNBUFFERED="1",VLLM_NO_USAGE_STATS="1",DO_NOT_TRACK="1")
    return e
def assert_flags(command,env,run=subprocess.run):
    prefix=command[:3] if command[1:2]==["-m"] else command[:1]
    r=run(prefix+["--help"],capture_output=True,text=True,check=True,timeout=45,env=env)
    helptext=r.stdout+r.stderr
    flags={a for a in command if a.startswith("--")}
    need(all(re.search(r"(?<![A-Za-z0-9_-])"+re.escape(x)+r"(?![A-Za-z0-9_-])",helptext) for x in flags),"reviewed engine CLI does not support required safe flags")

def secret_text(path):
    p=Path(path);resolved=p.resolve(strict=True)
    need(resolved.is_relative_to(p.parent.resolve(strict=True)) and resolved.is_file() and not resolved.stat().st_mode&0o007 and 0<resolved.stat().st_size<=8192,"invalid mounted engine token")
    token=resolved.read_text("utf-8").strip()
    need(24<=len(token)<=4096 and all(33<=ord(x)<=126 for x in token),"invalid mounted API token")
    return token

POSTS={"/v1/completions":"completion","/v1/chat/completions":"chat","/v1/embeddings":"embedding","/v1/rerank":"rerank","/rerank":"rerank","/reranking":"rerank"}
GETS={"/health","/v1/models","/metrics"}
def validated_wire(path,body,profile,mode):
    op=POSTS[path]
    need((mode=="generate" and op in ("chat","completion")) or (mode=="embedding" and op=="embedding") or (mode=="rerank" and op=="rerank"),"operation not enabled in reviewed runtime")
    need(type(body) is dict and body.get("model")==profile,"request model must match profile")
    req={"model":profile,"operation":op,"stream":False}
    if op in ("chat","completion"):
        field="messages" if op=="chat" else "prompt"
        need(set(body)<={"model",field,"max_tokens","temperature","stream","n","stop","top_p","stream_options"} and field in body and type(body.get("n",1)) is int and body.get("n",1)==1,"unsupported generation field")
        req["input"]=body[field];req["stream"]=body.get("stream",False)
        for k in ("max_tokens","temperature","stop","top_p"):
            if k in body:req[k]=body[k]
        if "stream_options" in body:need(body["stream_options"]=={"include_usage":True} and req["stream"] is True,"invalid stream options")
    elif op=="embedding":
        need(set(body)<={"model","input","encoding_format"} and body.get("encoding_format","float")=="float","unsupported embedding field");req["input"]=body.get("input")
    else:
        need(set(body)=={"model","query","documents","top_n"},"unsupported rerank field");req["input"]={k:body[k] for k in ("query","documents","top_n")}
    normalize(req)  # same strict text/inline PNG and no remote URL validation
    return req

def proxy_server(address,upstream_port,profile,mode,token,cert,key,child_alive=lambda:True):
    target=Replica(id="upstream",engine="openai",model=profile,upstream_model=profile,capabilities=("completion","chat","embedding","rerank"),scheme="http",host="127.0.0.1",port=upstream_port,ip="127.0.0.1",max_inflight=32,max_context=16384,max_input_bytes=512*1024)
    tls=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER);tls.minimum_version=ssl.TLSVersion.TLSv1_2;tls.load_cert_chain(cert,key)
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version="HTTP/1.0"
        def log_message(self,*args):pass
        def out(self,status,obj):
            raw=canon(obj);self.send_response(status);self.send_header("Content-Type","application/json");self.send_header("Content-Length",str(len(raw)));self.send_header("Cache-Control","no-store");self.end_headers();self.wfile.write(raw)
        def auth(self):
            values=self.headers.get_all("Authorization") or []
            return len(values)==1 and hmac.compare_digest(values[0].encode("utf-8"),("Bearer "+token).encode())
        def do_GET(self):self.handle_engine("GET")
        def do_POST(self):self.handle_engine("POST")
        def handle_engine(self,method):
            sent=False
            try:
                if self.path not in (GETS if method=="GET" else POSTS):self.out(404,{"error":"route_not_supported"});return
                if self.path!="/health" and not self.auth():self.out(401,{"error":"authentication_required"});return
                if not child_alive():self.out(503,{"error":"engine_unavailable"});return
                body=None;stream=False
                if method=="POST":
                    vals=self.headers.get_all("Content-Length") or []
                    if self.headers.get("Transfer-Encoding") or len(vals)!=1 or not vals[0].isdigit() or not 0<int(vals[0])<=MAX_REQUEST:self.out(400,{"error":"invalid_length"});return
                    if (self.headers.get("Content-Type") or "").split(";",1)[0].strip()!="application/json":self.out(400,{"error":"json_required"});return
                    body=decode(self.rfile.read(int(vals[0])));req=validated_wire(self.path,body,profile,mode);stream=req["stream"]
                end=time.monotonic()+(120 if method=="POST" else 5)
                with response(target,method,self.path,end,body,stream=stream) as (r,sock):
                    if stream:
                        self.send_response(200);self.send_header("Content-Type","text/event-stream");self.send_header("Cache-Control","no-store");self.end_headers();sent=True;total=0
                        while not r.isclosed():
                            left=end-time.monotonic();need(left>0,"stream deadline")
                            if sock.fileno()>=0:sock.settimeout(left)
                            chunk=r.read1(65536)
                            if not chunk:break
                            total+=len(chunk);need(total<=MAX_STREAM,"stream byte limit")
                            self.wfile.write(chunk);self.wfile.flush()
                    else:
                        raw=read_bounded(r,sock,end,MAX_RESPONSE)
                        if self.path=="/health":
                            with response(target,"GET","/v1/models",end) as (mr,ms):
                                listing=decode(read_bounded(mr,ms,end,MAX_RESPONSE))
                            need(type(listing) is dict and type(listing.get("data")) is list and [x.get("id") for x in listing["data"] if type(x) is dict]==[profile],"engine model identity not ready")
                            self.out(200,{"ready":True});return
                        content="text/plain" if self.path=="/metrics" else "application/json"
                        self.send_response(200);self.send_header("Content-Type",content);self.send_header("Content-Length",str(len(raw)));self.send_header("Cache-Control","no-store");self.end_headers();sent=True;self.wfile.write(raw)
            except (ValueError,KeyError,TypeError,UnicodeError,RouterError,RecursionError) as e:
                if not sent:self.out(503 if self.path=="/health" else e.status if isinstance(e,RouterError) else 400,{"error":"engine_request_failed"})
            except OSError:
                if not sent:
                    try:self.out(503 if self.path=="/health" else 502,{"error":"engine_connection_failed"})
                    except OSError:pass
    class Server(http.server.ThreadingHTTPServer):
        daemon_threads=True;request_queue_size=32
        def __init__(self,*args):
            self.capacity=threading.BoundedSemaphore(64);super().__init__(*args)
        def process_request(self,request,client):
            if not self.capacity.acquire(blocking=False):self.shutdown_request(request);return
            try:super().process_request(request,client)
            except BaseException:self.capacity.release();raise
        def process_request_thread(self,request,client):
            timer=None
            try:
                request.settimeout(5)
                try:request=tls.wrap_socket(request,server_side=True)
                except (ssl.SSLError,OSError):self.shutdown_request(request);return
                request.settimeout(120)
                def stop():
                    try:request.shutdown(socket.SHUT_RDWR)
                    except OSError:pass
                timer=threading.Timer(130,stop);timer.daemon=True;timer.start()
                super().process_request_thread(request,client)
            finally:
                if timer:timer.cancel()
                self.capacity.release()
        def handle_error(self,request,client):pass
    return Server(address,Handler)

def run_serving(a):
    s=validate_runtime(read_json(SPEC));need(a.engine==s["engine"],"engine differs from baked runtime")
    need(not s["review_reference"].startswith("evaluation-only:"),"evaluation image cannot launch inference; separately reviewed runtime rebuild required")
    check_build(s)
    artifact=artifact_contract(a.artifact_root,a.engine,a.manifest_sha256,a.review_sha256,a.profile,a.max_context,a.tokenizer_subpath,a.kv_bytes_per_token)
    token=secret_text(TOKEN);report=probe_gpu(s);env=safe_env();command=engine_command(s,artifact,a.profile,a.max_context)
    assert_flags(command,env)
    server=None;p=None
    stop=threading.Event()
    def on_signal(*_):stop.set()
    for sig in (signal.SIGTERM,signal.SIGINT):signal.signal(sig,on_signal)
    try:
        p=subprocess.Popen(command,env=env,start_new_session=True,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        server=proxy_server(("0.0.0.0",PUBLIC_PORT),UPSTREAM_PORT,a.profile,s["mode"],token,TLS_CERT,TLS_KEY,lambda:p.poll() is None)
        server.timeout=0.5
        print(json.dumps({"scope":"DEDICATED_ENGINE_STARTING","engine":s["engine"],"artifact_id":artifact["artifact_id"],"gpu":report,"readiness":"probe required","production_qualified":False}),flush=True)
        while not stop.is_set() and p.poll() is None:server.handle_request()
        return 0 if stop.is_set() else 2
    finally:
        if server:server.server_close()
        if p and p.poll() is None:
            try:os.killpg(p.pid,signal.SIGTERM)
            except ProcessLookupError:pass
            try:p.wait(15)
            except subprocess.TimeoutExpired:
                try:os.killpg(p.pid,signal.SIGKILL)
                except ProcessLookupError:pass
                p.wait(5)

def verify_scan_evidence(context,inspect_path,syft_path,cdx_path,grype_path,db_path):
    from gpu_image_lab import check_scan
    c=verify_context(context);s=c["runtime"];image=decode(Path(inspect_path).read_bytes())
    if type(image) is list and len(image)==1:image=image[0]
    need(type(image) is dict and image.get("Os")=="linux" and image.get("Architecture")=="amd64","invalid local image inspect evidence")
    conf=image.get("Config",{});labels=conf.get("Labels") or {};iid=image.get("Id")
    context_sha=digest(Path(context)/"build-manifest.json")
    need(conf.get("User")=="1000:1000" and conf.get("Entrypoint")==["python3","/app/serving_image.py","run"] and labels.get("gpu-fabric.context-sha256")==context_sha,"image metadata differs from planned build")
    out=check_scan(read_json(syft_path,128*1024*1024),read_json(cdx_path,128*1024*1024),read_json(grype_path,128*1024*1024),read_json(db_path),iid,{"packages":s["packages"]})
    return {**out,"scope":"LOCAL_OCI_SCAN_EVIDENCE_ONLY","context_sha256":context_sha,"engine":s["engine"],"runtime_validated":False,"gpu_execution_verified":False}

def main():
    p=argparse.ArgumentParser(description=__doc__);q=p.add_subparsers(dest="action",required=True)
    for n in ("prepare","plan","check-build"):
        x=q.add_parser(n);x.add_argument("--runtime-spec",required=True)
        if n=="prepare":x.add_argument("--output",required=True)
        if n=="check-build":x.add_argument("--expected-base")
    x=q.add_parser("verify-context");x.add_argument("--context",required=True)
    x=q.add_parser("verify-scan")
    for k in ("context","image-inspect","syft","cdx","grype","db"):x.add_argument("--"+k,required=True)
    for n in ("verify-artifact","run"):
        x=q.add_parser(n);x.add_argument("--engine",choices=sorted(ENGINES),required=True);x.add_argument("--artifact-root",required=True)
        for a in ("manifest-sha256","review-sha256","profile","tokenizer-subpath"):x.add_argument("--"+a,required=True)
        x.add_argument("--max-context",type=int,required=True);x.add_argument("--kv-bytes-per-token",type=int,required=True)
    a=p.parse_args()
    try:
        if a.action=="run":return run_serving(a)
        if a.action=="prepare":result=prepare(a.runtime_spec,a.output)
        elif a.action=="plan":result={"scope":"PLAN_ONLY","runtime":validate_runtime(read_json(a.runtime_spec)),"image_built":False,"gpu_validated":False}
        elif a.action=="verify-context":result={"scope":"OFFLINE_CONTEXT_VERIFIED","engine":verify_context(a.context)["runtime"]["engine"],"image_built":False,"gpu_validated":False}
        elif a.action=="check-build":
            spec=read_json(a.runtime_spec)
            if a.expected_base is not None:need(a.expected_base==spec["base_image"],"build base differs from verified runtime")
            result=check_build(spec)
        elif a.action=="verify-scan":
            result=verify_scan_evidence(a.context,a.image_inspect,a.syft,a.cdx,a.grype,a.db)
            print(json.dumps(result,indent=2));return 0 if result["engineering_scan_passed"] else 2
        else:result={"scope":"REVIEWED_ARTIFACT_BYTES_VERIFIED",**artifact_contract(a.artifact_root,a.engine,a.manifest_sha256,a.review_sha256,a.profile,a.max_context,a.tokenizer_subpath,a.kv_bytes_per_token),"gpu_validated":False}
        print(json.dumps(result,indent=2));return 0
    except (ValueError,KeyError,OSError,RuntimeError,subprocess.SubprocessError,TypeError) as e:
        # Runtime tool output (which may contain proprietary material) is never echoed.
        print(json.dumps({"error":"dedicated engine gate failed","category":type(e).__name__,"gpu_validated":False}));return 2
if __name__=="__main__":raise SystemExit(main())
