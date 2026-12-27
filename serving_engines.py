"""Private, explicitly configured application inference adapter/router.

No driver/model installation, GPU interception, KV access or tenant-selected
network endpoints. All engine dispatches are at-most-one HTTP attempt.
"""
from dataclasses import dataclass,field
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
import base64,binascii,contextlib,hashlib,hmac,http.client,ipaddress,json,math,os,re,secrets,socket,ssl,struct,threading,time,uuid,zlib
from urllib.parse import urlsplit

ID=re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
METRIC=re.compile(r"[A-Za-z_:][A-Za-z0-9_:]*")
LINE=re.compile(r'^([A-Za-z_:][A-Za-z0-9_:]*)(?:\{[^\n]*\})?\s+([-+0-9.eE]+)(?:\s+(\d+))?$')
ENGINES={"vllm","sglang","llama_cpp","openai"}
OPS={"completion","chat","embedding","rerank"}
CAPABILITIES=OPS|{"vision"}
VISION_MAX_IMAGE_BYTES=128*1024
VISION_MAX_IMAGES=2
VISION_MAX_PIXELS=1024*1024
VISION_MAX_BODY=512*1024
PATHS={"completion":"/v1/completions","chat":"/v1/chat/completions","embedding":"/v1/embeddings"}
MAX_REQUEST=1024*1024
MAX_RESPONSE=8*1024*1024
MAX_STREAM=4*1024*1024
MAX_TEXT=256*1024

class RouterError(RuntimeError):
    def __init__(self,status,code,dispatched=False):
        super().__init__(code);self.status=status;self.code=code;self.message=code;self.dispatched=bool(dispatched);self.ambiguous=self.dispatched
    @property
    def public(self):return {"status":self.status,"code":self.code,"dispatched":self.dispatched}

def require(ok,message):
    if not ok:raise ValueError(message)
def ident(x):return type(x) is str and bool(ID.fullmatch(x))
def text(x,n=65536):
    try:return type(x) is str and 0<len(x.encode("utf-8"))<=n and "\x00" not in x
    except UnicodeError:return False
def integer(x,a,b):return type(x) is int and a<=x<=b
def number(x,a,b):return type(x) in (int,float) and math.isfinite(x) and a<=x<=b
def strict_pairs(items):
    d={}
    for k,v in items:
        if k in d:raise ValueError("duplicate JSON field")
        d[k]=v
    return d
def decode(raw):return json.loads(raw,object_pairs_hook=strict_pairs,parse_constant=lambda _:(_ for _ in ()).throw(ValueError("invalid JSON constant")))
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode()
def private_ip(value):
    try:ip=ipaddress.ip_address(value)
    except (ValueError,TypeError):raise ValueError("literal approved private endpoint IP required")
    networks=("10.0.0.0/8","172.16.0.0/12","192.168.0.0/16","fc00::/7")
    require(ip.is_loopback or any(ip in ipaddress.ip_network(n) for n in networks),"public, link-local and metadata endpoints forbidden")
    return ip

def validate_inline_image(uri):
    """Canonical, bounded inline PNG only; never fetch or decode pixels.

    Validate CRCs, fixed-depth noninterlaced structure and a bounded inflate
    of exact scanline bytes. JPEG/metadata and unsupported chunks are rejected
    rather than invoking a general image decoder or trusting just a MIME tag.
    """
    prefix="data:image/png;base64,"
    require(type(uri) is str and uri.startswith(prefix),"only canonical inline PNG is supported")
    encoded=uri[len(prefix):]
    require(4<=len(encoded)<=4*((VISION_MAX_IMAGE_BYTES+2)//3),"inline image exceeds byte ceiling")
    try:raw=base64.b64decode(encoded,validate=True)
    except (binascii.Error,ValueError,UnicodeError):raise ValueError("invalid inline image base64") from None
    require(len(raw)<=VISION_MAX_IMAGE_BYTES and base64.b64encode(raw).decode("ascii")==encoded,"noncanonical/oversized inline image")
    require(raw.startswith(b"\x89PNG\r\n\x1a\n"),"invalid PNG signature")
    point=8;header=None;chunks=[];ended=False
    while point<len(raw):
        require(point+12<=len(raw),"truncated PNG chunk")
        n=struct.unpack_from(">I",raw,point)[0];tag=raw[point+4:point+8];limit=point+12+n
        require(limit<=len(raw),"truncated PNG chunk data")
        data=raw[point+8:point+8+n];crc=struct.unpack_from(">I",raw,point+8+n)[0]
        require((zlib.crc32(tag+data)&0xffffffff)==crc,"invalid PNG CRC")
        point=limit
        if header is None:
            require(tag==b"IHDR" and n==13,"PNG must start with IHDR")
            w,h,depth,color,compression,filter_method,interlace=struct.unpack(">IIBBBBB",data)
            channels={0:1,2:3,4:2,6:4}.get(color)
            require(1<=w<=2048 and 1<=h<=2048 and w*h<=VISION_MAX_PIXELS and depth==8 and channels is not None and (compression,filter_method,interlace)==(0,0,0),"unsupported PNG format or pixel budget")
            header=(w,h,channels)
        elif tag==b"IDAT":
            require(not ended and n>0,"empty or trailing PNG IDAT")
            chunks.append(data)
        elif tag==b"IEND":
            require(n==0 and bool(chunks) and point==len(raw),"invalid PNG termination")
            ended=True;break
        else:raise ValueError("PNG ancillary/unknown chunks not accepted; export stripped PNG")
    require(ended and header is not None,"incomplete PNG")
    w,h,channels=header;stride=w*channels+1;expected=stride*h
    # No decompressor flush: bounded output plus EOF checks prevent bomb
    # inflation beyond the exact allowable scanline size.
    inflater=zlib.decompressobj()
    try:scan=inflater.decompress(b"".join(chunks),expected+1)
    except zlib.error:raise ValueError("invalid PNG compressed scanlines") from None
    require(len(scan)==expected and inflater.eof and not inflater.unused_data and not inflater.unconsumed_tail,"PNG decoded size differs from dimensions")
    require(all(scan[i]<=4 for i in range(0,expected,stride)),"invalid PNG scanline filter")
    return uri

@dataclass(frozen=True)
class Replica:
    id:str
    engine:str
    model:str
    upstream_model:str
    capabilities:tuple
    scheme:str
    host:str
    port:int
    ip:str
    max_inflight:int
    max_context:int
    max_input_bytes:int
    vision_context_units:int=0
    tenant:str|None=None
    health_path:str|None="/health"
    rerank_path:str="/v1/rerank"
    queue_metrics:dict|None=None
    token:str|None=field(default=None,repr=False)
    tls:object=field(default=None,repr=False,compare=False)
    workload:dict|None=field(default=None,repr=False)

def parse_replica(rid,r,env):
    req={"engine","endpoint","model","upstream_model","capabilities","max_inflight","max_context"}
    opt={"connect_ip","ca_file","token_env","health_path","rerank_path","tenant","queue_metrics","max_input_bytes","vision_context_units","workload"}
    require(ident(rid) and type(r) is dict and req<=set(r)<=req|opt,"invalid reviewed replica fields")
    require(type(r["engine"]) is str and r["engine"] in ENGINES and ident(r["model"]) and text(r["upstream_model"],512) and not any(ord(x)<32 for x in r["upstream_model"]),"invalid explicit engine/model identity")
    caps=r["capabilities"]
    require(type(caps) is list and len(caps)>0 and all(type(x) is str and x in CAPABILITIES for x in caps) and len(set(caps))==len(caps),"unsupported reviewed engine capability")
    require(integer(r["max_inflight"],1,128) and integer(r["max_context"],128,131072),"invalid replica capacity")
    max_bytes=r.get("max_input_bytes",65536);require(integer(max_bytes,128,MAX_REQUEST//2),"invalid input byte ceiling")
    vision_units=r.get("vision_context_units",0)
    require(integer(vision_units,0,r["max_context"]) and (("vision" in caps and "chat" in caps and vision_units>0) or ("vision" not in caps and vision_units==0)),"vision requires explicit chat capability and reviewed per-image context budget")
    require(text(r["endpoint"],512),"explicit endpoint required")
    u=urlsplit(r["endpoint"])
    require(u.scheme in ("http","https") and u.hostname and not(u.username or u.password or u.query or u.fragment) and u.path in ("","/") and not any(ord(c)<33 or ord(c)==127 for c in r["endpoint"]),"endpoint must be fixed HTTP(S) origin")
    port=u.port or (443 if u.scheme=="https" else 80);require(integer(port,1,65535),"invalid endpoint port")
    # DNS names require an explicit pinned private IP; no DNS lookup at
    # runtime. TLS still verifies the configured hostname via SNI/SAN.
    try:literal=ipaddress.ip_address(u.hostname)
    except ValueError:literal=None
    ip=private_ip(r.get("connect_ip",u.hostname))
    if literal is not None:require(ip==literal,"endpoint literal and pinned IP mismatch")
    else:require(u.scheme=="https" and "connect_ip" in r and re.fullmatch(r"[a-zA-Z0-9](?:[a-zA-Z0-9.-]*[a-zA-Z0-9])?",u.hostname),"HTTPS hostname requires pinned private IP")
    require(u.scheme=="https" or (literal is not None and ip.is_loopback),"plaintext HTTP only allowed on literal loopback")
    tok=None
    if "token_env" in r:
        require(type(r["token_env"]) is str and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}",r["token_env"]),"invalid operator token variable")
        tok=env.get(r["token_env"]);require(text(tok,8192) and all(33<=ord(c)<=126 for c in tok),"approved engine token missing or invalid")
    ca=r.get("ca_file")
    require(ca is None or (u.scheme=="https" and type(ca) is str and os.path.isabs(ca)),"CA must be explicit local HTTPS file")
    tls=ssl.create_default_context(cafile=ca) if u.scheme=="https" else None
    health=r.get("health_path","/health");require(health in (None,"/health","/healthz","/readyz"),"unsupported reviewed health route")
    rerank=r.get("rerank_path","/v1/rerank");require(rerank in ("/v1/rerank","/rerank","/reranking"),"unsupported rerank route")
    tenant=r.get("tenant");require(tenant is None or ident(tenant),"invalid tenant-bound replica")
    metrics=r.get("queue_metrics")
    require(metrics is None or (type(metrics) is dict and set(metrics)=={"running","waiting"} and all(type(v) is str and METRIC.fullmatch(v) for v in metrics.values()) and metrics["running"]!=metrics["waiting"]),"queue metrics require exact reviewed Prometheus names")
    work=r.get("workload")
    if work is not None:
        fields={"kv_metric","kv_limit","capacity_units","units_per_second","fault_domain"}
        require(type(work) is dict and set(work)==fields and r["engine"]=="vllm" and metrics is not None and set(caps)<= {"completion","chat"},"workload routing requires dedicated reviewed text-generation vLLM and queue metrics")
        require(type(work["kv_metric"]) is str and bool(METRIC.fullmatch(work["kv_metric"])) and work["kv_metric"] not in metrics.values(),"distinct KV metric required")
        require(number(work["kv_limit"],.05,1) and integer(work["capacity_units"],128,10**9) and number(work["units_per_second"],1,10**8) and ident(work["fault_domain"]),"invalid reviewed workload capacity/rate/domain")
        work=dict(work)
    return Replica(rid,r["engine"],r["model"],r["upstream_model"],tuple(caps),u.scheme,u.hostname,port,str(ip),r["max_inflight"],r["max_context"],max_bytes,vision_units,tenant,health,rerank,dict(metrics) if metrics else None,tok,tls,work)

def normalize(request):
    if type(request) is not dict or not {"model","operation","input","stream"}<=set(request)<={"model","operation","input","stream","max_tokens","temperature","top_p","stop"}:
        raise RouterError(400,"invalid_request")
    op=request["operation"];model=request["model"];inp=request["input"];images=0
    if not ident(model) or type(op) is not str or op not in OPS or type(request["stream"]) is not bool:raise RouterError(400,"unsupported_operation")
    if request["stream"] and op not in ("chat","completion"):raise RouterError(400,"stream_not_supported")
    if op=="completion":
        if not text(inp):raise RouterError(400,"invalid_text_input")
        estimate=len(inp.encode())
    elif op=="chat":
        if type(inp) is not list or not 1<=len(inp)<=128:raise RouterError(400,"invalid_chat")
        estimate=0
        for message in inp:
            if type(message) is not dict or set(message)!={"role","content"} or message["role"] not in ("system","user","assistant"):raise RouterError(400,"invalid_chat")
            content=message["content"];estimate+=16
            if text(content):estimate+=len(content.encode());continue
            if message["role"]!="user" or type(content) is not list or not 1<=len(content)<=64:raise RouterError(400,"invalid_chat_content")
            local_images=0
            for block in content:
                if type(block) is not dict:raise RouterError(400,"invalid_vision_content")
                if set(block)=={"type","text"} and block["type"]=="text" and text(block["text"]):estimate+=len(block["text"].encode())
                elif set(block)=={"type","image_url"} and block["type"]=="image_url" and type(block["image_url"]) is dict and set(block["image_url"])=={"url"}:
                    try:validate_inline_image(block["image_url"]["url"])
                    except (ValueError,TypeError,OverflowError,struct.error):raise RouterError(400,"invalid_inline_image") from None
                    local_images+=1;images+=1
                    if images>VISION_MAX_IMAGES:raise RouterError(413,"too_many_images")
                else:raise RouterError(400,"invalid_vision_content")
            if not local_images:raise RouterError(400,"structured_chat_requires_inline_image")
        if images and request["stream"]:raise RouterError(400,"vision_stream_not_supported")
    elif op=="embedding":
        if type(inp) is not list or not 1<=len(inp)<=64 or any(not text(x) for x in inp):raise RouterError(400,"invalid_embedding_input")
        estimate=max(len(x.encode()) for x in inp)
    else:
        if type(inp) is not dict or set(inp)!={"query","documents","top_n"} or not text(inp["query"]) or type(inp["documents"]) is not list or not 1<=len(inp["documents"])<=64 or any(not text(x) for x in inp["documents"]) or not integer(inp["top_n"],1,len(inp["documents"])):raise RouterError(400,"invalid_rerank_input")
        estimate=len(inp["query"].encode())+max(len(x.encode()) for x in inp["documents"])
    if op in ("completion","chat"):
        if not integer(request.get("max_tokens",256),1,8192):raise RouterError(400,"invalid_max_tokens")
        estimate+=request.get("max_tokens",256)
        if "temperature" in request and not number(request["temperature"],0,2):raise RouterError(400,"invalid_temperature")
        if "top_p" in request and not number(request["top_p"],0,1):raise RouterError(400,"invalid_top_p")
        if "stop" in request:
            stops=request["stop"] if isinstance(request["stop"],list) else [request["stop"]]
            if not 1<=len(stops)<=4 or any(not text(x,128) for x in stops):raise RouterError(400,"invalid_stop")
    elif set(request)-{"model","operation","input","stream"}:raise RouterError(400,"unexpected_generation_parameter")
    # Serialize to detach caller-owned mutable objects, and bound the whole
    # request rather than only the largest value. Byte budget is conservative,
    # not a model-tokenizer measurement.
    try:data=canonical(request)
    except (ValueError,TypeError,UnicodeError,RecursionError):raise RouterError(400,"invalid_request")
    if len(data)>(VISION_MAX_BODY if images else MAX_REQUEST):raise RouterError(413,"request_too_large")
    return decode(data),estimate,len(data),images

class PinnedHTTPS(http.client.HTTPSConnection):
    def __init__(self,r,timeout):
        super().__init__(r.host,r.port,timeout=timeout,context=r.tls);self.pinned=r.ip
    def connect(self):
        raw=socket.create_connection((self.pinned,self.port),self.timeout)
        try:self.sock=self._context.wrap_socket(raw,server_hostname=self.host)
        except BaseException:raw.close();raise

@contextlib.contextmanager
def response(replica,method,path,deadline,body=None,stream=False,dispatch=None):
    conn=None;sock=None;sent=False;timer=None;expired=threading.Event()
    try:
        remaining=deadline-time.monotonic()
        if remaining<=0:raise TimeoutError()
        conn=(PinnedHTTPS(replica,remaining) if replica.scheme=="https" else http.client.HTTPConnection(replica.ip,replica.port,timeout=remaining))
        conn.connect();sock=conn.sock
        remaining=deadline-time.monotonic()
        if remaining<=0:raise TimeoutError()
        sock.settimeout(remaining)
        # http.client may internally read continuously arriving bytes without
        # honoring the total application deadline. Shut down this connection
        # at the absolute deadline, including while waiting for headers/lines.
        def abort_at_deadline():
            expired.set()
            try:sock.shutdown(socket.SHUT_RDWR)
            except OSError:pass
        timer=threading.Timer(remaining,abort_at_deadline);timer.daemon=True;timer.start()
        headers={"Accept":"text/event-stream" if stream else "application/json"}
        if path=="/metrics":headers["Accept"]="text/plain"
        if replica.token:headers["Authorization"]="Bearer "+replica.token
        raw=None
        if body is not None:
            raw=canonical(body)
            if len(raw)>MAX_REQUEST:raise RouterError(413,"request_too_large")
            headers["Content-Type"]="application/json"
        if dispatch:dispatch();sent=True
        conn.request(method,path,body=raw,headers=headers)
        r=conn.getresponse()
        if r.status!=200:raise RouterError(503 if r.status in (429,503) or r.status>=500 else 502,"engine_unavailable" if r.status in (429,503) or r.status>=500 else "engine_response_rejected",sent)
        ctype=(r.getheader("Content-Type") or "").split(";",1)[0].strip().lower()
        if stream and ctype!="text/event-stream":raise RouterError(502,"invalid_engine_stream",sent)
        if path not in ("/health","/healthz","/readyz","/metrics") and not stream and ctype!="application/json" and not ctype.endswith("+json"):raise RouterError(502,"invalid_engine_content_type",sent)
        yield r,sock
    except RouterError:raise
    except (TimeoutError,socket.timeout):raise RouterError(504,"engine_timeout",sent) from None
    except (OSError,http.client.HTTPException,ssl.SSLError,ValueError,UnicodeError,RecursionError):
        if expired.is_set() or time.monotonic()>=deadline:raise RouterError(504,"engine_timeout",sent) from None
        raise RouterError(503 if not sent else 502,"engine_connection_failed" if not sent else "invalid_engine_response",sent) from None
    finally:
        if timer:timer.cancel()
        if conn:conn.close()

def read_bounded(r,sock,deadline,limit):
    result=bytearray()
    while not r.isclosed():
        left=deadline-time.monotonic()
        if left<=0:raise TimeoutError()
        if sock is not None and sock.fileno()>=0:sock.settimeout(left)
        b=r.read1(min(65536,limit+1-len(result)))
        if not b:break
        result.extend(b)
        if len(result)>limit:raise ValueError("response too large")
    if time.monotonic()>deadline:raise TimeoutError()
    if r.length not in (None,0):raise ValueError("truncated declared response body")
    return bytes(result)

def usage(value,op,maximum=8192):
    if value is None or value=={}:return None
    if type(value) is not dict:raise ValueError("invalid usage")
    for key in ("prompt_tokens","input_tokens","completion_tokens","output_tokens","total_tokens"):
        if key in value and not integer(value[key],0,2**31-1):raise ValueError("invalid token count")
    # OpenAI counts and explicitly normalized compatible engine counts.
    inp=value.get("prompt_tokens",value.get("input_tokens"));out=value.get("completion_tokens",value.get("output_tokens"))
    total=value.get("total_tokens")
    if op in ("embedding","rerank"):
        if inp is None and total is not None:inp=total
        if out is None:out=0
    if not integer(inp,0,2**31-1) or not integer(out,0,maximum) or (total is not None and (not integer(total,0,2**31-1) or total!=inp+out)):
        raise ValueError("invalid engine usage counts")
    if op in ("embedding","rerank") and out!=0:raise ValueError("unexpected generated usage")
    if "input_tokens" in value and value["input_tokens"]!=inp or "output_tokens" in value and value["output_tokens"]!=out:raise ValueError("inconsistent usage aliases")
    return {"input_tokens":inp,"output_tokens":out}

def finish_reason(value):
    if value not in ("stop","length","content_filter"):raise ValueError("unsupported engine finish reason")
    return value

def answer(replica,req,raw,public):
    if type(raw) is not dict or raw.get("error"):raise ValueError("engine error")
    reported=raw.get("model")
    if reported is not None and reported!=replica.upstream_model:raise ValueError("engine model identity mismatch")
    op=req["operation"];maximum=req.get("max_tokens",256)
    result={**public,"usage":usage(raw.get("usage"),op,maximum)}
    if op in ("chat","completion"):
        choices=raw.get("choices")
        if type(choices) is not list or len(choices)!=1 or type(choices[0]) is not dict:raise ValueError("invalid completion choice")
        c=choices[0]
        if type(c.get("index",0)) is not int or c.get("index",0)!=0:raise ValueError("invalid choice index")
        if op=="chat":
            message=c.get("message")
            if type(message) is not dict or message.get("role")!="assistant" or message.get("tool_calls") or message.get("function_call"):raise ValueError("unsupported generated chat message")
            x=message.get("content")
        else:x=c.get("text")
        if type(x) is not str or len(x.encode())>MAX_TEXT:raise ValueError("invalid generated text")
        result.update(text=x,finish_reason=finish_reason(c.get("finish_reason")))
    elif op=="embedding":
        data=raw.get("data");n=len(req["input"])
        if type(data) is not list or len(data)!=n:raise ValueError("incorrect embedding count")
        out={};dim=None
        for item in data:
            if type(item) is not dict or not integer(item.get("index"),0,n-1) or item["index"] in out:raise ValueError("invalid embedding index")
            vec=item.get("embedding")
            if type(vec) is not list or not 1<=len(vec)<=8192 or any(type(x) not in (int,float) or not math.isfinite(x) or abs(x)>1e12 for x in vec) or (dim is not None and dim!=len(vec)):raise ValueError("invalid embedding vector")
            out[item["index"]]=vec;dim=len(vec)
        result["embeddings"]=[out[i] for i in range(n)]
    else:
        data=raw.get("results");n=len(req["input"]["documents"]);top=req["input"]["top_n"]
        if type(data) is not list or len(data)!=top:raise ValueError("incorrect rerank count")
        seen=set();out=[]
        for item in data:
            if type(item) is not dict or not integer(item.get("index"),0,n-1) or item["index"] in seen or not number(item.get("relevance_score"),-1e12,1e12):raise ValueError("invalid rerank score/index")
            seen.add(item["index"]);out.append({"index":item["index"],"relevance_score":item["relevance_score"]})
        result["results"]=out
    return result

def wire(replica,req):
    op=req["operation"];body={"model":replica.upstream_model}
    if op in ("completion","chat"):
        body["prompt" if op=="completion" else "messages"]=req["input"]
        body.update(max_tokens=req.get("max_tokens",256),stream=req["stream"],temperature=req.get("temperature",0),n=1)
        for k in ("top_p","stop"):
            if k in req:body[k]=req[k]
        if req["stream"]:body["stream_options"]={"include_usage":True}
    elif op=="embedding":body.update(input=req["input"],encoding_format="float")
    else:body.update(req["input"])
    return PATHS.get(op,replica.rerank_path),body

def parse_queue(raw,names,kv_metric=None):
    found={};kv=[];seen=set()
    for line in raw.decode("utf-8").splitlines():
        match=LINE.fullmatch(line.strip())
        if not match:
            if kv_metric is not None and any(re.match(r"^"+re.escape(metric)+r"(?:\{|\s|$)",line.strip()) for metric in (*names.values(),kv_metric)):raise ValueError("malformed reviewed workload gauge")
            continue
        if kv_metric is not None and match[1] in (*names.values(),kv_metric) and match[3] is not None:
            raise ValueError("timestamped reviewed workload gauge")
        if match[1]==kv_metric:
            v=float(match[2])
            if not number(v,0,1):raise ValueError("invalid KV metric")
            kv.append(v)
        if match[1] not in names.values():continue
        v=float(match[2])
        if not number(v,0,10**6) or int(v)!=v:raise ValueError("invalid queue metrics")
        if kv_metric is not None and match[1] in seen:raise ValueError("ambiguous reviewed queue gauge")
        seen.add(match[1]);found[match[1]]=max(found.get(match[1],0),int(v))
    if set(found)!=set(names.values()):raise ValueError("configured queue metrics absent")
    result={k:found[name] for k,name in names.items()}
    if kv_metric is not None:
        if len(kv)!=1:raise ValueError("KV gauge missing or ambiguous; require exactly one reviewed replica sample")
        result["kv_fraction"]=kv[0]
    return result

@dataclass
class Reservation:
    replica_id:str
    tenant:str
    request:dict=field(repr=False)
    prefix:bytes|None=field(repr=False)
    id:str=field(default_factory=lambda:"gf-"+uuid.uuid4().hex)
    created:int=field(default_factory=lambda:int(time.time()))
    state:str="reserved"
    locality:object=field(default=None,repr=False)
    work_units:int=0

class ServingRouter:
    def __init__(self,config,env=None):
        require(type(config) is dict and {"replicas"}<=set(config)<={"replicas","prefix_affinity","health_ttl_seconds","tenant_models","tenant_max_inflight","tenant_sla_seconds"},"invalid serving configuration")
        raw=config["replicas"];require(type(raw) is dict and 1<=len(raw)<=128,"1–128 reviewed serving replicas required")
        self.replicas={rid:parse_replica(rid,r,os.environ if env is None else env) for rid,r in raw.items()}
        for model in {r.model for r in self.replicas.values()}:
            configured=[r.workload is not None for r in self.replicas.values() if r.model==model]
            require(all(configured) or not any(configured),"mixed guarded/unguarded replicas for same model")
        self.sla=config.get("tenant_sla_seconds",{})
        require(type(self.sla) is dict and all(ident(k) and number(v,.1,120) for k,v in self.sla.items()),"invalid tenant routing target")
        self.sla=dict(self.sla)
        self.enable_affinity=config.get("prefix_affinity",False);require(type(self.enable_affinity) is bool,"invalid affinity setting")
        self.ttl=config.get("health_ttl_seconds",15);require(integer(self.ttl,2,120),"health freshness must be 2–120s")
        self.tenant_models=config.get("tenant_models")
        models={r.model for r in self.replicas.values()}
        if self.tenant_models is not None:
            require(type(self.tenant_models) is dict and all(ident(t) and isinstance(xs,list) and xs and all(type(x) is str and x in models for x in xs) for t,xs in self.tenant_models.items()),"invalid tenant-model authorization")
            self.tenant_models={t:frozenset(xs) for t,xs in self.tenant_models.items()}
        self.tenant_caps=config.get("tenant_max_inflight",{})
        require(type(self.tenant_caps) is dict and all(ident(t) and integer(v,1,128) for t,v in self.tenant_caps.items()),"invalid tenant-local capacity")
        self.tenant_caps=dict(self.tenant_caps)
        self.lock=threading.RLock();self.probe_lock=threading.Lock();self.active={}
        self.stats={k:{"healthy":False,"checked":None,"running":None,"waiting":None,"inflight":0,"reason":"not_checked","assigned":0,"epoch":0,"kv_fraction":None,"work_units":0} for k in self.replicas}
        self.affinity=OrderedDict();self.affinity_secret=secrets.token_bytes(32);self.health_failure_hook=None
    @property
    def replica_limits(self):return {k:r.max_inflight for k,r in self.replicas.items()}
    def models(self,tenant):
        out={}
        for r in self.replicas.values():
            if (r.tenant is not None and r.tenant!=tenant) or (self.tenant_models is not None and r.model not in self.tenant_models.get(tenant,())):continue
            out.setdefault(r.model,set()).update(r.capabilities)
        return [{"id":k,"capabilities":sorted(v)} for k,v in sorted(out.items())]
    def _probe(self,r,deadline):
        try:
            if r.health_path:
                with response(r,"GET",r.health_path,deadline) as (resp,sock):read_bounded(resp,sock,deadline,64*1024)
            with response(r,"GET","/v1/models",deadline) as (resp,sock):
                obj=decode(read_bounded(resp,sock,deadline,MAX_REQUEST))
            data=obj.get("data") if type(obj) is dict else None
            if type(data) is not list or not any(type(x) is dict and x.get("id")==r.upstream_model for x in data):raise ValueError("model not ready")
            metrics={"running":None,"waiting":None,"kv_fraction":None}
            if r.queue_metrics:
                with response(r,"GET","/metrics",deadline) as (resp,sock):metrics=parse_queue(read_bounded(resp,sock,deadline,MAX_RESPONSE),r.queue_metrics,r.workload["kv_metric"] if r.workload else None)
            return {"healthy":True,"checked":time.monotonic(),"reason":"ready",**metrics}
        except (RouterError,ValueError,UnicodeError,OSError,RecursionError,OverflowError):
            return {"healthy":False,"checked":time.monotonic(),"reason":"probe_failed","running":None,"waiting":None,"kv_fraction":None}
    def refresh_health(self,replica_ids=None,timeout_seconds=3,*,require_fresh=False):
        if not number(timeout_seconds,0.1,10):raise ValueError("invalid health deadline")
        ids=list(self.replicas if replica_ids is None else replica_ids)
        if not ids:return [] if require_fresh else self.status()
        if any(k not in self.replicas for k in ids):raise ValueError("unknown replica")
        if not self.probe_lock.acquire(blocking=False):return [] if require_fresh else self.status()
        refreshed=set()
        try:
            deadline=time.monotonic()+timeout_seconds
            with self.lock:epochs={k:self.stats[k]["epoch"] for k in ids}
            with ThreadPoolExecutor(max_workers=min(16,len(ids))) as pool:
                values=list(pool.map(lambda k:self._probe(self.replicas[k],deadline),ids))
            failures=[]
            with self.lock:
                for k,v in zip(ids,values):
                    # A probe begun before a later dispatch failure must not
                    # overwrite the newer health embargo.
                    if epochs[k]==self.stats[k]["epoch"]:
                        if not v["healthy"] and self.stats[k]["reason"]!="probe_failed":
                            failures.append(k)
                        self.stats[k].update(v);refreshed.add(k)
            if self.health_failure_hook is not None:
                for k in failures:self.health_failure_hook(k)
        finally:self.probe_lock.release()
        result=self.status()
        return [r for r in result if r["id"] in refreshed] if require_fresh else result
    def status(self):
        with self.lock:
            now=time.monotonic();out=[]
            for k,r in self.replicas.items():
                s=self.stats[k];age=None if s["checked"] is None else max(0,now-s["checked"])
                out.append({"id":k,"engine":r.engine,"model":r.model,"capabilities":list(r.capabilities),"max_inflight":r.max_inflight,"healthy":bool(s["healthy"] and age is not None and age<=self.ttl),"health_age_seconds":age,"reason":"stale" if age is not None and age>self.ttl else s["reason"],"local_inflight":s["inflight"],"observed_running":s["running"],"observed_waiting":s["waiting"],"assigned":s["assigned"]})
                if r.workload:
                    out[-1].update(fault_domain=r.workload["fault_domain"],observed_kv_fraction=s["kv_fraction"],local_work_units=s["work_units"],workload_capacity_units=r.workload["capacity_units"],workload_routing=True)
            return out
    health=status
    def _prefix(self,t,req):
        if not self.enable_affinity or req["operation"] not in ("completion","chat"):return None
        if req["operation"]=="chat" and any(type(m["content"]) is not str for m in req["input"]):return None
        prompt=req["input"] if req["operation"]=="completion" else "\n".join(m["role"]+":"+m["content"] for m in req["input"])
        raw=prompt.encode()[:512]
        if len(raw)<32:return None
        return hmac.new(self.affinity_secret,canonical([t,req["model"],req["operation"]])+b"\0"+raw,hashlib.sha256).digest()
    def _trim_affinity(self,now):
        while self.affinity and (len(self.affinity)>4096 or next(iter(self.affinity.values()))[1]<now-300):self.affinity.popitem(last=False)
    def _workload_score(self,r,s,units,preferred,domain_load,target):
        """Admission uses conservative headroom; ranking only estimates service.
        Known local reserved units may overlap reported KV; subtract anyway.
        A different fault domain is preferred within a small bounded latency band.
        """
        w=r.workload;kv=s["kv_fraction"]
        if kv is None or s["waiting"] is None or s["running"] is None:return None
        headroom=math.floor(w["capacity_units"]*max(0,w["kv_limit"]-kv))
        if units+s["work_units"]>headroom:return None
        # Queue count has unknown work size; use one nominal context per waiting
        # request. Running remote work is represented conservatively by KV.
        queue_work=s["waiting"]*r.max_context
        projected=(s["work_units"]+units+queue_work+kv*w["capacity_units"])/w["units_per_second"]
        # 100ms or 5% target, capped 250ms: domain/affinity cannot override
        # a distinct predicted latency band or a missed-target classification.
        band=min(.25,max(.1,target*.05)) if target is not None else .1
        return (target is not None and projected>target,math.floor(projected/band),domain_load.get(w["fault_domain"],0),projected,not preferred,s["assigned"],r.id)
    def reserve(self,tenant,request,allowed_replicas=None,preferred_replica=None):
        if not ident(tenant):raise RouterError(403,"invalid_tenant")
        req,estimate,size,images=normalize(request)
        if self.tenant_models is not None and req["model"] not in self.tenant_models.get(tenant,()):raise RouterError(403,"model_not_authorized")
        allowed=[r for r in self.replicas.values() if r.model==req["model"] and (r.tenant is None or r.tenant==tenant)]
        if not allowed:raise RouterError(404,"model_not_found")
        supported=[r for r in allowed if req["operation"] in r.capabilities and (not images or "vision" in r.capabilities)]
        if not supported:raise RouterError(400,"model_capability_not_supported")
        supported=[r for r in supported if estimate+images*r.vision_context_units<=r.max_context and size<=r.max_input_bytes]
        if not supported:raise RouterError(413,"configured_context_or_byte_budget")
        if allowed_replicas is not None:
            if not isinstance(allowed_replicas,(set,frozenset)) or not allowed_replicas<=set(self.replicas):raise RouterError(400,"invalid_replica_admission")
            supported=[r for r in supported if r.id in allowed_replicas]
            if not supported:raise RouterError(503,"no_admitted_replica")

        now=time.monotonic()
        with self.lock:
            stale=[r.id for r in supported if self.stats[r.id]["checked"] is None or now-self.stats[r.id]["checked"]>self.ttl]
        if stale:self.refresh_health(stale)
        with self.lock:
            now=time.monotonic();key=self._prefix(tenant,req);self._trim_affinity(now)
            if sum(x.tenant==tenant for x in self.active.values())>=self.tenant_caps.get(tenant,128):raise RouterError(429,"tenant_local_inflight_limit")
            candidates=[];healthy=False
            domain_load={}
            for active in self.active.values():
                rr=self.replicas[active.replica_id]
                if rr.workload:
                    d=rr.workload["fault_domain"]
                    domain_load[d]=domain_load.get(d,0)+1
            for r in supported:
                s=self.stats[r.id]
                if not s["healthy"] or s["checked"] is None or now-s["checked"]>self.ttl:continue
                healthy=True
                running=max(s["inflight"],s["running"] if s["running"] is not None else 0)
                if running>=r.max_inflight:continue
                waiting=s["waiting"]
                if waiting is not None and waiting>=r.max_inflight:continue
                pressure=(running+(waiting or 0))/r.max_inflight
                # Affinity is only a tie-break after capacity and queue pressure.
                preferred=(preferred_replica==r.id if preferred_replica is not None else key is not None and self.affinity.get(key,(None,0))[0]==r.id)
                if r.workload:
                    score=self._workload_score(r,s,estimate,preferred,domain_load,self.sla.get(tenant))
                    if score is None:continue
                else:score=(pressure,running/r.max_inflight,waiting is None,not preferred,s["assigned"],r.id)
                candidates.append((score,r))
            if not candidates:raise RouterError(429 if healthy else 503,"replica_capacity_exhausted" if healthy else "no_healthy_replica")
            r=min(candidates,key=lambda item:item[0])[1]
            lease=Reservation(r.id,tenant,req,key,work_units=estimate if r.workload else 0);self.active[lease.id]=lease;self.stats[r.id]["inflight"]+=1;self.stats[r.id]["assigned"]+=1;self.stats[r.id]["work_units"]+=lease.work_units
            return lease
    def _begin(self,reservation,request):
        with self.lock:
            if self.active.get(reservation.id) is not reservation or reservation.state!="reserved":raise RouterError(409,"reservation_not_available")
            if request is not None and normalize(request)[0]!=reservation.request:raise RouterError(409,"reservation_request_mismatch")
            reservation.state="invoking"
        return self.replicas[reservation.replica_id],reservation.request
    def _dispatch(self,reservation):
        with self.lock:
            if self.active.get(reservation.id) is not reservation or reservation.state!="invoking":raise RouterError(409,"reservation_not_available")
            r=self.replicas[reservation.replica_id]
            if r.workload:
                # A durable bind, stream consumer or network connection may
                # delay dispatch after reserve. Recheck the latest local
                # admission sample before sending any application bytes.
                s=self.stats[r.id];w=r.workload
                if not s["healthy"] or s["checked"] is None or time.monotonic()-s["checked"]>self.ttl or any(s[k] is None for k in ("kv_fraction","running","waiting")):
                    raise RouterError(503,"workload_observation_unavailable")
                headroom=math.floor(w["capacity_units"]*max(0,w["kv_limit"]-s["kv_fraction"]))
                if s["work_units"]>headroom or s["running"]>=r.max_inflight or s["waiting"]>=r.max_inflight:
                    raise RouterError(429,"workload_admission_changed")
            reservation.state="dispatched"
    def _success(self,reservation):
        with self.lock:
            if reservation.state!="dispatched":raise RouterError(502,"invalid_dispatch_state",True)
            reservation.state="completed"
            if reservation.prefix:
                self.affinity.pop(reservation.prefix,None);self.affinity[reservation.prefix]=(reservation.replica_id,time.monotonic());self._trim_affinity(time.monotonic())
    def _failure(self,reservation,error):
        with self.lock:
            reservation.state="failed"
            if error.dispatched or error.status in (503,504):
                state=self.stats[reservation.replica_id];state.update(healthy=False,checked=time.monotonic(),reason="dispatch_failed",epoch=state["epoch"]+1)
    def _public(self,reservation):return {"id":reservation.id,"model":reservation.request["model"],"created":reservation.created}
    def release(self,reservation):
        with self.lock:
            if self.active.get(reservation.id) is not reservation:return
            del self.active[reservation.id];self.stats[reservation.replica_id]["inflight"]-=1;self.stats[reservation.replica_id]["work_units"]-=reservation.work_units
            reservation.request={};reservation.prefix=None;reservation.locality=None;reservation.state="released"
    def invoke(self,reservation,request=None,timeout_seconds=30):
        if not number(timeout_seconds,0.1,120):raise RouterError(400,"invalid_deadline")
        r,req=self._begin(reservation,request);public=self._public(reservation)
        if req["stream"]:
            reservation.state="failed";raise RouterError(400,"stream_requires_stream_dispatch")
        start=time.monotonic();deadline=start+timeout_seconds;path,body=wire(r,req)
        try:
            with response(r,"POST",path,deadline,body,dispatch=lambda:self._dispatch(reservation)) as (resp,sock):
                raw=decode(read_bounded(resp,sock,deadline,MAX_RESPONSE))
                result=answer(r,req,raw,public)
            result.update(replica=r.id,engine=r.engine,timing={"wall_s":time.monotonic()-start,"ttft_s":None})
            self._success(reservation);return result
        except RouterError as e:self._failure(reservation,e);raise
        except (ValueError,UnicodeError,TypeError,RecursionError,OverflowError):e=RouterError(502,"invalid_engine_response",reservation.state=="dispatched");self._failure(reservation,e);raise e from None
    def stream(self,reservation,request=None,timeout_seconds=30):
        if not number(timeout_seconds,0.1,120):raise RouterError(400,"invalid_deadline")
        r,req=self._begin(reservation,request);public=self._public(reservation)
        if not req["stream"]:
            reservation.state="failed";raise RouterError(400,"stream_not_requested")
        start=time.monotonic();deadline=start+timeout_seconds;path,body=wire(r,req)
        text_parts=[];size=total=0;ttft=None;reason=None;count=None;done=False;last_usage=None
        try:
            with response(r,"POST",path,deadline,body,stream=True,dispatch=lambda:self._dispatch(reservation)) as (resp,sock):
                event=[]
                while not done and not resp.isclosed():
                    left=deadline-time.monotonic()
                    if left<=0:raise TimeoutError()
                    if sock.fileno()>=0:sock.settimeout(left)
                    line=resp.readline(131073)
                    if not line:break
                    total+=len(line)
                    if len(line)>131072 or total>MAX_STREAM:raise ValueError("SSE response exceeds bound")
                    stripped=line.rstrip(b"\r\n")
                    if stripped.startswith(b":"):continue
                    if stripped.startswith(b"data:"):
                        event.append(stripped[5:].lstrip(b" "));continue
                    if stripped or not event:continue
                    payload=b"\n".join(event);event=[]
                    if payload==b"[DONE]":done=True;break
                    obj=decode(payload)
                    if type(obj) is not dict or obj.get("error"):raise ValueError("SSE error")
                    if obj.get("model") is not None and obj["model"]!=r.upstream_model:raise ValueError("stream model mismatch")
                    choices=obj.get("choices")
                    if type(choices) is not list or len(choices)>1:raise ValueError("invalid SSE choices")
                    if choices:
                        choice=choices[0]
                        if type(choice) is not dict or type(choice.get("index",0)) is not int or choice.get("index",0)!=0:raise ValueError("invalid stream choice")
                        if req["operation"]=="chat":
                            delta=choice.get("delta")
                            if type(delta) is not dict or delta.get("tool_calls") or delta.get("function_call") or delta.get("role") not in (None,"assistant"):raise ValueError("unsupported chat stream delta")
                            value=delta.get("content","")
                            if value is None:value=""
                        else:value=choice.get("text","")
                        if type(value) is not str:raise ValueError("invalid stream text")
                        if value:
                            if reason is not None:raise ValueError("text after terminal finish")
                            size+=len(value.encode())
                            if size>MAX_TEXT:raise ValueError("stream text exceeds bound")
                            if ttft is None:ttft=time.monotonic()-start
                            text_parts.append(value)
                            for i in range(0,len(value),1024):yield {"type":"delta","text":value[i:i+1024]}
                        if choice.get("finish_reason") is not None:
                            fin=finish_reason(choice["finish_reason"])
                            if reason is not None and fin!=reason:raise ValueError("conflicting finish")
                            reason=fin
                    # Some engines send progressive usage. Do not settle on
                    # an earlier partial count: only usage at/after a terminal
                    # finish is authoritative for this adapter.
                    if obj.get("usage") is not None:
                        u=usage(obj["usage"],req["operation"],req.get("max_tokens",256))
                        if u is not None:
                            if last_usage and (u["input_tokens"]!=last_usage["input_tokens"] or u["output_tokens"]<last_usage["output_tokens"]):raise ValueError("nonmonotonic stream usage")
                            last_usage=u
                            if reason is not None:
                                if count is not None and u!=count:raise ValueError("conflicting terminal usage")
                                count=u
                if not done or reason is None:
                    if time.monotonic()>=deadline:raise TimeoutError()
                    raise ValueError("incomplete SSE stream")
            result={**public,"text":"".join(text_parts),"finish_reason":reason,"usage":count,"replica":r.id,"engine":r.engine,"timing":{"wall_s":time.monotonic()-start,"ttft_s":ttft}}
            self._success(reservation);yield {"type":"done","result":result}
        except GeneratorExit:
            if reservation.state!="completed":self._failure(reservation,RouterError(502,"stream_abandoned",reservation.state=="dispatched"))
            raise
        except RouterError as e:self._failure(reservation,e);raise
        except (ValueError,UnicodeError,TypeError,RecursionError,OverflowError):e=RouterError(502,"invalid_engine_stream",reservation.state=="dispatched");self._failure(reservation,e);raise e from None
    def execute(self,tenant,request,emit=None,timeout_seconds=30):
        lease=self.reserve(tenant,request)
        try:
            if not lease.request["stream"]:return self.invoke(lease,timeout_seconds=timeout_seconds)
            if emit is None:raise RouterError(400,"stream_callback_required")
            events=self.stream(lease,timeout_seconds=timeout_seconds)
            try:
                for event in events:
                    if event["type"]=="delta":emit(event["text"])
                    else:return event["result"]
            finally:events.close()
            raise RouterError(502,"incomplete_engine_stream",True)
        finally:self.release(lease)
