import os,json,argparse,hashlib,hmac,math,socket
from api_contract import route,validate,document
from ingress import Ingress,HeaderReader,MAX_BODY,MIB
from credentials import TokenFile,digests
from enterprise_identity import EnterpriseIdentity
from pgstore import StorageUnavailable
from sqlite_security import SQLITE_ENABLED,SQLITE_OPERATIONAL_ERRORS
STORAGE_ERRORS=(StorageUnavailable,)+SQLITE_OPERATIONAL_ERRORS
STREAM_ERRORS=(OSError,)+STORAGE_ERRORS
from pathlib import Path,PurePosixPath
import threading, time, ssl, signal, sys
from urllib.parse import urlsplit,parse_qs
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from hub import Hub,Policy,WorkerPolicy,OrgPolicy
from broker import BrokerError,describe
from storage import from_config
from compliance import Compliance
from release_gate import check_bom
from serving_protocol import ServingProtocol,ProtocolError,ROUTES as SERVING_ROUTES, MAX_BODY as SERVING_MAX_BODY
from serving_plane import PlaneError
from ops_capacity import overview as ops_overview
from resource_accounting import report as resource_accounting
from enterprise_ops import planning_overview,diagnostic_snapshot,diagnostic_export
def auth_config(config,credential_file=None):
    bindings={};tenants={};workers={};estimators={"matmul":describe}
    def key(env,role,name,actor=None):
        if not isinstance(env,str) or not env or env in bindings:raise ValueError("duplicate/invalid credential name")
        bindings[env]=(role,name,actor) if actor else (role,name)
    key(config["admin_token_env"],"admin","admin")
    if config.get("metrics_token_env"):key(config["metrics_token_env"],"metrics","monitor")
    for n,v in config["tenants"].items():
        d=dict(v);env=d.pop("token_env",None)
        if env:key(env,"tenant",n)
        d["profiles"]=tuple(d["profiles"]);tenants[n]=Policy(**d)
    for actor,v in config.get("tenant_keys",{}).items():
        if v["tenant"] not in tenants or v["scope"] not in ("read","submit","full"):raise ValueError("invalid named tenant credential")
        role={"read":"tenant_read","submit":"tenant_submit","full":"tenant"}[v["scope"]]
        key(v["token_env"],role,v["tenant"],actor)
    for actor,v in config.get("operator_keys",{}).items():
        if v["role"] not in ("operator","viewer"):raise ValueError("invalid operator role")
        key(v["token_env"],v["role"],actor,actor)
    for actor,v in config.get("hardware_observers",{}).items():
        key(v["token_env"],"hardware_observer",actor)
    for n,v in config["workers"].items():
        d=dict(v);key(d.pop("token_env"),"worker",n);workers[n]=WorkerPolicy(**d)
    # Bind every actual model profile (not only the Worker's primary alias)
    # to the immutable contract on each heterogeneous slice.
    from software_slices import parse_layout
    bound={}
    for w in workers.values():
        if w.backend!="vllm" or w.software_slices is None:continue
        layout=parse_layout(w.software_slices,"vllm")
        for alias in (layout.profiles if layout.heterogeneous else (w.profile,)):
            bound.setdefault(alias,[]).append(layout.model_contract(alias))
    profiles=config.get("inference_profiles",{})
    if not set(bound)<=set(profiles):raise ValueError("slice references missing inference profile")
    for alias,p in profiles.items():
        from inference import VLLMBackend
        contracts=bound.get(alias,[])
        if contracts:
            from model_manifest import verify
            model=Path(p["model"]).resolve();tokenizer=Path(p["tokenizer_path"]).resolve()
            if not tokenizer.is_relative_to(model):raise ValueError("slice tokenizer must be inside approved model")
            relative=tokenizer.relative_to(model).as_posix()
            for contract in contracts:
                if (contract.model_manifest_sha256!=p.get("model_manifest_sha256") or contract.kv_bytes_per_token!=p["kv_bytes_per_token"] or contract.max_context!=p.get("max_context",4096) or contract.tokenizer_subpath!=relative):
                    raise ValueError("model slice and Hub estimator contract mismatch")
            if not p.get("model_manifest_path"):raise ValueError("reviewed manifest needed for slice estimator")
            verify(model,p["model_manifest_path"],p["model_manifest_sha256"])
        estimator=VLLMBackend(p["model"],p["tokenizer_path"],p["kv_bytes_per_token"],p.get("max_context",4096))
        estimators[alias]=estimator.describe
    principals=TokenFile(credential_file,bindings) if credential_file else digests(bindings,{n:os.environ.get(n,"") for n in bindings})
    return tenants,workers,principals,estimators
class PoolHTTPServer(ThreadingHTTPServer):
    request_queue_size=256
    daemon_threads=True
    tls=None
    def __init__(self,*args,max_connections=384,ingress=None,**kw):
        if not 1<=max_connections<=2048:raise ValueError("connection limit out of range")
        self.connections=threading.BoundedSemaphore(max_connections);self.ingress=ingress or Ingress();self.draining=threading.Event();self.active=0;self.idle=threading.Condition()
        super().__init__(*args,**kw)
    def process_request(self,request,client_address):
        if not self.connections.acquire(blocking=False):
            # No TLS handshake or unbounded queue, callers may retry idempotently.
            self.ingress.bump('connection_rejected');self.shutdown_request(request);return
        with self.idle:self.active+=1
        try:super().process_request(request,client_address)
        except BaseException:
            self._request_finished();raise
    def _request_finished(self):
        with self.idle:
            self.active-=1;self.idle.notify_all()
        self.connections.release()
    def begin_drain(self):
        self.draining.set()
    def wait_idle(self,timeout):
        with self.idle:return self.idle.wait_for(lambda:self.active==0,timeout=max(0,timeout))
    def service_actions(self):
        # Bounded scan in the single accept loop; no per-request watchdog thread.
        self.ingress.expire()
    def server_close(self):
        self.ingress.expire(all_inputs=True)
        super().server_close()
    def process_request_thread(self,request,client_address):
        try:
            request.settimeout(12)
            if self.tls:
                try:
                    request=self.tls.wrap_socket(request,server_side=True,do_handshake_on_connect=False)
                    self.ingress.input(request,"header");request.do_handshake()
                except (ssl.SSLError,OSError):
                    request.close();return
            else:self.ingress.input(request,"header")
            super().process_request_thread(request,client_address)
        finally:
            self.ingress.forget(request);self._request_finished()
def strict_json(raw):
    def pairs(items):
        result={}
        for k,v in items:
            if k in result:raise ValueError("duplicate JSON key")
            result[k]=v
        return result
    def constant(_):raise ValueError("nonfinite JSON number")
    data=json.loads(raw.decode("utf-8"),object_pairs_hook=pairs,parse_constant=constant)
    # Depth-first traversal avoids building a second O(number of JSON values)
    # stack of tuples for broad arrays. The wire/parse budget is separate.
    def walk(v,depth=0):
        if depth>32:raise ValueError("JSON nesting limit")
        if isinstance(v,dict):
            for k,x in v.items():k.encode("utf-8");walk(x,depth+1)
        elif isinstance(v,list):
            for x in v:walk(x,depth+1)
        elif isinstance(v,float) and not math.isfinite(v):raise ValueError("nonfinite JSON number")
        elif isinstance(v,str):v.encode("utf-8")
    walk(data)
    return data
def create_server(hub,principals,host,port,tls=None,max_connections=384,header_seconds=10,body_seconds=15,large_body_budget=18*MIB,stream_per_tenant=8,stream_total=64,identity=None,model_admin=None,fabric_admin=None,serving=None,serving_admin=None,node_admin=None,controller_status=None):
    protocol=ServingProtocol(serving) if serving else None
    spec=document();page=Path(__file__).with_name("dashboard.html").read_bytes().replace(b"__GPU_FABRIC_VERSION__",("v"+spec["info"]["version"]).encode("ascii"))
    poll_locks={wid:threading.Lock() for wid in hub.workers};ingress=Ingress(header_seconds,body_seconds,large_body_budget,stream_per_tenant,stream_total)
    class H(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def handle(self):
            try:super().handle()
            except (OSError,ConnectionError):self.close_connection=True
        def parse_request(self):
            raw=self.rfile
            self.rfile=HeaderReader(raw)
            try:return super().parse_request()
            finally:self.rfile=raw
        def reply(self,code,val,typ="application/json"):
            data=val if isinstance(val,bytes) else json.dumps(val,ensure_ascii=False).encode()
            self.close_connection=True
            self.send_response(code);
            if code==503:self.send_header("Retry-After","1")
            self.send_header("Connection","close");self.send_header("Content-Type",typ+"; charset=utf-8");self.send_header("Content-Length",str(len(data)));self.send_header("Cache-Control","no-store");self.send_header("X-Content-Type-Options","nosniff");self.send_header("Content-Security-Policy","default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'");self.end_headers();self.wfile.write(data)
        def auth(self):
            xs=self.headers.get_all("Authorization",[])
            keys=self.headers.get_all("x-api-key",[])
            if keys:
                if self.path!="/v1/messages" or xs or len(keys)!=1 or self.headers.get_all("X-GPU-Fabric-Identity",[]):return None
                xs=["Bearer "+keys[0]]
            if len(xs)!=1:return None
            x=xs[0]
            if not x.startswith("Bearer ") or len(x)>4096:return None
            mode=self.headers.get_all("X-GPU-Fabric-Identity",[])
            d=hashlib.sha256(x[7:].encode()).digest()
            current=principals.snapshot() if isinstance(principals,TokenFile) else principals
            principal=next((r for k,r in current.items() if hmac.compare_digest(k,d)),None)
            if mode:
                # Explicit OAuth cannot redirect an active local credential, or any
                # reserved-format serving key (including revoked keys), to the IdP.
                if mode!=["oauth2"] or not identity or (isinstance(principals,TokenFile) and not current):return None
                if principal or x[7:].startswith("gfsk_"):
                    identity.credential_conflict();return None
                session=identity.authenticate_session(x[7:])
                if session is None:return None
                principal,self.identity_deadline=session
                return principal
            if principal:return principal
            if serving and ((self.command,self.path) in SERVING_ROUTES or self.path=="/v1/serving/usage"):
                # Dynamic model-service keys never authorize static GPU jobs or admin.
                if isinstance(principals,TokenFile) and not current:return None
                return serving.ledger.authenticate_key(x[7:])
            return None
        def identity_admission_valid(self,principal):
            if self.headers.get_all("X-GPU-Fabric-Identity",[])==["oauth2"] and time.monotonic()>=getattr(self,"identity_deadline",0):
                if identity and principal:identity.expired_admission(principal)
                return False
            return True
        def serving_reply(self,response,principal):
            if response.stream is None:return self.reply(response.status,response.body,response.content_type)
            self.close_connection=True
            try:
                self.send_response(response.status);self.send_header("Content-Type","text/event-stream; charset=utf-8")
                self.send_header("Cache-Control","no-store");self.send_header("X-Accel-Buffering","no")
                self.send_header("X-Content-Type-Options","nosniff");self.send_header("Connection","close");self.end_headers()
                deadline=min(time.monotonic()+60,getattr(self,"identity_deadline",float("inf")))
                for chunk in response.stream:
                    remaining=deadline-time.monotonic()
                    if remaining<=0 or ((isinstance(principals,TokenFile) or (principal and len(principal)>2 and principal[2].startswith("serving-key:"))) and self.headers.get_all("X-GPU-Fabric-Identity",[])!=["oauth2"] and self.auth()!=principal):return
                    self.connection.settimeout(min(2,remaining));self.wfile.write(chunk);self.wfile.flush()
            except (OSError,ConnectionError,StorageUnavailable):return
            finally:response.stream.close()
        def serving_error(self,status,code):
            return self.serving_reply(ServingProtocol.error(self.path,ProtocolError(status,code)),None)
        def do_GET(self):
            if not ingress.done(self.connection):return
            try:self.handle_get()
            except STORAGE_ERRORS:self.reply(503,{"error":"temporarily unavailable; retry idempotent request"})
        def handle_get(self):
            if self.path=="/":return self.reply(200,page,"text/html")
            if self.path=="/openapi.json":return self.reply(200,spec)
            if self.path=="/healthz":return self.reply(200,{"status":"ok","hardware_verified":False})
            if self.path=="/readyz":
                ready=not self.server.draining.is_set() and hub.ready() and (not isinstance(principals,TokenFile) or principals.ready());return self.reply(200 if ready else 503,{"ready":ready})
            if self.server.draining.is_set():return self.reply(503,{"error":"Hub draining; retry on healthy replica"})
            a=self.auth()
            if not a:
                return self.serving_error(401,"authentication_required") if ("GET",self.path) in SERVING_ROUTES else self.reply(401,{"error":"authentication required"})
            if not self.identity_admission_valid(a):return self.serving_error(401,"authentication_required") if ("GET",self.path) in SERVING_ROUTES else self.reply(401,{"error":"authentication required"})
            role,name=a[:2];actor=a[2] if len(a)>2 else name
            if ("GET",self.path) in SERVING_ROUTES:
                if not protocol:return self.serving_error(503,"capacity_unavailable")
                response=protocol.handle("GET",self.path,self.headers,None,a)
                if response.status==403 and identity and self.headers.get_all("X-GPU-Fabric-Identity",[])==["oauth2"]:identity.forbidden(a)
                return self.serving_reply(response,a)
            contract=route("GET",self.path)
            if contract is None:return self.reply(404,{"error":"not found"})
            if role not in contract["roles"]:
                if identity and self.headers.get_all("X-GPU-Fabric-Identity",[])==["oauth2"]:identity.forbidden(a)
                return self.reply(403,{"error":"not authorized"})
            if self.path=="/admin/node-enrollment":
                return self.reply(200,node_admin.status() if node_admin else {"enabled":False,"nodes":[],"total_devices":0})
            if self.path=="/admin/serving/controller-status":
                return self.reply(200,controller_status.status() if controller_status else {"enabled":False,"controllers":[],"launches":[]})
            if self.path=="/admin/serving/keys":
                return self.reply(200,{"keys":serving.ledger.list_keys()}) if serving else self.reply(503,{"error":"serving unavailable"})
            if self.path=="/admin/serving":
                return self.reply(200,{**serving.status(),"templates":serving_admin.catalog() if serving_admin else []} if serving else {"enabled":False,"replicas":[],"usage":{},"plans":[],"templates":[]})
            if self.path=="/v1/serving/usage":
                return self.reply(200,serving.ledger.usage(name)) if serving else self.reply(503,{"error":"serving unavailable"})
            if self.path=="/admin/fabric":
                return self.reply(200,fabric_admin.status(hub.summary()) if fabric_admin else {"enabled":False,"control_transport":"HTTPS/IP","native_rdma":False,"nodes":[]})
            if self.path=="/admin/model-center":
                return self.reply(200,model_admin.status() if model_admin else {"enabled":False,"job":None})
            if role in ("admin","operator","viewer") and self.path=="/admin/faults":return self.reply(200,hub.fault_list())
            if role in ("admin","operator","viewer") and self.path=="/admin/identity":return self.reply(200,{"role":role,"name":actor,"can_operate":role in ("admin","operator")})
            if role in ("admin","operator","viewer") and self.path=="/admin/worker-completions":return self.reply(200,hub.worker_completions())
            if role in ("admin","operator","viewer") and self.path=="/admin/rollout":return self.reply(200,hub.rollout_status())
            if self.path=="/admin/resource-accounting":
                try:return self.reply(200,resource_accounting(hub,serving))
                except (ValueError,TypeError,KeyError,OverflowError):return self.reply(503,{"error":"bounded resource accounting unavailable"})
            if self.path=="/admin/ops-overview":return self.reply(200,ops_overview(hub.summary(),hub.monitor_history("__cluster__",1),now=hub._now()))
            if self.path in ("/admin/enterprise-planning","/admin/diagnostic-summary"):
                try:
                    func=planning_overview if self.path.endswith("enterprise-planning") else diagnostic_snapshot
                    return self.reply(200,func(hub.summary(),hub.monitor_history("__cluster__",1),serving.status() if serving else None,now=hub._now()))
                except (ValueError,TypeError,KeyError,OverflowError):return self.reply(503,{"error":"bounded planning snapshot unavailable"})

            if role in ("admin","operator","viewer") and self.path=="/admin/summary":return self.reply(200,hub.summary())
            if role in ("admin","metrics","operator","viewer") and self.path=="/admin/metrics":return self.reply(200,(hub.metrics().rstrip()+"\n"+ingress.metrics()+("\n"+identity.metrics() if identity else "")+("\n"+serving.metrics() if serving else "")).encode(),"text/plain; version=0.0.4")
            if role in ("admin","operator","viewer") and self.path=="/admin/performance":return self.reply(200,hub.performance())
            if role in ("admin","operator","viewer") and self.path=="/admin/decisions":return self.reply(200,hub.decisions())
            if role in ("admin","operator","viewer") and self.path=="/admin/events":return self.reply(200,hub.events())
            if role in ("admin","operator","viewer") and self.path.startswith("/admin/history"):
                parsed=urlsplit(self.path)
                try:
                    params=parse_qs(parsed.query);node=params.get("node",["__cluster__"])[0];hours=int(params.get("hours",["24"])[0])
                    return self.reply(200,hub.monitor_history(node,hours))
                except (BrokerError,ValueError):return self.reply(400,{"error":"invalid monitor history query"})
            if role in ("admin","operator","viewer") and self.path=="/admin/llm-metrics":return self.reply(200,hub.llm_metrics())
            if role in ("tenant","tenant_read") and self.path=="/v1/usage":return self.reply(200,hub.usage(name))
            parsed=urlsplit(self.path)
            if role in ("tenant","tenant_read") and parsed.path.startswith("/v1/jobs/") and parsed.path.endswith("/events"):
                job=parsed.path.removeprefix("/v1/jobs/").removesuffix("/events")
                try:after=int(self.headers.get("Last-Event-ID",parse_qs(parsed.query).get("after",["0"])[0]))
                except ValueError:return self.reply(400,{"error":"invalid event offset"})
                if not 0<=after<=2048:return self.reply(400,{"error":"invalid event offset"})
                return self.event_stream(name,job,after,a)
            if role in ("tenant","tenant_read") and self.path.startswith("/v1/jobs/"):
                v=hub.get(name,self.path.removeprefix("/v1/jobs/"));return self.reply(200,v) if v else self.reply(404,{"error":"not found"})
            self.reply(403,{"error":"not authorized"})
        def event_stream(self,tenant,job,after,original_principal):
            if not ingress.stream(tenant):return self.reply(503,{"error":"stream capacity reached; retry with last event ID"})
            try:
                snap=hub.stream_events(tenant,job,after)
                if snap is None:return self.reply(404,{"error":"not found"})
                self.send_response(200);self.send_header("Content-Type","text/event-stream; charset=utf-8");self.send_header("Cache-Control","no-store");self.send_header("X-Accel-Buffering","no");self.send_header("X-Content-Type-Options","nosniff");self.send_header("Connection","close");self.end_headers();self.close_connection=True
                stop=min(time.monotonic()+5,getattr(self,"identity_deadline",float("inf")))
                def emit(kind,data,seq=None):
                    line=(f"id: {seq}\n" if seq is not None else "")+"event: "+kind+"\ndata: "+json.dumps(data,ensure_ascii=False)+"\n\n"
                    remaining=stop-time.monotonic()
                    if remaining<=0 and kind!="checkpoint":raise socket.timeout("stream deadline")
                    if kind=="checkpoint":remaining=.25
                    self.connection.settimeout(min(2,remaining))
                    self.wfile.write(line.encode());self.wfile.flush()
                try:
                    while True:
                        if isinstance(principals,TokenFile) and self.headers.get_all("X-GPU-Fabric-Identity",[])!=["oauth2"] and self.auth()!=original_principal:return
                        for ev in snap["events"]:after=ev["seq"];emit("delta",{"text":ev["content"]},after)
                        if not snap["more"] and snap["status"] not in ("queued","running"):
                            emit("state",{"status":snap["status"],"expired":snap["expired"]});return
                        if time.monotonic()>=stop:emit("checkpoint",{"after":after,"status":snap["status"]});return
                        if not snap["more"]:time.sleep(.5)
                        snap=hub.stream_events(tenant,job,after)
                        if not snap:return
                except STREAM_ERRORS:return
            finally:ingress.release_stream(tenant)
        def do_POST(self):
            self.ticket=None
            try:
                if ingress.input(self.connection,"body"):self.handle_post()
            except STORAGE_ERRORS:
                if ("POST",self.path) in SERVING_ROUTES:self.serving_error(503,"execution_uncertain")
                else:self.reply(503,{"error":"temporarily unavailable; retry with same idempotency identifier"})
            finally:
                ingress.done(self.connection)
                if self.ticket:ingress.release_body(self.ticket)

        def handle_post(self):
            if self.server.draining.is_set():return self.reply(503,{"error":"Hub draining; retry on healthy replica"})
            a=self.auth()
            is_serving=("POST",self.path) in SERVING_ROUTES
            if not a:return self.serving_error(401,"authentication_required") if is_serving else self.reply(401,{"error":"authentication required"})
            role,name=a[:2];actor=a[2] if len(a)>2 else name
            contract=route("POST",self.path)
            if contract is None:return self.reply(404,{"error":"not found"})
            if role not in contract["roles"]:
                if identity and self.headers.get_all("X-GPU-Fabric-Identity",[])==["oauth2"]:identity.forbidden(a)
                return self.serving_error(403,"permission_denied") if is_serving else self.reply(403,{"error":"not authorized"})
            try:
                lengths=self.headers.get_all("Content-Length",[])
                if self.headers.get_all("Transfer-Encoding",[]) or len(lengths)!=1 or not lengths[0].isascii() or not lengths[0].isdigit() or len(lengths[0])>10:return self.serving_error(400,"invalid_request") if is_serving else self.reply(400,{"error":"single Content-Length required; transfer encoding unsupported"})
                n=int(lengths[0])
                if is_serving and n>SERVING_MAX_BODY:return self.serving_error(413,"request_too_large")
                if n>MAX_BODY:return self.reply(413,{"error":"request body too large"})
                cts=self.headers.get_all("Content-Type",[])
                if len(cts)!=1 or cts[0].split(";",1)[0].strip().lower()!="application/json":return self.serving_error(415,"bad_content_type") if is_serving else self.reply(415,{"error":"application/json required"})
                if n<1:return self.serving_error(400,"invalid_request") if is_serving else self.reply(400,{"error":"nonempty JSON body required"})
                self.ticket=ingress.body(n,role,name)
                if self.ticket is None:return self.serving_error(503,"capacity_unavailable") if is_serving else self.reply(503,{"error":"request body capacity reached; retry same idempotency identifier"})
                raw=self.rfile.read(n)
                if not ingress.done(self.connection):return

                if len(raw)!=n:return self.serving_error(400,"invalid_request") if is_serving else self.reply(400,{"error":"incomplete request body"})
                body=strict_json(raw);validate(body,contract["body"])
                if not self.identity_admission_valid(a):
                    return self.serving_error(401,"authentication_required") if is_serving else self.reply(401,{"error":"authentication required"})
                # Recheck revocable projected or dynamically issued credentials
                # after bounded body ingestion, before any mutation/model call.
                if self.headers.get_all("X-GPU-Fabric-Identity",[])!=["oauth2"] and (isinstance(principals,TokenFile) or actor.startswith("serving-key:")) and self.auth()!=a:
                    return self.serving_error(401,"authentication_required") if is_serving else self.reply(401,{"error":"authentication required"})
                if is_serving:
                    if not protocol:return self.serving_error(503,"capacity_unavailable")
                    streaming=type(body) is dict and body.get("stream") is True
                    if streaming and not ingress.stream(name):return self.serving_error(429,"capacity_unavailable")
                    try:return self.serving_reply(protocol.handle("POST",self.path,self.headers,body,a),a)
                    finally:
                        if streaming:ingress.release_stream(name)
                if self.path=="/admin/diagnostic-export":
                    try:
                        export=diagnostic_export(hub.summary(),hub.monitor_history("__cluster__",1),serving.status() if serving else None,now=hub._now())
                    except (ValueError,TypeError,KeyError,OverflowError,AttributeError,RecursionError):
                        return self.reply(503,{"error":"bounded diagnostic snapshot unavailable"})
                    # Commit the audit before exposing any export bytes.
                    hub.diagnostic_export_audit(export["sha256"],actor)
                    return self.reply(200,export)
                if self.path=="/admin/capacity-plan":
                    return self.reply(200,planning_overview(hub.summary(),hub.monitor_history("__cluster__",1),serving.status() if serving else None,body,now=hub._now()))
                if self.path=="/admin/node-enrollment":
                    if not node_admin:raise BrokerError("node enrollment disabled")
                    return self.reply(200,node_admin.submit(body))
                if self.path=="/admin/serving/keys":
                    if not serving:return self.reply(503,{"error":"serving unavailable"})
                    return self.reply(200,serving.key_action(body,actor))
                if self.path=="/admin/serving/reconcile":
                    if not serving:return self.reply(503,{"error":"serving unavailable"})
                    return self.reply(200,serving.ledger.reconcile(body["id"],actor,body["confirmed"],body["reason"]))
                if self.path=="/admin/serving/plan":
                    if not serving_admin:return self.reply(503,{"error":"serving orchestration unavailable"})
                    return self.reply(200,serving_admin.handle(body,actor))

                if self.server.draining.is_set():return self.reply(503,{"error":"Hub draining; retry same idempotency identifier"})
                if self.path=="/v1/jobs" and len(self.headers.get_all("Idempotency-Key",[]))!=1:return self.reply(400,{"error":"single Idempotency-Key required"})
                if role in ("tenant","tenant_submit") and self.path=="/v1/jobs":
                    return self.reply(202,{"id":hub.submit(name,body["profile"],body["payload"],self.headers.get("Idempotency-Key"))})
                if role=="tenant" and self.path.startswith("/v1/jobs/") and self.path.endswith("/cancel"):
                    return self.reply(200,{"cancelled":hub.cancel(name,self.path.split("/")[3])})
                if self.path=="/admin/fabric-plan":
                    if not fabric_admin:raise BrokerError("fabric inventory not configured")
                    return self.reply(200,fabric_admin.plan(hub.summary(),body))
                if self.path=="/admin/model-center":
                    if not model_admin:raise BrokerError("model staging is disabled")
                    return self.reply(202,model_admin.submit(body["action"],body["spec"],actor))
                if role in ("admin","operator") and self.path=="/admin/rollout-begin":return self.reply(200,hub.rollout_begin(body["worker"],body["rollout_id"],body["expected_session"],body["minimum_remaining"],body["reason"],actor))
                if role in ("admin","operator") and self.path=="/admin/rollout-complete":return self.reply(200,hub.rollout_complete(body["worker"],body["rollout_id"],body["new_session"],body["old_process_stopped"],body["accept_unknown_departure"],body["reason"],actor))
                if role in ("admin","operator") and self.path=="/admin/maintenance":return self.reply(200,hub.maintenance(body["worker"],body["drained"],body["reason"],actor))
                if role in ("admin","operator") and self.path=="/admin/node-maintenance":return self.reply(200,hub.node_maintenance(body["node"],body["drained"],body["reason"],actor))
                if role=="hardware_observer" and self.path=="/hardware/event":return self.reply(200,hub.hardware_event(name,body["event_id"],body["scope"],body["target"],body["code"],body["detail"]))
                if role in ("admin","operator") and self.path=="/admin/fault-clear":return self.reply(200,hub.clear_fault(body["id"],body["reason"],body["verified"],actor))
                if role in ("admin","operator") and self.path=="/admin/recover-worker":return self.reply(200,hub.recover_worker(body["worker"],body["reason"],body["old_process_stopped"],actor))
                if role=="worker":
                    s=body["session"]
                    if self.path=="/worker/register":v=hub.register(name,s,body["physical_id"],body.get("telemetry"),body.get("kv_cache"),body.get("slice_layout_sha256"))
                    elif self.path=="/worker/depart":v=hub.depart(name,s)
                    elif self.path=="/worker/heartbeat":v=hub.heartbeat(name,s,body.get("telemetry"),body.get("kv_cache"))
                    elif self.path=="/worker/claim":
                        if not poll_locks[name].acquire(blocking=False):return self.reply(503,{"error":"worker poll already in progress; retry same poll"})
                        try:v=hub.claim_wait(name,s,body["poll_id"],body.get("wait_seconds",0))
                        finally:poll_locks[name].release()
                    elif self.path=="/worker/event":v=hub.append_event(name,s,body["lease"],body["job"],body["seq"],body["text"])
                    elif self.path=="/worker/finish":v=hub.finish(name,s,body["lease"],body["outcomes"],body["elapsed"])
                    else:return self.reply(403,{"error":"not authorized"})
                    return self.reply(200,v)
                self.reply(403,{"error":"not authorized"})
            except PlaneError as e:self.reply(e.status,{"error":e.message})
            except BrokerError as e:self.reply(400,{"error":str(e)})
            except (ValueError,KeyError,TypeError,AttributeError,OverflowError,RecursionError,UnicodeError):
                if is_serving:self.serving_error(400,"invalid_request")
                else:self.reply(400,{"error":"invalid request"})
            except (socket.timeout,ConnectionError):self.close_connection=True
    server=PoolHTTPServer((host,port),H,max_connections=max_connections,ingress=ingress)
    server.tls=tls
    return server
def tls_context(cert,key,ca=None,require_client=False):
    c=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER);c.minimum_version=ssl.TLSVersion.TLSv1_2;c.load_cert_chain(cert,key)
    if require_client:
        if not ca:raise ValueError("client CA required for mTLS")
        c.load_verify_locations(ca);c.verify_mode=ssl.CERT_REQUIRED
    return c
def main():
    p=argparse.ArgumentParser();p.add_argument("--config",required=True);p.add_argument("--db",default="./hub.db");p.add_argument("--host",default="127.0.0.1");p.add_argument("--port",type=int,default=8090);p.add_argument("--private-network",action="store_true");p.add_argument("--postgres-env",help="environment variable containing primary-service PostgreSQL DSN");p.add_argument("--shared-sqlite-test",action="store_true");p.add_argument("--pg-reuse-seconds",type=int,default=0,help="opt-in bounded PostgreSQL connection lifetime, 0..120 seconds");p.add_argument("--retry-pure-matmul",type=int,default=0)
    p.add_argument("--commercial",action="store_true");p.add_argument("--max-connections",type=int,default=384);p.add_argument("--header-seconds",type=float,default=10);p.add_argument("--body-seconds",type=float,default=15);p.add_argument("--large-body-budget-mib",type=int,default=18);p.add_argument("--stream-per-tenant",type=int,default=8);p.add_argument("--credential-file",help="private JSON mapping configured credential names to tokens; atomic replacement supported");p.add_argument("--tls-cert");p.add_argument("--tls-key");p.add_argument("--client-ca");p.add_argument("--require-client-cert",action="store_true")
    p.add_argument("--drain-seconds",type=float,default=2);p.add_argument("--shutdown-grace-seconds",type=float,default=30)
    p.add_argument("--model-staging-root",help="operator-owned staged artifacts (single dedicated administrative Hub only)")
    p.add_argument("--model-store-root",help="operator-owned local immutable model catalog")
    p.add_argument("--fabric-inventory",help="operator-owned reviewed node fabric inventory")
    p.add_argument("--model-repository-root",help="operator reviewed model repository mount")
    p.add_argument("--model-cache-root",help="operator reviewed node cache mount")
    p.add_argument("--node-enrollment-snapshot",help="trusted operator export for read-only node inventory")
    p.add_argument("--node-enrollment-db",help="private local operator enrollment coordinator (not PG-only)")
    p.add_argument("--node-enrollment-keys",help="trusted JSON operator -> HMAC key environment variable mapping")
    p.add_argument("--node-admission-policy",help="trusted local node trial eligibility policy JSON")
    p.add_argument("--serving-controller-state",help="read-only operator controller state file")
    p.add_argument("--serving-launch-journal",help="read-only private launch journal directory")
    p.add_argument("--serving-templates",help="trusted reviewed model deployment template catalog JSON")
    p.add_argument("--serving-config",help="operator-owned reviewed dedicated model-serving config JSON")
    p.add_argument("--serving-postgres-env",help="separate production PostgreSQL DSN for serving quotas/audit")
    a=p.parse_args()
    if bool(a.model_repository_root)!=bool(a.model_cache_root) or (a.model_repository_root and not a.model_store_root):p.error("distribution requires configured model staging, store, repository and cache roots")
    if a.node_enrollment_snapshot and a.node_enrollment_db or bool(a.node_enrollment_db)!=bool(a.node_enrollment_keys):p.error("choose read-only enrollment snapshot or local registry + approved keys")
    if a.node_admission_policy and not a.node_enrollment_db:p.error("node admission policy requires local registry")
    if a.node_enrollment_db and (not SQLITE_ENABLED or a.host!="127.0.0.1" and not a.tls_cert):p.error("local enrollment requires SQLite coordinator and TLS or loopback")
    if a.serving_templates and not a.serving_config:p.error("serving templates require serving config")
    if bool(a.serving_config)!=bool(a.serving_postgres_env):p.error("serving plane requires dedicated PostgreSQL")
    if a.serving_config and a.host!="127.0.0.1" and not a.tls_cert:p.error("serving gateway requires HTTPS")

    if bool(a.model_staging_root)!=bool(a.model_store_root):p.error("both model roots required")
    if (a.model_store_root or a.fabric_inventory) and a.host!="127.0.0.1" and not a.tls_cert:p.error("fabric/model management requires HTTPS or loopback")
    if not 0<=a.drain_seconds<=30 or not 1<=a.shutdown_grace_seconds<=300:p.error("invalid Hub shutdown bounds")
    if bool(a.tls_cert)!=bool(a.tls_key) or (a.require_client_cert and (not a.tls_cert or not a.client_ca)):p.error("cert/key and client CA required as applicable")
    tls=tls_context(a.tls_cert,a.tls_key,a.client_ca,a.require_client_cert) if a.tls_cert else None
    if a.host!="127.0.0.1" and not a.private_network and not tls:p.error("network bind requires explicit private network + protected TLS ingress")
    os.umask(0o077)
    with open(a.config) as f:config=json.load(f)
    if config.get("simulation_only"):p.error("synthetic inventory is for offline validation only; use verified physical inventory")
    compliance=Compliance.from_config(config.get("license_policy"))
    if a.commercial and compliance.mode!="commercial":p.error("commercial deployment requires signed review")
    # Model artifact path is a reviewed reference, not a proof of file contents.
    if compliance.mode=="commercial":
        if not tls:p.error("commercial mode requires end-to-end HTTPS")
        policy=config["license_policy"]
        check_bom(policy["hub_sbom_path"],compliance.manifest["hub_sbom_sha256"],compliance.manifest["hub_image"],compliance.manifest.get("component_approvals"))
        check_bom(policy["worker_sbom_path"],compliance.manifest["worker_sbom_sha256"],compliance.manifest["worker_image"],compliance.manifest.get("component_approvals"))
        for alias,profile in config.get("inference_profiles",{}).items():
            approved=compliance.manifest.get("profiles",{}).get(alias,{})
            if profile.get("model")!=approved.get("model_path") or profile.get("model_manifest_sha256")!=approved.get("weights_sha256"):p.error("inference model path/manifest not reviewed")
            if not PurePosixPath(profile["tokenizer_path"]).is_relative_to(PurePosixPath(profile["model"])):p.error("commercial tokenizer must be within reviewed model artifact tree")
    t,w,keys,est=auth_config(config,a.credential_file)
    identity=EnterpriseIdentity(config["enterprise_identity"],t) if "enterprise_identity" in config else None
    if identity and not tls and a.host!="127.0.0.1":p.error("enterprise identity requires end-to-end TLS for network binds")
    dsn=os.environ.get(a.postgres_env) if a.postgres_env else None
    if a.postgres_env and not dsn:p.error("PostgreSQL DSN variable missing; no implicit SQLite fallback")
    if not dsn and not SQLITE_ENABLED:p.error("PostgreSQL-only runtime requires explicit PostgreSQL DSN")
    if dsn and a.shared_sqlite_test:p.error("select one database mode")
    if not 0<=a.pg_reuse_seconds<=120 or (a.pg_reuse_seconds and not dsn):p.error("PG reuse requires PostgreSQL and 0..120 seconds")
    revision=hashlib.sha256(json.dumps(config,sort_keys=True).encode()).hexdigest()
    hub=Hub(a.db,t,w,est,pg_dsn=dsn,shared_sqlite_test=a.shared_sqlite_test,config_revision=revision,retry_pure_matmul=a.retry_pure_matmul,organizations={k:OrgPolicy(**v) for k,v in config.get('organizations',{}).items()},blob_store=from_config(config.get('result_storage')),observers={k:v['scopes'] for k,v in config.get('hardware_observers',{}).items()},compliance=compliance,pg_reuse_seconds=a.pg_reuse_seconds)
    model_admin=None;fabric_admin=None
    if a.model_store_root:
        if compliance.mode=="commercial":p.error("standalone model staging is a development feature; commercial review is separate")
        from model_install import ModelStore
        from model_admin import ModelAdmin
        model_admin=ModelAdmin(ModelStore(a.model_staging_root,a.model_store_root),hub.model_audit,a.model_repository_root,a.model_cache_root)
    if a.fabric_inventory:
        from fabric_admin import FabricAdmin
        fabric_admin=FabricAdmin(a.fabric_inventory)
    serving=None;serving_admin=None
    if a.serving_config:
        if compliance.mode=="commercial":p.error("serving plane preview requires separate commercial review")
        serving_dsn=os.environ.get(a.serving_postgres_env)
        if not serving_dsn or serving_dsn==dsn:p.error("explicit separate serving database/schema DSN required")
        from serving_plane import ServingPlane
        from serving_admin import ServingAdmin
        conf_path=Path(a.serving_config)
        if conf_path.is_symlink() or not conf_path.is_file() or conf_path.stat().st_size>1024*1024:p.error("trusted bounded serving config required")
        serving=ServingPlane(strict_json(conf_path.read_bytes()),t,pg_dsn=serving_dsn)
        templates={}
        if a.serving_templates:
            path=Path(a.serving_templates)
            if path.is_symlink() or not path.is_file() or path.stat().st_size>1024*1024:p.error("trusted bounded templates JSON required")
            templates=strict_json(path.read_bytes())
        serving_admin=ServingAdmin(serving.ledger,templates)
    node_admin=None;controller_status=None
    if a.node_enrollment_db or a.node_enrollment_snapshot:
        from node_admin import NodeAdmin
        if a.node_enrollment_db:
            if compliance.mode=="commercial":p.error("local enrollment coordinator requires separate commercial review")
            from node_enrollment import EnrollmentRegistry
            keypath=Path(a.node_enrollment_keys)
            if keypath.is_symlink() or not keypath.is_file() or keypath.stat().st_size>128*1024:p.error("trusted key mapping required")
            policy=None
            if a.node_admission_policy:
                pp=Path(a.node_admission_policy)
                if pp.is_symlink() or not pp.is_file() or pp.stat().st_size>128*1024 or pp.stat().st_mode&0o022:p.error("trusted private node admission policy required")
                policy=strict_json(pp.read_bytes())
            node_admin=NodeAdmin(registry=EnrollmentRegistry(a.node_enrollment_db),operator_env=strict_json(keypath.read_bytes()),admission_policy=policy)
        else:node_admin=NodeAdmin(snapshot_path=a.node_enrollment_snapshot)
    if a.serving_controller_state or a.serving_launch_journal:
        from serving_status import CoordinatorStatus
        controller_status=CoordinatorStatus(a.serving_controller_state,a.serving_launch_journal)
    srv=create_server(hub,keys,a.host,a.port,tls,max_connections=a.max_connections,header_seconds=a.header_seconds,body_seconds=a.body_seconds,large_body_budget=a.large_body_budget_mib*MIB,stream_per_tenant=a.stream_per_tenant,identity=identity,model_admin=model_admin,fabric_admin=fabric_admin,serving=serving,serving_admin=serving_admin,node_admin=node_admin,controller_status=controller_status)
    # Idle installations still advance expiry/fencing. Shared DB serializes concurrent
    # sweeps among replicas. Failure leaves stored data intact; next cycle retries.
    stop=threading.Event()
    def janitor():
        while not stop.wait(5):
            try:
                with hub.tx():
                    now=hub._now()
                    hub.db.execute("DELETE FROM perf_samples WHERE measured<?",(now-7*86400,))
                    hub.db.execute("DELETE FROM route_decisions WHERE ts<?",(now-30*86400,))
                    hub.db.execute("DELETE FROM llm_stats WHERE measured<?",(now-30*86400,))
                hub.record_monitor()
            except STORAGE_ERRORS:pass
    thread=threading.Thread(target=janitor,daemon=True);thread.start()
    health_thread=None
    if serving:
        def health_loop():
            while not stop.is_set():
                try:serving.router.refresh_health()
                except Exception:pass
                if stop.wait(5):break
        health_thread=threading.Thread(target=health_loop,daemon=True);health_thread.start()
    stop_requested=False
    def termination(*_):
        nonlocal stop_requested
        stop_requested=True
    signal.signal(signal.SIGTERM,termination);signal.signal(signal.SIGINT,termination)
    serve=threading.Thread(target=srv.serve_forever,daemon=True);serve.start()
    try:
        while serve.is_alive() and not stop_requested:time.sleep(.05)
    finally:
        srv.begin_drain();stop.set()
        if model_admin:model_admin.stop(0)
        # Keep readiness endpoint reachable briefly for endpoint propagation.
        time.sleep(a.drain_seconds)
        srv.shutdown();srv.server_close();serve.join()
        limit=time.monotonic()+a.shutdown_grace_seconds
        idle=srv.wait_idle(limit-time.monotonic())
        thread.join(timeout=max(0,limit-time.monotonic()))
        model_idle=model_admin is None or model_admin.stop(limit-time.monotonic())
        if health_thread:health_thread.join(timeout=max(0,limit-time.monotonic()))
        if idle and not thread.is_alive() and model_idle and (health_thread is None or not health_thread.is_alive()):
            if node_admin:node_admin.close()
            if serving:serving.close()
            hub.close()
            print("Hub drained; database closed after handlers",flush=True)
        else:
            # Never close the ledger underneath an active handler/transaction.
            # Process exit abandons daemon threads; durable lease/receipt policy handles ambiguity.
            print("Hub shutdown deadline exceeded; pending receipts may be ambiguous",file=sys.stderr,flush=True)
            raise SystemExit(2)
if __name__=="__main__":main()
