"""Opt-in governed model-serving plane, separate from static job/Worker pool.
Dedicated PostgreSQL ledger in production; only in-memory SQLite for tests.
No prompts/results in audit, no implicit retries or unreviewed endpoint URLs.
"""
import contextlib,hashlib,json,math,re,secrets,threading,time,uuid
from pgstore import PGStore,StorageUnavailable,schema
from sqlite_security import require_sqlite,sqlite3
import serving_gate as sg
import kv_affinity as ka

DDL="""
CREATE TABLE IF NOT EXISTS gf_serving_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS gf_serving_receipts(id TEXT PRIMARY KEY, tenant TEXT NOT NULL, idem TEXT NOT NULL, model TEXT NOT NULL, operation TEXT NOT NULL, state TEXT NOT NULL, created REAL NOT NULL, updated REAL NOT NULL, day INTEGER NOT NULL, reserved INTEGER NOT NULL, charged INTEGER NOT NULL, input_tokens INTEGER, output_tokens INTEGER, replica TEXT, wall REAL, ttft REAL, tpot REAL, code TEXT, UNIQUE(tenant,idem));
CREATE INDEX IF NOT EXISTS gf_serving_tenant_time ON gf_serving_receipts(tenant,created);
CREATE INDEX IF NOT EXISTS gf_serving_tenant_day ON gf_serving_receipts(tenant,day);
CREATE INDEX IF NOT EXISTS gf_serving_active ON gf_serving_receipts(state,replica);
CREATE TABLE IF NOT EXISTS gf_serving_audit(id TEXT PRIMARY KEY, created REAL NOT NULL, actor TEXT NOT NULL, action TEXT NOT NULL, target TEXT NOT NULL, detail TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS gf_serving_plans(id TEXT PRIMARY KEY, generation INTEGER NOT NULL, body TEXT NOT NULL, updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS gf_serving_keys(id TEXT PRIMARY KEY, digest TEXT NOT NULL UNIQUE,tenant TEXT NOT NULL,scope TEXT NOT NULL,label TEXT NOT NULL,created REAL NOT NULL,expires REAL NOT NULL,revoked REAL);
"""+sg.GATE_DDL+ka.DDL
ID=re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
ACTIVE=("pending","running","uncertain")
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False)
def check(condition,message="invalid serving policy"):
    if not condition:raise ValueError(message)
def ident(v):check(isinstance(v,str) and ID.fullmatch(v));return v
def int_range(v,a,b):return type(v) is int and a<=v<=b
def seconds(v):
    return float(v) if type(v) in (int,float) and math.isfinite(v) and 0<=v<=3600 else None
class PlaneError(RuntimeError):
    def __init__(self,status,code,message="Serving request unavailable"):
        super().__init__(message);self.status=status;self.code=code;self.message=message

def validate_config(raw,tenants):
    check(type(raw) is dict and {"schema","router","tenant_policies","model_limits"}<=set(raw)<={"schema","router","tenant_policies","model_limits","managed_replicas","kv_affinity"} and raw["schema"]=="gf-serving-plane-v1")
    router=raw["router"];replicas=router.get("replicas")
    check(isinstance(replicas,dict) and 1<=len(replicas)<=128)
    models=set()
    for rid,r in replicas.items():
        ident(rid);models.add(ident(r["model"]));check(int_range(r["max_inflight"],1,128))
    sg.validate_managed(raw,replicas)
    ka.validate(raw.get("kv_affinity"),replicas)
    if raw.get("kv_affinity") is not None:check(not router.get("prefix_affinity",False),"choose durable or local prefix affinity, not both")
    limits=raw["model_limits"];check(type(limits) is dict and set(limits)==models)
    for alias,l in limits.items():
        check(type(l) is dict and set(l)=={"context_tokens","max_output_tokens","max_input_bytes","max_batch","max_inflight"})
        check(l["context_tokens"]>=max(r["max_context"] for r in replicas.values() if r["model"]==alias) and int_range(l["context_tokens"],1,1048576) and int_range(l["max_output_tokens"],1,l["context_tokens"]) and int_range(l["max_input_bytes"],1,1048576) and int_range(l["max_batch"],1,128) and int_range(l["max_inflight"],1,16384))
    policies=raw["tenant_policies"]
    check(type(policies) is dict and 1<=len(policies)<=256 and set(policies)<=set(tenants))
    for t,p in policies.items():
        ident(t);check(set(p)=={"models","daily_tokens","minute_requests","max_inflight","daily_requests"})
        check(type(p["models"]) is list and len(p["models"])==len(set(p["models"])) and set(p["models"])<=models and bool(p["models"]))
        check(int_range(p["daily_tokens"],1,10**12) and int_range(p["minute_requests"],1,10000) and int_range(p["max_inflight"],1,128) and int_range(p["daily_requests"],1,1000000))
    # Config does not carry secret values; only reference names/approved origins.
    return raw

class Ledger:
    def __init__(self,config,pg_dsn=None,clock=time.time,locality=None):
        self.lock=threading.RLock();self.pg=bool(pg_dsn);self.clock=clock;self.locality=locality
        digest=hashlib.sha256(canonical(config).encode()).hexdigest()
        if self.pg:
            self.db=PGStore(pg_dsn,reuse_seconds=15)
            try:
                # Policy and migration guards are checked BEFORE DDL; one
                # advisory-locked transaction protects bootstrap, not live schema migration.
                self.db.execute("BEGIN IMMEDIATE")
                if self.db.execute("SELECT to_regclass('gf_serving_meta') IS NOT NULL").fetchone()[0]:
                    self._migration_guard()
                    old=self.db.execute("SELECT v FROM gf_serving_meta WHERE k='policy'").fetchone()
                    if not old or old[0]!=digest:raise ValueError("serving policy differs; coordinated review required")
                for stmt in schema(DDL).split(";"):
                    if stmt.strip():self.db.execute(stmt)
                self.db.execute("INSERT INTO gf_serving_meta VALUES(?,?) ON CONFLICT(k) DO NOTHING",("policy",digest))
                sg.initialize(self,config)
                self.db.execute("COMMIT")
            except BaseException:
                if self.db.in_transaction:
                    try:self.db.execute("ROLLBACK")
                    finally:self.db.close()
                else:self.db.close()
                raise
        else:
            # New subsystem is intentionally unavailable on persistent SQLite.
            require_sqlite()
            self.db=sqlite3.connect(":memory:",check_same_thread=False,isolation_level=None);self.db.row_factory=sqlite3.Row
            self.db.execute("PRAGMA trusted_schema=OFF");self.db.executescript(DDL)
            with self.tx():
                self.db.execute("INSERT INTO gf_serving_meta VALUES(?,?) ON CONFLICT(k) DO NOTHING",("policy",digest))
                sg.initialize(self,config)
    def _migration_guard(self):
        if self.db.execute("SELECT v FROM gf_serving_meta WHERE k='migration_guard'").fetchone():
            raise StorageUnavailable("serving ledger isolated for offline migration")
    @contextlib.contextmanager
    def tx(self):
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                self._migration_guard()
                yield
                self.db.execute("COMMIT")
            except BaseException:
                if self.db.in_transaction:self.db.execute("ROLLBACK")
                raise
    def now(self):return self.db.now() if self.pg else self.clock()
    def close(self):
        with self.lock:self.db.close()
    def ready(self):
        if self.pg:
            if not self.lock.acquire(timeout=0.2):return False
            try:
                with self.tx():pass
                return self.db.ready()
            except StorageUnavailable:return False
            finally:self.lock.release()
        return True
    def reserve(self,tenant,model,operation,idem,reserved,policy,model_limit):
        digest=hashlib.sha256(idem.encode()).hexdigest()
        with self.tx():
            now=self.now();day=int(now//86400)
            if self.db.execute("SELECT id FROM gf_serving_receipts WHERE tenant=? AND idem=?",(tenant,digest)).fetchone():raise PlaneError(409,"duplicate_request","Request identity already used; no duplicate dispatch")
            active=self.db.execute("SELECT COUNT(*) FROM gf_serving_receipts WHERE tenant=? AND state IN ('pending','running','uncertain')",(tenant,)).fetchone()[0]
            m_active=self.db.execute("SELECT COUNT(*) FROM gf_serving_receipts WHERE model=? AND state IN ('pending','running','uncertain')",(model,)).fetchone()[0]
            n,charged=self.db.execute("SELECT COUNT(*),COALESCE(SUM(charged),0) FROM gf_serving_receipts WHERE tenant=? AND day=?",(tenant,day)).fetchone()
            rate=self.db.execute("SELECT COUNT(*) FROM gf_serving_receipts WHERE tenant=? AND created>=?",(tenant,now-60)).fetchone()[0]
            if active>=policy["max_inflight"] or m_active>=model_limit["max_inflight"] or rate>=policy["minute_requests"] or n>=policy["daily_requests"] or charged+reserved>policy["daily_tokens"]:raise PlaneError(429,"quota_exceeded","Model serving quota or concurrency exceeded")
            rid="srv_"+uuid.uuid4().hex
            self.db.execute("INSERT INTO gf_serving_receipts(id,tenant,idem,model,operation,state,created,updated,day,reserved,charged) VALUES(?,?,?,?,?,?,?,?,?,?,?)",(rid,tenant,digest,model,operation,"pending",now,now,day,reserved,reserved))
            return rid,int(now)
    def bind(self,rid,replica,limit):
        with self.tx():
            current=self.db.execute("SELECT state FROM gf_serving_receipts WHERE id=?",(rid,)).fetchone()
            if not current or current[0]!="pending":raise PlaneError(409,"invalid_state")
            if not sg.allows_bind(self,replica):raise PlaneError(503,"capacity_unavailable","Reviewed replica is not open for new requests")
            n=self.db.execute("SELECT COUNT(*) FROM gf_serving_receipts WHERE replica=? AND state IN ('running','uncertain')",(replica,)).fetchone()[0]
            if n>=limit:raise PlaneError(429,"replica_full","Replica capacity exhausted")
            self.db.execute("UPDATE gf_serving_receipts SET state='running',replica=?,updated=? WHERE id=?",(replica,self.now(),rid))
            return self.locality.epoch(self,replica) if self.locality else None
    def reject(self,rid,code="not_dispatched",verified_pre_dispatch=False):
        with self.tx():
            if self.locality and verified_pre_dispatch:
                row=self.db.execute("SELECT replica,state FROM gf_serving_receipts WHERE id=?",(rid,)).fetchone()
                if row and row[0] and row[1]=="running":self.locality.invalidate(self,row[0])
            self.db.execute("UPDATE gf_serving_receipts SET state='rejected',charged=0,code=?,updated=? WHERE id=? AND state IN ('pending',?)",(code,self.now(),rid,"running" if verified_pre_dispatch else "pending"))
    def settle(self,rid,usage,timing,locality=None):
        if type(usage) is not dict:raise PlaneError(502,"invalid_backend_result","Engine did not provide authoritative usage")
        i=usage.get("input_tokens");o=usage.get("output_tokens")
        if not int_range(i,0,10**9) or not int_range(o,0,10**9):raise PlaneError(502,"usage_unverified","Engine did not provide authoritative usage")
        wall=seconds(timing.get("wall_s"));ttft=seconds(timing.get("ttft_s"))
        if ttft is not None and (wall is None or ttft>wall):ttft=None
        tpot=(wall-ttft)/(o-1) if wall is not None and ttft is not None and o>1 else None
        over=False
        with self.tx():
            row=self.db.execute("SELECT state,reserved,tenant,replica FROM gf_serving_receipts WHERE id=?",(rid,)).fetchone()
            if not row or row[0]!="running":raise PlaneError(409,"invalid_state")
            over=i+o>row[1]
            self.db.execute("UPDATE gf_serving_receipts SET state=?,charged=?,input_tokens=?,output_tokens=?,wall=?,ttft=?,tpot=?,code=?,updated=? WHERE id=?",("uncertain" if over else "succeeded",max(i+o,row[1]) if over else i+o,i,o,wall,ttft,tpot,"usage_over_reservation" if over else "ok",self.now(),rid))
            if self.locality and locality and not over and row[3]:
                key,epoch=locality;self.locality.remember(self,row[2],key,row[3],epoch,self.now())
            elif self.locality and over and row[3]:self.locality.invalidate(self,row[3])
        if over:raise PlaneError(502,"usage_over_reservation","Engine exceeded reviewed context; operator reconciliation required")
    def uncertain(self,rid,code="dispatch_uncertain"):
        with self.tx():
            row=self.db.execute("SELECT replica,state FROM gf_serving_receipts WHERE id=?",(rid,)).fetchone()
            if self.locality and row and row[0] and row[1] in ("pending","running"):self.locality.invalidate(self,row[0])
            self.db.execute("UPDATE gf_serving_receipts SET state='uncertain',code=?,updated=? WHERE id=? AND state IN ('pending','running')",(code,self.now(),rid))
    def reconcile(self,rid,actor,confirmed,reason):
        if confirmed is not True or not isinstance(reason,str) or not 1<=len(reason.strip())<=256:raise PlaneError(400,"confirmation_required","Confirm the upstream request has stopped and provide reason")
        with self.tx():
            row=self.db.execute("SELECT state,updated FROM gf_serving_receipts WHERE id=?",(rid,)).fetchone()
            if not row or row[0] not in ("uncertain","pending","running") or row[0]!="uncertain" and self.now()-row[1]<120:raise PlaneError(409,"invalid_state")
            # Never refund ambiguous spend automatically, even after operator releases slot.
            now=self.now();self.db.execute("UPDATE gf_serving_receipts SET state='reconciled',updated=?,code='operator_confirmed_stop' WHERE id=?",(now,rid))
            self.db.execute("INSERT INTO gf_serving_audit VALUES(?,?,?,?,?,?)",(uuid.uuid4().hex,now,actor,"reconcile",rid,reason.strip()))
            return {"id":rid,"state":"reconciled"}
    def issue_key(self,tenant,scope,label,days,actor):
        ident(tenant)
        if scope not in ("read","submit","full") or not isinstance(label,str) or not 1<=len(label.strip())<=64 or not int_range(days,1,90):raise PlaneError(400,"invalid_key","Invalid serving key label, scope or expiration")
        raw="gfsk_"+secrets.token_urlsafe(32);key_id="key_"+uuid.uuid4().hex
        with self.tx():
            now=self.now()
            count=self.db.execute("SELECT COUNT(*) FROM gf_serving_keys WHERE tenant=? AND revoked IS NULL AND expires>?",(tenant,now)).fetchone()[0]
            if count>=32:raise PlaneError(429,"quota_exceeded","Maximum active keys reached")
            expires=now+days*86400
            self.db.execute("INSERT INTO gf_serving_keys VALUES(?,?,?,?,?,?,?,?)",(key_id,hashlib.sha256(raw.encode()).hexdigest(),tenant,scope,label.strip(),now,expires,None))
            self.db.execute("INSERT INTO gf_serving_audit VALUES(?,?,?,?,?,?)",(uuid.uuid4().hex,now,actor,"issue_key",key_id,"serving scope "+scope))
        return {"id":key_id,"tenant":tenant,"scope":scope,"expires":expires,"secret":raw,"one_time":True}
    def revoke_key(self,key_id,actor):
        ident(key_id)
        with self.tx():
            row=self.db.execute("SELECT revoked FROM gf_serving_keys WHERE id=?",(key_id,)).fetchone()
            if not row:raise PlaneError(404,"key_not_found")
            if row[0] is None:
                now=self.now();self.db.execute("UPDATE gf_serving_keys SET revoked=? WHERE id=?",(now,key_id))
                self.db.execute("INSERT INTO gf_serving_audit VALUES(?,?,?,?,?,?)",(uuid.uuid4().hex,now,actor,"revoke_key",key_id,"revoked"))
        return {"id":key_id,"revoked":True}
    def authenticate_key(self,token):
        if not isinstance(token,str) or not re.fullmatch(r"gfsk_[A-Za-z0-9_-]{43}",token):return None
        with self.tx():
            row=self.db.execute("SELECT id,tenant,scope FROM gf_serving_keys WHERE digest=? AND revoked IS NULL AND expires>?",(hashlib.sha256(token.encode()).hexdigest(),self.now())).fetchone()
            if not row:return None
            return ({"full":"tenant","read":"tenant_read","submit":"tenant_submit"}[row[2]], row[1], "serving-key:"+row[0])
    def list_keys(self):
        with self.tx():
            return [dict(r) for r in self.db.execute("SELECT id,tenant,scope,label,created,expires,revoked FROM gf_serving_keys ORDER BY created DESC LIMIT 512").fetchall()]
    def save_plan(self,plan_id,generation,body,actor,expected):
        ident(plan_id);check(int_range(generation,1,10000))
        data=canonical(body)
        if len(data.encode())>2*1024*1024:raise PlaneError(400,"plan_too_large")
        with self.tx():
            prev=self.db.execute("SELECT generation FROM gf_serving_plans WHERE id=?",(plan_id,)).fetchone()
            if (prev[0] if prev else 0)!=expected:raise PlaneError(409,"plan_conflict","Plan changed; reload before updating")
            t=self.now();self.db.execute("INSERT INTO gf_serving_plans VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET generation=excluded.generation,body=excluded.body,updated=excluded.updated",(plan_id,generation,data,t))
            self.db.execute("INSERT INTO gf_serving_audit VALUES(?,?,?,?,?,?)",(uuid.uuid4().hex,t,actor,"plan",plan_id,"generation "+str(generation)))
    def get_plan(self,plan_id):
        with self.tx():
            x=self.db.execute("SELECT generation,body FROM gf_serving_plans WHERE id=?",(plan_id,)).fetchone()
            return None if not x else {"generation":x[0],"state":json.loads(x[1])}
    def plan_list(self):
        with self.tx():return [{"id":r[0],"generation":r[1],"updated":float(r[2])} for r in self.db.execute("SELECT id,generation,updated FROM gf_serving_plans ORDER BY updated DESC LIMIT 128").fetchall()]
    def metric_snapshot(self):
        with self.tx():
            now=self.now();day=int(now//86400)
            active,uncertain=self.db.execute("SELECT COUNT(*),COALESCE(SUM(CASE WHEN state='uncertain' THEN 1 ELSE 0 END),0) FROM gf_serving_receipts WHERE state IN ('pending','running','uncertain')").fetchone()
            total,charged,inp,out,wall,ttft,tpot=self.db.execute("SELECT COUNT(*),COALESCE(SUM(charged),0),COALESCE(SUM(input_tokens),0),COALESCE(SUM(output_tokens),0),AVG(wall),AVG(ttft),AVG(tpot) FROM gf_serving_receipts WHERE day=?",(day,)).fetchone()
            result={"active_requests":int(active),"uncertain_requests":int(uncertain),"daily_requests":int(total),"daily_charged_tokens":int(charged),"daily_input_tokens":int(inp),"daily_output_tokens":int(out)}
            for key,value in (("daily_mean_wall_seconds",wall),("daily_mean_ttft_seconds",ttft),("daily_mean_tpot_seconds",tpot)):
                if value is not None:result[key]=float(value)
            return result
    def usage(self,tenant=None):
        with self.tx():
            day=int(self.now()//86400)
            where="day=?";args=[day]
            if tenant is not None:where+=" AND tenant=?";args.append(tenant)
            rows=self.db.execute("SELECT tenant,model,state,COUNT(*) AS requests,COALESCE(SUM(charged),0) AS charged,COALESCE(SUM(input_tokens),0) AS input_tokens,COALESCE(SUM(output_tokens),0) AS output_tokens,AVG(wall) AS avg_wall_s,AVG(ttft) AS avg_ttft_s,AVG(tpot) AS avg_tpot_s FROM gf_serving_receipts WHERE "+where+" GROUP BY tenant,model,state ORDER BY tenant,model,state LIMIT 4096",tuple(args)).fetchall()
            def primitive(r):
                d=dict(r)
                for k in ("requests","charged","input_tokens","output_tokens"):d[k]=int(d[k])
                for k in ("avg_wall_s","avg_ttft_s","avg_tpot_s"):d[k]=None if d[k] is None else float(d[k])
                return d
            latest=self.db.execute("SELECT id,tenant,model,operation,state,created,updated,replica,input_tokens,output_tokens,charged,wall,ttft,tpot,code FROM gf_serving_receipts WHERE "+where+" ORDER BY created DESC LIMIT 100",tuple(args)).fetchall()
            recent=[]
            for r in latest:
                d=dict(r)
                for k in ("created","updated","wall","ttft","tpot"):
                    d[k]=None if d[k] is None else float(d[k])
                recent.append(d)
            return {"day":day,"aggregates":[primitive(r) for r in rows],"recent":recent,"scope":"serving ledger; no prompt or result data"}

class ServingPlane:
    def __init__(self,config,tenants,pg_dsn=None,router=None,clock=time.time):
        self.config=validate_config(config,tenants)
        if router is None:
            from serving_engines import ServingRouter
            router=ServingRouter(config["router"])
        self.locality=ka.Locality(config["kv_affinity"],config["router"]["replicas"]) if config.get("kv_affinity") is not None else None
        self.router=router;self.ledger=Ledger(config,pg_dsn,clock,self.locality)
        if self.locality:self.router.health_failure_hook=self._locality_health_failure
        self.policies=config["tenant_policies"];self.limits=config["model_limits"];self.replicas=config["router"]["replicas"];self.managed=config.get("managed_replicas",{})
    def close(self):self.ledger.close()
    def ready(self):return self.ledger.ready()
    def models(self,tenant):
        p=self.policies.get(tenant)
        if not p:return []
        out=[]
        available={x["id"]:x["capabilities"] for x in self.router.models(tenant)} if hasattr(self.router,"models") else None
        for alias in p["models"]:
            caps=set(available.get(alias,[])) if available is not None else {cap for r in self.replicas.values() if r["model"]==alias and r.get("tenant") in (None,tenant) for cap in r["capabilities"]}
            if caps:out.append({"id":alias,"capabilities":sorted(caps)})
        return out
    def _admit(self,tenant,req,idem):
        p=self.policies.get(tenant);alias=req.get("model");op=req.get("operation")
        if not p or alias not in {x["id"] for x in self.models(tenant)}:raise PlaneError(403,"model_forbidden","Model is not authorized")
        caps=next(x["capabilities"] for x in self.models(tenant) if x["id"]==alias)
        if op not in caps:raise PlaneError(400,"unsupported_operation","Reviewed model does not support operation")
        if not isinstance(idem,str) or not 1<=len(idem)<=128:raise PlaneError(400,"idempotency_required","Idempotency-Key required")
        l=self.limits[alias];n=len(canonical(req.get("input")).encode())
        if n>l["max_input_bytes"] or req.get("max_tokens",1)>l["max_output_tokens"]:raise PlaneError(400,"context_budget","Request exceeds model limit")
        if op=="embedding" and type(req["input"]) is list:batch=len(req["input"])
        elif op=="rerank":batch=len(req["input"].get("documents",[]))
        else:batch=1
        if not 1<=batch<=l["max_batch"]:raise PlaneError(400,"batch_limit","Request batch exceeds model limit")
        # Reserve full reviewed context per input, rather than invent a tokenizer
        # count. Actual trusted engine usage settles; ambiguity holds the budget.
        rid,created=self.ledger.reserve(tenant,alias,op,idem,l["context_tokens"]*batch,p,l)
        return rid,created
    def _reserve(self,tenant,req,rid,only_replica=None):
        reservation=None
        try:
            allowed=(set(self.replicas)-set(self.managed))|{r["replica"] for r in sg.snapshot(self.ledger) if r["state"]=="active"} if self.managed else set(self.replicas)
            if only_replica is not None:allowed&={only_replica}
            kw={}
            if self.managed or only_replica is not None:kw["allowed_replicas"]=allowed
            key=self.locality.key(tenant,req) if self.locality else None
            if self.locality:kw["preferred_replica"]=self.locality.preferred(self.ledger,tenant,key)
            reservation=self.router.reserve(tenant,req,**kw)
            replica=reservation.replica_id if hasattr(reservation,"replica_id") else reservation["replica_id"]
            epoch=self.ledger.bind(rid,replica,self.replicas[replica]["max_inflight"])
            if self.locality:reservation.locality=(key,epoch)
            return reservation
        except BaseException:
            if reservation is not None:self.router.release(reservation)
            self.ledger.reject(rid)
            raise
    def _normalize(self,result,rid,created,req,timing=None,locality=None):
        # The router returns operation-specific normalized result. Explicitly
        # discard internal endpoint/engine metadata before exposing it.
        if not isinstance(result,dict):raise PlaneError(502,"invalid_engine_result")
        inner=result.get("result",result);usage=result.get("usage",inner.get("usage",{}))
        out={k:inner[k] for k in ("text","finish_reason","embeddings","results") if k in inner}
        out.update(id=rid,model=req["model"],created=created,usage=usage)
        self.ledger.settle(rid,usage,timing if timing is not None else result.get("timing",inner.get("timing",{})),locality)
        return out
    def invoke(self,tenant,normalized,idempotency_key,*,only_replica=None):
        rid,created=self._admit(tenant,normalized,idempotency_key)
        r=self._reserve(tenant,normalized,rid,only_replica)
        try:return self._normalize(self.router.invoke(r,normalized),rid,created,normalized,locality=getattr(r,"locality",None))
        except BaseException as e:
            if getattr(e,"dispatched",None) is False:self.ledger.reject(rid,verified_pre_dispatch=True)
            else:self.ledger.uncertain(rid)
            raise
        finally:self.router.release(r)
    def stream(self,tenant,normalized,idempotency_key):
        rid,created=self._admit(tenant,normalized,idempotency_key)
        r=self._reserve(tenant,normalized,rid);complete=False;src=None
        start=time.monotonic();first=None
        try:
            yield {"type":"start","id":rid,"model":normalized["model"],"created":created,"input_tokens":None}
            src=self.router.stream(r,normalized)
            for event in src:
                if event.get("type")=="delta":
                    if first is None:first=time.monotonic()-start
                    yield event
                elif event.get("type")=="done":
                    timing=event["result"].get("timing",{})
                    if not timing:timing={"wall_s":time.monotonic()-start,"ttft_s":first}
                    res=self._normalize(event["result"],rid,created,normalized,timing,getattr(r,"locality",None));complete=True
                    yield {"type":"done","result":res};return
                else:raise PlaneError(502,"invalid_engine_stream")
            raise PlaneError(502,"incomplete_engine_stream")
        finally:
            if src is not None and hasattr(src,"close"):src.close()
            self.router.release(r)
            if not complete:self.ledger.uncertain(rid)
    def _locality_health_failure(self,replica):
        with self.ledger.tx():self.locality.invalidate(self.ledger,replica)
    def cold_locality(self,replica):
        if self.locality is None:raise ValueError("request locality disabled")
        with self.ledger.tx():
            generation=self.locality.invalidate(self.ledger,replica)
            self.ledger.db.execute("INSERT INTO gf_serving_audit VALUES(?,?,?,?,?,?)",(uuid.uuid4().hex,self.ledger.now(),"local-operator","cold_locality",replica,"routing hint invalidated; no KV migration"))
        return {"replica":replica,"generation":generation,"state":"cold_hint_only","engine_cache_evicted":False,"live_migration":False}
    def warm_locality(self,replica,operation,prefix,operation_id):
        # Operator-only local command, never accepted from public protocol.
        if self.locality is None or replica not in self.locality.policy.get("warmup_replicas",{}):raise ValueError("replica warmup not reviewed")
        r=self.replicas[replica];tenant=r["tenant"]
        if operation not in ("chat","completion") or operation not in r["capabilities"] or type(prefix) is not str or not 32<=len(prefix.encode("utf-8"))<=2048 or not isinstance(operation_id,str) or not re.fullmatch(r"[0-9a-f]{32}",operation_id):
            raise ValueError("bounded reviewed public prefix and unique operation ID required")
        if hashlib.sha256(prefix.encode("utf-8")).hexdigest() not in self.locality.policy["warmup_replicas"][replica]:raise ValueError("prefix not reviewed for this dedicated replica")
        req={"model":r["model"],"operation":operation,"input":prefix if operation=="completion" else [{"role":"system","content":prefix},{"role":"user","content":"Ready?"}],"stream":False,"max_tokens":2,"temperature":0}
        # A single normal tenant-quota-governed inference. No unmetered or
        # automatic replay and no special engine cache APIs.
        result=self.invoke(tenant,req,"warm."+operation_id,only_replica=replica)
        return {"replica":replica,"receipt":result["id"],"usage":result["usage"],"state":"request_completed_cache_unverified","live_migration":False}
    def gate_status(self,replica):return sg.status(self.ledger,replica)
    def gate(self,action):
        # Trusted local controller verifies K8s observation; router separately
        # verifies private TLS endpoint and exact model identity before activation.
        try:
            rid=action.get("replica");healthy=False
            if action.get("verb")=="activate" and rid in self.managed:
                rows=self.router.refresh_health([rid],require_fresh=True)
                healthy=any(r["id"]==rid and r["healthy"] for r in rows)
            return sg.execute(self.ledger,action,healthy)
        except (PlaneError,ValueError,TypeError,KeyError) as e:
            return {"action_id":action.get("action_id"),"fence":action.get("fence"),"outcome":"rejected","receipt":{"code":getattr(e,"code","invalid_gate")}}
        except StorageUnavailable:
            return {"action_id":action.get("action_id"),"fence":action.get("fence"),"outcome":"uncertain","receipt":{"code":"ledger_outcome_uncertain"}}
    def key_action(self,body,actor):
        action=body["action"]
        if action=="issue":
            if body.get("tenant") not in self.policies:raise PlaneError(400,"invalid_tenant","Unknown serving workspace")
            return self.ledger.issue_key(body["tenant"],body["scope"],body["label"],body["days"],actor)
        if action=="revoke":return self.ledger.revoke_key(body["id"],actor)
        raise ValueError("invalid key action")
    def metrics(self):
        # Ledger gauges are the same across Hub replicas; do not sum them.
        rows=self.router.status()
        m={"enabled":1,"configured_replicas":len(rows),"healthy_replicas":sum(x["healthy"] is True for x in rows),"ledger_ready":1}
        try:m.update(self.ledger.metric_snapshot())
        except StorageUnavailable:m["ledger_ready"]=0
        return "\n".join(f"gpu_fabric_serving_{k} {v}" for k,v in m.items())+"\n"
    def status(self):
        return {"request_locality":self.locality.snapshot(self.ledger) if self.locality else {"enabled":False},"enabled":True,"workspaces":sorted(self.policies),"hardware_verified":False,"scope":"dedicated reviewed engine endpoints; not static Worker pool","replicas":self.router.status(),"managed_replica_gates":sg.snapshot(self.ledger),"usage":self.ledger.usage(),"plans":self.ledger.plan_list(),"mock":not self.ledger.pg}
