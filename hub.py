"""Durable application job scheduler; explicitly not a virtual GPU driver."""
import threading,fcntl,json,math,time,uuid,hashlib,re
from dataclasses import dataclass,asdict
from pgstore import PGStore,StorageUnavailable,schema
from broker import describe,BrokerError
from sqlite_security import connect_checked,HUB_DDL,sqlite3,require_sqlite
from telemetry import validate
import perf
from kv import validate_kv
from faults import validate_fault
from compliance import Compliance
from software_slices import parse_layout
@dataclass(frozen=True)
class Policy:
    weight:int; max_pending:int; max_bytes:int; daily_units:int; profiles:tuple; wait_seconds:int=120; max_running:int=64; result_retention_seconds:int=86400; routing_mode:str="fair"; completion_target_seconds:int=0; organization:str=""; trust_domain:str=""; max_pending_units:int=0; max_running_units:int=0; software_slice_only:bool=False
@dataclass(frozen=True)
class OrgPolicy:
    max_pending:int; max_running:int; max_bytes:int; daily_units:int
@dataclass(frozen=True)
class WorkerPolicy:
    node:str; physical_id:str; profile:str; batch_bytes:int; batch_size:int; rate_yuan_hour:float=0; backend:str="cpu"; min_free_mib:int=256; max_temperature_c:int=85; allowed_uuids:tuple=(); engine_revision:str="unversioned"; trust_domain:str=""; max_kv_utilization:float=0; rack:str=""; power_domain:str=""; runtime_image:str=""; kv_capacity_bytes:int=0; tail_drain:bool=False; software_slices:dict|None=None
def gpu_id(value):
    if not isinstance(value,str) or not re.fullmatch(r"GPU-[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}",value):raise ValueError("NVIDIA physical GPU UUID required")
    return "GPU-"+value[4:].lower()
def canon(p):return json.dumps(p,sort_keys=True,separators=(",",":"),allow_nan=False)
def policy_dict(value):
    """Preserve legacy policy hashes when optional scheduling controls are disabled."""
    result=asdict(value)
    for name in ("max_pending_units","max_running_units","kv_capacity_bytes","tail_drain","software_slice_only"):
        if name in result and result[name]==0:del result[name]
    if result.get("software_slices") is None:result.pop("software_slices",None)
    return result
def session_digest(session):return hashlib.sha256(session.encode()).hexdigest() if session else None
def rollout_end_id(rid):return str(uuid.uuid5(uuid.NAMESPACE_URL,"gpu-fabric:rollout-end:"+rid))
def valid_rollout_identity(rid,digest):
    try:return isinstance(rid,str) and str(uuid.UUID(rid))==rid and isinstance(digest,str) and bool(re.fullmatch(r"[0-9a-f]{64}",digest))
    except ValueError:return False
class Tx:
    def __init__(self,h,bootstrap=False):self.h=h;self.bootstrap=bootstrap
    def __enter__(self):
        self.h.lock.acquire()
        try:
            self.h.db.execute("BEGIN IMMEDIATE")
            if not self.bootstrap:self.h.reap()
            # One transaction/primary connection; domain errors roll back only the business
            # mutation, with overdue leases still fenced and persisted.
            self.h.db.execute("SAVEPOINT work")
        except Exception:
            try:
                if self.h.db.in_transaction:self.h.db.execute("ROLLBACK")
            finally:self.h.lock.release()
            raise
    def __exit__(self,t,*_):
        try:
            if t and issubclass(t,BrokerError):
                self.h.db.execute("ROLLBACK TO SAVEPOINT work")
                self.h.db.execute("COMMIT")
            else:self.h.db.execute("ROLLBACK" if t else "COMMIT")
        except Exception:
            if self.h.db.in_transaction:self.h.db.execute("ROLLBACK")
            raise
        finally:self.h.lock.release()
class Hub:
    def __init__(self,db,tenants,workers,estimators=None,clock=time.time,timeout=15,max_run=300,pg_dsn=None,shared_sqlite_test=False,config_revision="v014",retry_pure_matmul=0,organizations=None,blob_store=None,observers=None,compliance=None,pg_reuse_seconds=0):
        self.tenants=tenants;self.workers=workers;self.organizations=organizations or {};self.blob_store=blob_store;self.observers=observers or {};self.compliance=compliance or Compliance();self.est=estimators or {"matmul":describe};self.clock=clock;self.timeout=timeout;self.max_run=max_run
        if type(retry_pure_matmul) is not int or not 0<=retry_pure_matmul<=2:raise ValueError("retry_pure_matmul must be 0..2")
        self.retry_pure=retry_pure_matmul
        if not tenants or not workers:raise ValueError("enrollment required")
        self.approved={};self.slice_layouts={};slice_contracts={};static=set();node_pools={};slots={}
        for wid,w in workers.items():
            if any(not isinstance(x,str) or len(x)>128 for x in (w.node,w.rack,w.power_domain)):raise ValueError("invalid failure domain label")
            if w.node=="__cluster__":raise ValueError("reserved node name")
            if w.physical_id=="auto":
                if w.backend not in ("cuda","vllm") or not isinstance(w.allowed_uuids,(tuple,list)) or not w.allowed_uuids:raise ValueError("approved GPU UUID pool required")
                pool={gpu_id(i) for i in w.allowed_uuids}
                if len(pool)!=len(w.allowed_uuids):raise ValueError("duplicate UUID in node pool")
                if w.node in node_pools and node_pools[w.node]!=pool:raise ValueError("node slot policies must share identical UUID pool")
                node_pools[w.node]=pool;slots[w.node]=slots.get(w.node,0)+1;self.approved[wid]=pool
            else:
                if w.allowed_uuids:raise ValueError("static slot cannot have a second UUID pool")
                uid=w.physical_id.lower() if w.backend=="cpu" else gpu_id(w.physical_id)
                if uid in static:raise ValueError("duplicate physical GPU forbidden")
                static.add(uid);self.approved[wid]={uid}
            if not isinstance(w.trust_domain,str) or len(w.trust_domain)>128 or type(w.max_kv_utilization) not in (float,int) or not math.isfinite(w.max_kv_utilization) or not 0<=w.max_kv_utilization<=1 or (w.max_kv_utilization and w.backend!="vllm"):raise ValueError("invalid trust domain or KV policy")
            if type(w.kv_capacity_bytes) is not int or not 0<=w.kv_capacity_bytes<=2**50 or (w.kv_capacity_bytes and (w.backend!="vllm" or not w.max_kv_utilization)):raise ValueError("KV capacity requires vLLM and an explicit utilization limit")
            if type(w.tail_drain) is not bool or (w.tail_drain and (w.backend!="vllm" or not w.kv_capacity_bytes or self.compliance.mode=="commercial")):raise ValueError("experimental tail drain requires vLLM KV capacity and non-commercial mode")
            if w.software_slices is not None:
                if self.compliance.mode=="commercial" or w.backend not in ("cpu","cuda","vllm") or (w.backend!="vllm" and w.profile!="matmul") or (w.backend=="vllm" and (w.profile=="matmul" or w.kv_capacity_bytes or w.max_kv_utilization or w.tail_drain)):
                    raise ValueError("software slices are experimental trusted application workers; vLLM uses per-slice KV reservations only")
                layout=parse_layout(w.software_slices,w.backend)
                aliases=layout.profiles if layout.heterogeneous else (w.profile,)
                if w.profile not in aliases or any(alias not in self.est or (w.backend=="vllm" and alias=="matmul") for alias in aliases):raise ValueError("slice model profile not configured")
                if layout.heterogeneous and any(alias.startswith("__slice_turn__:") for alias in self.est):raise ValueError("reserved internal slice scheduling profile")
                for alias in aliases:
                    if w.backend=="vllm":
                        contract=layout.model_contract(alias)
                        if alias in slice_contracts and slice_contracts[alias]!=contract:raise ValueError("slice model contract differs across workers")
                        slice_contracts[alias]=contract
                        # Gateway verifies manifest and tokenizer paths; defensively
                        # verify bound production estimator's numeric contract here.
                        estimator=getattr(self.est[alias],"__self__",None)
                        if layout.heterogeneous and estimator is not None and (getattr(estimator,"kv",contract.kv_bytes_per_token)!=contract.kv_bytes_per_token or getattr(estimator,"max_context",contract.max_context)!=contract.max_context):
                            raise ValueError("slice estimator contract mismatch")
                for part in layout.slices:
                    owner=tenants.get(part.tenant);profile=part.profile if layout.heterogeneous else w.profile
                    if not owner or owner.software_slice_only is not True or owner.routing_mode!="fair" or owner.trust_domain!=w.trust_domain or tuple(owner.profiles)!=(profile,):raise ValueError("slice owner must be enrolled in matching isolated fair profile")
                self.slice_layouts[wid]=layout
            if not isinstance(w.engine_revision,str) or not 1<=len(w.engine_revision)<=128:raise ValueError("engine revision required")
            if type(w.min_free_mib) is not int or not 0<=w.min_free_mib<=65536 or type(w.max_temperature_c) is not int or not 40<=w.max_temperature_c<=100:raise ValueError("invalid GPU health policy")
            if w.profile not in self.est or not 1<=w.batch_size<=64 or w.batch_bytes<=0 or not math.isfinite(w.rate_yuan_hour) or w.rate_yuan_hour<0:raise ValueError("bad worker")
            if w.backend=="cpu":
                if not w.physical_id.startswith("demo-cpu-") or w.rate_yuan_hour:raise ValueError("CPU demo cannot be billed as GPU")
            elif w.backend not in ("cuda","vllm"):raise ValueError("NVIDIA backend required")
        seen=set(static)
        for node,pool in node_pools.items():
            if slots[node]>len(pool) or seen.intersection(pool):raise ValueError("node slot oversubscription or cross-node UUID duplication")
            seen.update(pool)
        for name,o in self.organizations.items():
            if not isinstance(name,str) or not name or any(type(v) is not int or v<=0 for v in asdict(o).values()):raise ValueError("invalid organization policy")
        for t in tenants.values():
            if not isinstance(t.trust_domain,str) or len(t.trust_domain)>128:raise ValueError("invalid tenant trust domain")
            if t.organization and t.organization not in self.organizations:raise ValueError("organization not configured")
            if t.routing_mode not in ("fair","cost_sla") or type(t.completion_target_seconds) is not int or not 0<=t.completion_target_seconds<=86400:raise ValueError("invalid SLA policy")
            if type(t.max_running) is not int or not 1<=t.max_running<=100000 or type(t.result_retention_seconds) is not int or not 1<=t.result_retention_seconds<=31536000:raise ValueError("invalid tenant execution or retention policy")
            if any(type(v) is not int or not 0<=v<=10**12 for v in (t.max_pending_units,t.max_running_units)) or (t.max_pending_units and t.max_running_units and t.max_running_units>t.max_pending_units):raise ValueError("invalid outstanding/running unit budgets")
            if type(t.software_slice_only) is not bool or (t.software_slice_only and (t.routing_mode!="fair" or len(t.profiles)!=1)):raise ValueError("software slice tenant must use one trusted application profile")
            if min(t.weight,t.max_pending,t.max_bytes,t.daily_units,t.wait_seconds)<=0 or set(t.profiles)-self.est.keys():raise ValueError("bad tenant")
        if any(t.software_slice_only and not any(layout.by_tenant(name) for layout in self.slice_layouts.values()) for name,t in tenants.items()):raise ValueError("software slice tenant lacks an assigned slice")
        self.compliance.config_check(tenants,workers,self.approved,retry_pure_matmul,clock())
        self.lock=threading.RLock();self.file=None;self.signal=threading.Condition();self.epochs={profile:0 for profile in self.est};self.local_claim_checks=0;self.local_empty_checks=0
        if not pg_dsn:require_sqlite()
        if not pg_dsn and not shared_sqlite_test and db!=":memory:":
            self.file=open(db+".lock","a")
            try:fcntl.flock(self.file.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
            except OSError:self.file.close();raise RuntimeError("one active Hub required")
        if pg_dsn:self.db=PGStore(pg_dsn,reuse_seconds=pg_reuse_seconds)
        else:
            try:
                self.db=connect_checked(db,"hub",allow_partial=True,check_same_thread=False,isolation_level=None,timeout=30)
                self.db.row_factory=sqlite3.Row
                self.db.execute("PRAGMA journal_mode=WAL")
            except Exception:
                if getattr(self,"db",None):self.db.close()
                if self.file:self.file.close()
                raise
        ddl=HUB_DDL
        policy_hash=hashlib.sha256(canon({"tenants":{k:policy_dict(v) for k,v in tenants.items()},"workers":{k:policy_dict(v) for k,v in workers.items()},"organizations":{k:asdict(v) for k,v in self.organizations.items()},"result_store":self.blob_store.identity if self.blob_store else None,"observers":self.observers,"compliance_mode":self.compliance.mode,"compliance_digest":self.compliance.digest,"market":self.compliance.market,"revision":config_revision,"max_run":max_run,"timeout":timeout,"retry_pure_matmul":retry_pure_matmul}).encode()).hexdigest()
        try:
            with Tx(self,bootstrap=True):
                pg=getattr(self.db,"is_postgres",False)
                exists=self.db.execute("SELECT to_regclass('hub_meta') IS NOT NULL" if pg else "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='hub_meta')").fetchone()[0]
                if exists:
                    guard=self.db.execute("SELECT v FROM hub_meta WHERE k='dr_guard'").fetchone()
                    if guard:raise ValueError("restored database must remain inactive until explicit source fencing/promotion")
                    old=self.db.execute("SELECT v FROM hub_meta WHERE k='policy_hash'").fetchone()
                    if old and old[0]!=policy_hash:raise ValueError("replica policy mismatch; coordinated config migration required")
                    version=self.db.execute("SELECT v FROM hub_meta WHERE k='schema_version'").fetchone()
                    if version and version[0]!="1":raise ValueError("unsupported database schema version")
                # Static DDL and policy validation share the transaction/fence; an
                # incompatible replica cannot modify schema or reap jobs at startup.
                for stmt in (schema(ddl) if pg else ddl).split(";"):
                    if stmt.strip():self.db.execute(stmt)
                self.db.execute("INSERT INTO hub_meta VALUES('policy_hash',?) ON CONFLICT(k) DO NOTHING",(policy_hash,))
                self.db.execute("INSERT INTO hub_meta VALUES('schema_version','1') ON CONFLICT(k) DO NOTHING")
        except Exception:
            self.close();raise
    def _now(self):
        return self.db.now() if getattr(self.db,"is_postgres",False) else self.clock()
    def ready(self):
        # Readiness must not queue behind a stalled transaction on this Hub.
        # Traffic retries remain application-owned and use idempotency keys.
        if not self.lock.acquire(timeout=0.2):return False
        try:
            return self.db.ready() if getattr(self.db,"is_postgres",False) else bool(self.db.execute("SELECT 1").fetchone()[0])
        finally:self.lock.release()
    def tx(self):return Tx(self)
    def reap(self):
        now=self._now()
        for w in self.db.execute("SELECT p.* FROM peers p LEFT JOIN batches b ON p.active=b.id WHERE p.state IN ('ready','busy') AND (p.seen<? OR b.deadline<?)",(now-self.timeout,now)).fetchall():
            b=self.db.execute("SELECT * FROM batches WHERE id=?",(w["active"],)).fetchone() if w["active"] else None
            if now-w["seen"]>self.timeout or (b and now>b["deadline"]):
                if b and b["state"]=="active":
                    self._fence(w,b,now,"lease expired")
                else:
                    if self._rollout_target(w["id"]) and w["session"]:
                        self.db.execute("INSERT INTO worker_departures VALUES(?,?,?) ON CONFLICT DO NOTHING",(w["id"],w["session"],now))
                        self.db.execute("UPDATE peers SET state='offline',session=NULL,active=NULL WHERE id=?",(w["id"],))
                    else:self.db.execute("UPDATE peers SET state='offline' WHERE id=?",(w["id"],))
        self.db.execute("UPDATE jobs SET status='expired',ended=?,payload='',error='queue deadline expired' WHERE status='queued' AND queue_deadline<=?",(now,now))
        self.db.execute("UPDATE jobs SET result=NULL,result_ref=NULL WHERE result_expires<=? AND (result IS NOT NULL OR result_ref IS NOT NULL)",(now,))
        self.db.execute("DELETE FROM job_events WHERE job IN (SELECT id FROM jobs WHERE status IN ('lost','failed','cancelled','expired') OR result_expires<=?)",(now,))
    def _fence(self,w,b,now,reason):
        # Unknown hardware work may have happened. Fence all receipts and only retry
        # explicitly enabled, pure deterministic work; no model inference replay.
        rollout=self._rollout_target(w["id"])
        # Quarantine is an irreversible session fence. Even after verified
        # repair and operator release, the old process must not enroll again
        # with the same identifier on any Hub replica.
        if w["session"]:
            self.db.execute("INSERT INTO worker_departures VALUES(?,?,?) ON CONFLICT DO NOTHING",(w["id"],w["session"],now))
        if b and b["state"]=="active":
            for j in self.db.execute("SELECT * FROM jobs WHERE lease=? AND status='running'",(b["id"],)).fetchall():
                if not rollout and self.retry_pure and self.compliance.feature("pure_retry",now) and j["profile"]=="matmul" and j["attempts"]<=self.retry_pure and now<j["queue_deadline"]:
                    self.db.execute("UPDATE jobs SET status='queued',worker=NULL,lease=NULL,started=NULL,lost_attempts=lost_attempts+1,error=NULL WHERE id=?",(j["id"],))
                else:self.db.execute("UPDATE jobs SET status='lost',ended=?,error=?,payload='',lost_attempts=lost_attempts+1 WHERE id=?",(now,reason+"; not replayed",j["id"]))
            self.db.execute("UPDATE batches SET state='expired' WHERE id=?",(b["id"],))
            self.db.execute("DELETE FROM batch_perf_context WHERE lease=?",(b["id"],))
        self.db.execute("UPDATE peers SET state='quarantined' WHERE id=?",(w["id"],))
    def _open_faults(self):
        return self.db.execute("SELECT id,scope,target,code,severity FROM hardware_faults WHERE status='open'").fetchall()
    def _matching_faults(self,wid,peer,incidents):
        p=self.workers[wid]
        uid=peer["physical_id"] if peer else (gpu_id(p.physical_id) if p.backend!="cpu" and p.physical_id!="auto" else None)
        scopes={"node":p.node,"rack":p.rack,"power_domain":p.power_domain,"gpu":uid}
        return [r for r in incidents if scopes.get(r["scope"])==r["target"]]
    def hardware_event(self,source,event_id,scope,target,code,detail):
        if not isinstance(event_id,str) or not 1<=len(event_id)<=128 or not isinstance(target,str) or not 1<=len(target)<=128 or not isinstance(detail,str) or not 1<=len(detail)<=512:raise BrokerError("invalid hardware event")
        try:
            severity=validate_fault(scope,code)
            if scope=="gpu":target=gpu_id(target)
        except ValueError as e:raise BrokerError(str(e)) from e
        if source not in self.observers or target not in self.observers[source].get(scope,[]):raise BrokerError("observer not authorized for fault target")
        # Scope is configured by operator rather than chosen by hardware observer.
        if scope=="gpu":
            exists=any(target in uuids for uuids in self.approved.values())
        else:exists=any(getattr(w,scope)==target for w in self.workers.values())
        if not exists:raise BrokerError("unknown fault target")
        digest=hashlib.sha256(canon([scope,target,code,detail]).encode()).hexdigest()
        with self.tx():
            old=self.db.execute("SELECT * FROM hardware_receipts WHERE source=? AND event_id=?",(source,event_id)).fetchone()
            if old:
                if old["digest"]!=digest:raise BrokerError("conflicting hardware observation")
                return {"id":old["incident"],"severity":severity,"duplicate":True}
            # Coalesce repeated readings into the existing open incident, record each receipt for replay safety.
            opened=self.db.execute("SELECT id FROM hardware_faults WHERE source=? AND scope=? AND target=? AND code=? AND status='open'",(source,scope,target,code)).fetchone()
            if opened:
                self.db.execute("INSERT INTO hardware_receipts VALUES(?,?,?,?)",(source,event_id,digest,opened["id"]))
                return {"id":opened["id"],"severity":severity,"coalesced":True}
            now=self._now();fid=str(uuid.uuid4());self.db.execute("INSERT INTO hardware_faults VALUES(?,?,?,?,?,?,?,?,?,?,?,NULL,NULL,NULL)",(fid,source,event_id,digest,scope,target,code,severity,"open",detail,now))
            self.db.execute("INSERT INTO hardware_receipts VALUES(?,?,?,?)",(source,event_id,digest,fid))
            peers={r["id"]:r for r in self.db.execute("SELECT * FROM peers")};affected=0
            incident={"id":fid,"scope":scope,"target":target,"severity":severity,"code":code}
            for wid in self.workers:
                peer=peers.get(wid)
                if not self._matching_faults(wid,peer,[incident]):continue
                affected+=1
                if severity=="critical" and peer:
                    b=self.db.execute("SELECT * FROM batches WHERE id=?",(peer["active"],)).fetchone() if peer["active"] else None
                    self._fence(peer,b,now,"hardware fault "+code)
                    self.db.execute("DELETE FROM inventory WHERE worker=?",(wid,))
                    self.db.execute("DELETE FROM cache_inventory WHERE worker=?",(wid,))
            self.db.execute("INSERT INTO ops_events VALUES(?,?,?,?,?,?)",(str(uuid.uuid4()),now,target,"hardware_"+severity,code+": "+detail,source))
        return {"id":fid,"severity":severity,"affected_slots":affected,"duplicate":False}
    def fault_list(self):
        with self.tx():return [dict(r) for r in self.db.execute("SELECT id,source,scope,target,code,severity,status,detail,opened,closed,closed_by,close_reason FROM hardware_faults ORDER BY CASE WHEN status='open' THEN 0 ELSE 1 END,opened DESC LIMIT 500")]
    def clear_fault(self,fid,reason,verified,actor):
        if verified is not True or not isinstance(reason,str) or not 1<=len(reason.strip())<=512:raise BrokerError("verified inspection evidence required")
        with self.tx():
            f=self.db.execute("SELECT * FROM hardware_faults WHERE id=?",(fid,)).fetchone()
            if not f:raise BrokerError("fault not found")
            if f["status"]=="open":
                self.db.execute("UPDATE hardware_faults SET status='closed',closed=?,closed_by=?,close_reason=? WHERE id=?",(self._now(),actor,reason.strip(),fid))
                self.db.execute("INSERT INTO ops_events VALUES(?,?,?,?,?,?)",(str(uuid.uuid4()),self._now(),f["target"],"fault_cleared",reason.strip(),actor))
            return {"id":fid,"closed":True}
    def recover_worker(self,wid,reason,old_process_stopped,actor):
        if wid not in self.workers or old_process_stopped is not True or not isinstance(reason,str) or not 1<=len(reason.strip())<=512:raise BrokerError("old process stop verification required")
        with self.tx():
            peer=self.db.execute("SELECT * FROM peers WHERE id=?",(wid,)).fetchone()
            if not peer or peer["state"]!="quarantined":raise BrokerError("worker not quarantined")
            if self._matching_faults(wid,peer,self._open_faults()):raise BrokerError("hardware incident still open")
            b=self.db.execute("SELECT state FROM batches WHERE id=?",(peer["active"],)).fetchone() if peer["active"] else None
            if b and b["state"]=="active":raise BrokerError("active lease remains")
            # Existing quarantines created by older releases may not have a
            # tombstone. Preserve their observed session before clearing it.
            if peer["session"]:
                self.db.execute("INSERT INTO worker_departures VALUES(?,?,?) ON CONFLICT DO NOTHING",(wid,peer["session"],self._now()))
            self.db.execute("UPDATE peers SET state='offline',active=NULL,session=NULL WHERE id=?",(wid,))
            self.db.execute("DELETE FROM inventory WHERE worker=?",(wid,))
            self.db.execute("DELETE FROM cache_inventory WHERE worker=?",(wid,))
            self.db.execute("INSERT INTO ops_events VALUES(?,?,?,?,?,?)",(str(uuid.uuid4()),self._now(),wid,"worker_released",reason.strip(),actor))
            return {"worker":wid,"state":"offline","fresh_registration_required":True}
    def _worker_profiles(self,wid):
        layout=self.slice_layouts.get(wid)
        return layout.profiles if layout and layout.heterogeneous else (self.workers[wid].profile,)
    def _slice_fit(self,wid,t,b,units,profile=None):
        layout=self.slice_layouts.get(wid)
        if layout is None:return not self.tenants[t].software_slice_only and (profile is None or profile==self.workers[wid].profile)
        part=layout.by_tenant(t)
        return bool(part and self.tenants[t].software_slice_only and
                    (profile is None or profile==(part.profile if layout.heterogeneous else self.workers[wid].profile))
                    and b<=part.request_bytes and units<=part.max_units)
    def submit(self,t,profile,payload,idem):
        if t not in self.tenants:raise BrokerError("unknown tenant")
        p=self.tenants[t]
        if profile not in p.profiles or not isinstance(idem,str) or not 1<=len(idem)<=128:raise BrokerError("profile unauthorized or missing idempotency key")
        shape,b,units=self.est[profile](payload)
        if p.software_slice_only and profile!="matmul" and payload.get("stream") is True:raise BrokerError("model slice currently supports non-streaming generation only")
        if not any(profile in self._worker_profiles(wid) and w.trust_domain==p.trust_domain and b<=w.batch_bytes and (not w.kv_capacity_bytes or b<=int(w.kv_capacity_bytes*w.max_kv_utilization)) and self._slice_fit(wid,t,b,units,profile) for wid,w in self.workers.items()):raise BrokerError("job exceeds worker capacity")
        val=canon(payload);digest=hashlib.sha256((profile+":"+val).encode()).hexdigest()
        with self.tx():
            existing=self.db.execute("SELECT id,digest FROM jobs WHERE tenant=? AND idem=?",(t,idem)).fetchone()
            if existing:
                if existing["digest"]!=digest:raise BrokerError("idempotency conflict")
                return existing["id"]
            now=self._now();self.compliance.ensure_valid(now)
            if p.routing_mode=="cost_sla" and not self.compliance.feature("cost_sla",now):raise BrokerError("cost/SLA feature review expired")
            day=int(now//86400)
            n,used,pending_units=self.db.execute("SELECT COUNT(*),COALESCE(SUM(bytes),0),COALESCE(SUM(units),0) FROM jobs WHERE tenant=? AND status IN ('queued','running')",(t,)).fetchone()
            total=self.db.execute("SELECT COALESCE(SUM(units),0) FROM jobs WHERE tenant=? AND day=? AND status NOT IN ('cancelled','expired')",(t,day)).fetchone()[0]
            if n>=p.max_pending or used+b>p.max_bytes or total+units>p.daily_units or (p.max_pending_units and pending_units+units>p.max_pending_units) or (p.max_running_units and units>p.max_running_units):raise BrokerError("tenant quota exceeded")
            if p.organization:
                o=self.organizations[p.organization]
                n0,b0=self.db.execute("SELECT COUNT(*),COALESCE(SUM(bytes),0) FROM jobs WHERE organization=? AND status IN ('queued','running')",(p.organization,)).fetchone()
                u0=self.db.execute("SELECT COALESCE(SUM(units),0) FROM jobs WHERE organization=? AND day=? AND status NOT IN ('cancelled','expired')",(p.organization,day)).fetchone()[0]
                if n0>=o.max_pending or b0+b>o.max_bytes or u0+units>o.daily_units:raise BrokerError("organization quota exceeded")
            v=self.db.execute("SELECT value FROM vt WHERE profile=?",(profile,)).fetchone()
            last=self.db.execute("SELECT finish FROM fair WHERE profile=? AND tenant=?",(profile,t)).fetchone()
            finish=max(v[0] if v else 0,last[0] if last else 0)+units/p.weight
            self.db.execute("INSERT INTO fair VALUES(?,?,?) ON CONFLICT(profile,tenant) DO UPDATE SET finish=excluded.finish",(profile,t,finish))
            jid=str(uuid.uuid4())
            self.db.execute("INSERT INTO jobs(id,tenant,profile,idem,digest,payload,shape,bytes,units,vfinish,status,created,queue_deadline,day,completion_deadline,organization) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",(jid,t,profile,idem,digest,val,shape,b,units,finish,"queued",now,now+p.wait_seconds,day,now+p.completion_target_seconds if p.completion_target_seconds else None,p.organization))
        self._notify(profile)
        return jid
    def _notify(self,profile):
        with self.signal:
            self.epochs[profile]+=1;self.signal.notify_all()
    def _notify_worker(self,wid):
        with self.signal:
            for profile in self._worker_profiles(wid):self.epochs[profile]+=1
            self.signal.notify_all()
    def claim_wait(self,wid,session,poll,wait_seconds=0):
        if type(wait_seconds) is not int or not 0<=wait_seconds<=5:raise BrokerError("wait_seconds must be 0..5")
        if wid not in self.workers:raise BrokerError("unknown worker")
        profiles=self._worker_profiles(wid);deadline=time.monotonic()+wait_seconds
        # Local commit notification, bounded cross-Hub poll (no transaction or advisory
        # lock held while waiting). Same poll identifier survives HTTP retry.
        while True:
            with self.signal:epoch=tuple(self.epochs[profile] for profile in profiles)
            result=self.claim(wid,session,poll)
            with self.signal:
                self.local_claim_checks+=1
                if not result["jobs"]:self.local_empty_checks+=1
            left=deadline-time.monotonic()
            if result["jobs"] or left<=0:return result
            with self.signal:self.signal.wait_for(lambda:tuple(self.epochs[profile] for profile in profiles)!=epoch,timeout=min(1.5,left))
    def register(self,wid,session,physical,report=None,cache=None,slice_layout_sha256=None):
        if wid not in self.workers or not isinstance(physical,str) or not isinstance(session,str) or not re.fullmatch(r"[a-f0-9-]{36}",session):raise BrokerError("worker enrollment/identity mismatch")
        try:physical=physical.lower() if self.workers[wid].backend=="cpu" else gpu_id(physical)
        except ValueError as e:raise BrokerError("invalid physical GPU UUID") from e
        if physical not in self.approved[wid]:raise BrokerError("worker GPU outside approved device inventory")
        layout=self.slice_layouts.get(wid)
        if slice_layout_sha256!=(layout.digest if layout else None):raise BrokerError("worker slice layout attestation mismatch")
        if layout and self.workers[wid].backend!="cpu":
            try:checked=validate(report,physical)
            except (BrokerError,ValueError,TypeError,AttributeError) as e:raise BrokerError("slice GPU telemetry required") from e
            if checked["total_mib"]!=layout.device_total_mib:raise BrokerError("slice physical memory inventory mismatch")
            if layout.backend=="vllm" and set(checked.get("software_slice_status",{}))!={s.id for s in layout.slices}:raise BrokerError("model slice lifecycle telemetry missing or mismatched")
        with self.tx():
            if self.db.execute("SELECT 1 FROM worker_departures WHERE worker=? AND session=?",(wid,session)).fetchone():raise BrokerError("departed session cannot register again")
            old=self.db.execute("SELECT * FROM peers WHERE id=?",(wid,)).fetchone()
            if self.compliance.mode=="commercial":
                try:valid_report=validate(report,physical)
                except (ValueError,TypeError,AttributeError) as e:raise BrokerError("commercial device telemetry required") from e
                self.compliance.check_device(physical,self.workers[wid],valid_report,self._now())
            prospective={"physical_id":physical}
            if any(f["severity"]=="critical" for f in self._matching_faults(wid,prospective,self._open_faults())):raise BrokerError("critical hardware incident still open")
            if old:
                if old["state"]=="quarantined":raise BrokerError("quarantined worker requires operator drain")
                if old["session"]!=session and old["state"]!="offline":raise BrokerError("another live worker session")
                if old["active"]:raise BrokerError("active lease cannot be replaced")
                if old["state"]!="offline" and old["physical_id"]!=physical:raise BrokerError("live session cannot switch GPU")
            occupant=self.db.execute("SELECT * FROM peers WHERE physical_id=?",(physical,)).fetchone()
            if occupant and occupant["id"]!=wid:
                # Transfer only a known idle/offline slot, never a quarantined/active lease.
                if occupant["state"]!="offline" or occupant["active"]:raise BrokerError("physical GPU already bound or quarantined")
                self.db.execute("UPDATE peers SET physical_id=NULL WHERE id=?",(occupant["id"],))
                self.db.execute("DELETE FROM inventory WHERE worker=?",(occupant["id"],))
                self.db.execute("DELETE FROM cache_inventory WHERE worker=?",(occupant["id"],))
                self.db.execute("INSERT INTO ops_events VALUES(?,?,?,?,?,?)",(str(uuid.uuid4()),self._now(),occupant["id"],"device_released",physical,"worker:"+wid))
            self.db.execute("INSERT INTO peers VALUES(?,?,?,?,?,NULL) ON CONFLICT(id) DO UPDATE SET physical_id=excluded.physical_id,session=excluded.session,seen=excluded.seen,state='ready',active=NULL",(wid,physical,session,self._now(),"ready"))
            self._record(wid,session,report,physical);self._record_cache(wid,session,cache)
            if self.workers[wid].physical_id=="auto" and (not old or old["physical_id"]!=physical):
                self.db.execute("INSERT INTO ops_events VALUES(?,?,?,?,?,?)",(str(uuid.uuid4()),self._now(),wid,"device_bound",physical,"worker:"+wid))
            result={"state":"ready","profile":self.workers[wid].profile,"physical_id":physical}
        if layout and layout.heterogeneous:self._notify_worker(wid)
        return result
    def depart(self,wid,session):
        if wid not in self.workers or not isinstance(session,str) or not re.fullmatch(r"[a-f0-9-]{36}",session):raise BrokerError("invalid worker session")
        with self.tx():
            if self.db.execute("SELECT 1 FROM worker_departures WHERE worker=? AND session=?",(wid,session)).fetchone():
                return {"departed":True,"duplicate":True}
            peer=self.db.execute("SELECT * FROM peers WHERE id=?",(wid,)).fetchone()
            if not peer or peer["session"]!=session or peer["state"]=="quarantined" or peer["active"]:raise BrokerError("cannot depart stale, active or quarantined worker")
            now=self._now()
            self.db.execute("INSERT INTO worker_departures VALUES(?,?,?)",(wid,session,now))
            self.db.execute("UPDATE peers SET state='offline',active=NULL,session=NULL WHERE id=?",(wid,))
            self.db.execute("DELETE FROM inventory WHERE worker=?",(wid,))
            self.db.execute("DELETE FROM cache_inventory WHERE worker=?",(wid,))
            self.db.execute("INSERT INTO ops_events VALUES(?,?,?,?,?,?)",(str(uuid.uuid4()),now,wid,"worker_departed","clean application worker shutdown:"+session_digest(session),"worker:"+wid))
            return {"departed":True,"duplicate":False}
    def peer(self,wid,session):
        w=self.db.execute("SELECT * FROM peers WHERE id=?",(wid,)).fetchone()
        if not w or w["session"]!=session or w["state"] in ("offline","quarantined"):raise BrokerError("stale or quarantined session")
        return w
    def _record(self,wid,session,report,physical):
        p=self.workers[wid]
        if p.backend=="cpu":return
        err=None;data=None
        try:data=validate(report,physical)
        except (BrokerError,AttributeError,TypeError,ValueError):err="missing or invalid GPU telemetry"
        self.db.execute("INSERT INTO inventory VALUES(?,?,?,?,?) ON CONFLICT(worker) DO UPDATE SET session=excluded.session,seen=excluded.seen,report=excluded.report,error=excluded.error",(wid,session,self._now(),canon(data) if data else None,err))
    def _record_cache(self,wid,session,cache):
        if self.workers[wid].backend!="vllm":return
        try:report=validate_kv(cache)
        except BrokerError:report=None
        self.db.execute("INSERT INTO cache_inventory VALUES(?,?,?,?) ON CONFLICT(worker) DO UPDATE SET session=excluded.session,seen=excluded.seen,report=excluded.report",(wid,session,self._now(),canon(report) if report else None))
    def heartbeat(self,wid,session,report=None,cache=None):
        with self.tx():
            w=self.peer(wid,session);self.db.execute("UPDATE peers SET seen=? WHERE id=?",(self._now(),wid));self._record(wid,session,report,w["physical_id"]);self._record_cache(wid,session,cache);return {"state":w["state"]}
    def _capacity(self,wid,peer):
        p=self.workers[wid]
        m=self.db.execute("SELECT drained FROM maintenance WHERE worker=?",(wid,)).fetchone()
        inv=self.db.execute("SELECT * FROM inventory WHERE worker=?",(wid,)).fetchone()
        kv=self.db.execute("SELECT * FROM cache_inventory WHERE worker=?",(wid,)).fetchone()
        return self._capacity_snapshot(wid,peer,m,inv,self._now(),kv,self._open_faults())
    def _capacity_snapshot(self,wid,peer,m,inv,now,kv=None,incidents=()):
        p=self.workers[wid]
        report=json.loads(inv["report"]) if inv and inv["report"] else None
        age=max(0,now-inv["seen"]) if inv else None
        reason=None;cap=p.batch_bytes
        relevant=self._matching_faults(wid,peer,incidents)
        if relevant:reason="critical hardware fault" if any(f["severity"]=="critical" for f in relevant) else "hardware warning"
        elif not peer or peer["state"] not in ("ready","busy"):reason="not online"
        elif m and m["drained"]:reason="operator drain"
        elif peer["active"]:reason="active lease"
        elif p.backend!="cpu":
            if not inv or inv["session"]!=peer["session"] or age>self.timeout or not report or report["uuid"].lower()!=(peer["physical_id"] or "").lower():reason="missing/stale telemetry"
            elif report["temperature_c"]>=p.max_temperature_c:reason="temperature threshold"
            elif wid in self.slice_layouts and report["total_mib"]!=self.slice_layouts[wid].device_total_mib:reason="slice physical memory inventory mismatch"
            elif wid in self.slice_layouts and p.backend=="vllm" and set(report.get("software_slice_status",{}))!={s.id for s in self.slice_layouts[wid].slices}:reason="model slice telemetry missing or mismatched"
            elif p.backend=="cuda":
                # Conservative observed-free budget, not hard VRAM isolation; vLLM uses its separately configured KV budget.
                cap=min(cap,max(0,report["free_mib"]-p.min_free_mib)*1024*1024)
                if cap<=0:reason="VRAM headroom insufficient"
        cache=json.loads(kv["report"]) if kv and kv["report"] else None
        cache_age=max(0,now-kv["seen"]) if kv else None
        cache_fresh=bool(cache and peer and kv["session"]==peer["session"] and cache_age<=self.timeout)
        if not reason and p.backend=="vllm" and p.max_kv_utilization:
            if not cache_fresh:reason="KV telemetry unavailable"
            elif cache["used_fraction"]>=p.max_kv_utilization:reason="KV cache occupancy limit"
            elif p.kv_capacity_bytes:
                # Logical reservation against operator-profiled KV pool, not a hard
                # device-memory allocation or guaranteed real-time availability.
                cap=min(cap,max(0,math.floor(p.kv_capacity_bytes*(p.max_kv_utilization-cache["used_fraction"]))))
                if cap<=0:reason="KV headroom insufficient"
        if not reason and self.compliance.mode=="commercial":
            try:
                self.compliance.check_device(peer["physical_id"],p,report,now)
                if p.max_kv_utilization and not self.compliance.feature("kv_gate",now):raise BrokerError("KV feature review expired")
                if cache_fresh and any(cache.get(k,0)>0 for k in ("external_queries","external_hits")) and not self.compliance.feature("external_kv",now):raise BrokerError("external KV activity lacks feature review")
            except BrokerError:reason="commercial authorization blocked"
        return {"capacity_bytes":0 if reason else cap,"block_reason":reason,"telemetry":report,"telemetry_age_s":age,"drained":bool(m and m["drained"]),"kv_cache":cache if cache_fresh else None,"kv_cache_age_s":cache_age,"faults":[{"id":f["id"],"code":f["code"],"severity":f["severity"]} for f in relevant]}
    def _snapshot(self):
        peers={r["id"]:r for r in self.db.execute("SELECT * FROM peers")}
        inv={r["worker"]:r for r in self.db.execute("SELECT * FROM inventory")}
        maint={r["worker"]:r for r in self.db.execute("SELECT * FROM maintenance")}
        caches={r["worker"]:r for r in self.db.execute("SELECT * FROM cache_inventory")}
        now=self._now();incidents=self._open_faults()
        return peers,{wid:self._capacity_snapshot(wid,peers.get(wid),maint.get(wid),inv.get(wid),now,caches.get(wid),incidents) for wid in self.workers}
    def _active_rollout(self):
        # Do not infer ordering from wall-clock timestamps (clock can move
        # backwards); correlate exact begin/end receipts by deterministic ID.
        ends={r[0] for r in self.db.execute("SELECT id FROM ops_events WHERE action='rollout_end'")}
        active=[r for r in self.db.execute("SELECT id,worker,reason,ts,actor FROM ops_events WHERE action='rollout_begin'")
                if rollout_end_id(r["id"]) not in ends]
        if len(active)>1:raise BrokerError("multiple active rollout records; operator investigation required")
        if not active:return None
        row=active[0]
        return {"rollout_id":row["id"],"worker":row["worker"],"started":row["ts"],"actor":row["actor"],**json.loads(row["reason"])}
    def _rollout_target(self,wid):
        a=self._active_rollout()
        return a if a and a["worker"]==wid else None
    def _rollout_departure(self,a):
        wid=a["worker"];fingerprint=a["old_session_sha256"]
        # A clean receipt is distinct from timeout/DR session revocation.
        clean=bool(self.db.execute("SELECT 1 FROM ops_events WHERE worker=? AND action='worker_departed' AND reason=? LIMIT 1",
                    (wid,"clean application worker shutdown:"+fingerprint)).fetchone())
        revoked=any(session_digest(r[0])==fingerprint for r in self.db.execute("SELECT session FROM worker_departures WHERE worker=?",(wid,)))
        return clean,revoked
    def rollout_status(self):
        with self.tx():
            peers,caps=self._snapshot();a=self._active_rollout()
            if a:
                clean,revoked=self._rollout_departure(a)
                a={**a,"old_clean_departure":clean,"old_session_revoked":revoked}
            return {"active":a,"workers":[{"worker":wid,"state":p["state"] if p else "unregistered",
                "session_sha256":session_digest(p["session"]) if p else None,
                "physical_id":p["physical_id"] if p else None,"active_lease":bool(p and p["active"]),
                "drained":caps[wid]["drained"],"capacity_bytes":caps[wid]["capacity_bytes"],
                "block_reason":caps[wid]["block_reason"],"profile":w.profile,**({"profiles":list(self._worker_profiles(wid))} if wid in self.slice_layouts and self.slice_layouts[wid].heterogeneous else {}),"backend":w.backend,"trust_domain":w.trust_domain}
                for wid,w in self.workers.items() for p in [peers.get(wid)]]}
    def rollout_begin(self,wid,rid,expected_session,minimum_remaining,reason,actor="admin"):
        if self.compliance.mode=="commercial":raise BrokerError("rolling image changes require coordinated commercial review")
        if wid not in self.workers or not valid_rollout_identity(rid,expected_session) or type(minimum_remaining) is not int or not 1<=minimum_remaining<=127 or not isinstance(reason,str) or not 1<=len(reason.strip())<=256:
            raise BrokerError("invalid guarded rollout request")
        with self.tx():
            prior=self.db.execute("SELECT worker,action,reason FROM ops_events WHERE id=?",(rid,)).fetchone()
            if prior:
                if prior["action"]!="rollout_begin" or prior["worker"]!=wid:raise BrokerError("rollout ID conflict")
                record=json.loads(prior["reason"])
                if (record["old_session_sha256"],record["minimum_remaining"],record["reason"])!=(expected_session,minimum_remaining,reason.strip()):
                    raise BrokerError("rollout ID already has different inputs")
                ended=bool(self.db.execute("SELECT 1 FROM ops_events WHERE id=? AND action='rollout_end'",(rollout_end_id(rid),)).fetchone())
                return {"rollout_id":rid,"worker":wid,"drained":not ended,"duplicate":True}
            if self._active_rollout():raise BrokerError("another guarded rollout is in progress")
            peers,caps=self._snapshot();old=peers.get(wid);p=self.workers[wid]
            if (not old or old["state"] not in ("ready","busy") or session_digest(old["session"])!=expected_session
                or caps[wid]["drained"] or caps[wid]["faults"] or caps[wid]["block_reason"] not in (None,"active lease")):
                raise BrokerError("target worker is not the expected healthy available session")
            layout=self.slice_layouts.get(wid)
            eligible=[k for k,w in self.workers.items() if k!=wid and w.backend==p.backend and w.trust_domain==p.trust_domain
                      and set(self._worker_profiles(k))==set(self._worker_profiles(wid))
                      and (not layout and k not in self.slice_layouts or layout and k in self.slice_layouts and self.slice_layouts[k].digest==layout.digest)
                      and caps[k]["capacity_bytes"]>=p.batch_bytes
                      and (not layout or layout.backend!="vllm" or all(v["state"]!="blocked" for v in (caps[k]["telemetry"] or {}).get("software_slice_status",{}).values()))]
            if len(eligible)<minimum_remaining:raise BrokerError("insufficient same-profile same-domain healthy idle capacity")
            self._maintenance(wid,True,reason,actor)
            record={"old_session_sha256":expected_session,"physical_id":old["physical_id"],"minimum_remaining":minimum_remaining,"reason":reason.strip()}
            self.db.execute("INSERT INTO ops_events VALUES(?,?,?,?,?,?)",(rid,self._now(),wid,"rollout_begin",canon(record),actor))
            return {"rollout_id":rid,"worker":wid,"drained":True,"duplicate":False}
    def rollout_complete(self,wid,rid,new_session,old_process_stopped,accept_unknown_departure,reason,actor="admin"):
        if self.compliance.mode=="commercial":raise BrokerError("rolling image changes require coordinated commercial review")
        if wid not in self.workers or not valid_rollout_identity(rid,new_session) or old_process_stopped is not True or type(accept_unknown_departure) is not bool or not isinstance(reason,str) or not 1<=len(reason.strip())<=256:
            raise BrokerError("explicit old-process stop and new-session verification required")
        with self.tx():
            endid=rollout_end_id(rid)
            prior=self.db.execute("SELECT worker,action,reason FROM ops_events WHERE id=?",(endid,)).fetchone()
            record={"rollout_id":rid,"new_session_sha256":new_session,"accepted_unknown_departure":accept_unknown_departure,"old_process_stopped_attested":True,"reason":reason.strip()}
            if prior:
                if prior["worker"]!=wid or prior["action"]!="rollout_end" or json.loads(prior["reason"])!=record:raise BrokerError("rollout completion receipt conflict")
                return {"rollout_id":rid,"worker":wid,"drained":False,"duplicate":True}
            a=self._rollout_target(wid)
            if not a or a["rollout_id"]!=rid:raise BrokerError("no matching active rollout")
            clean,revoked=self._rollout_departure(a)
            if not revoked or (not clean and not accept_unknown_departure):raise BrokerError("old session is not cleanly departed; explicit reconciliation required")
            now=self._now();peer=self.db.execute("SELECT * FROM peers WHERE id=?",(wid,)).fetchone()
            m=self.db.execute("SELECT * FROM maintenance WHERE worker=?",(wid,)).fetchone()
            inv=self.db.execute("SELECT * FROM inventory WHERE worker=?",(wid,)).fetchone()
            kv=self.db.execute("SELECT * FROM cache_inventory WHERE worker=?",(wid,)).fetchone()
            cap=self._capacity_snapshot(wid,peer,None,inv,now,kv,self._open_faults())
            if (not m or not m["drained"] or not peer or peer["state"]!="ready" or peer["active"] or
                new_session==a["old_session_sha256"] or session_digest(peer["session"])!=new_session or
                peer["physical_id"]!=a["physical_id"] or cap["capacity_bytes"]<=0 or
                (wid in self.slice_layouts and self.slice_layouts[wid].heterogeneous and any(v["state"]=="blocked" for v in (cap["telemetry"] or {}).get("software_slice_status",{}).values()))):
                raise BrokerError("replacement is not the expected healthy idle new session on the same device")
            self._maintenance(wid,False,reason,actor,rollout_verified=True)
            self.db.execute("INSERT INTO ops_events VALUES(?,?,?,?,?,?)",(endid,now,wid,"rollout_end",canon(record),actor))
        self._notify_worker(wid)
        return {"rollout_id":rid,"worker":wid,"drained":False,"duplicate":False}
    def maintenance(self,wid,drained,reason,actor="admin"):
        if wid not in self.workers or type(drained) is not bool or not isinstance(reason,str) or not 1<=len(reason.strip())<=256:raise BrokerError("invalid maintenance request")
        with self.tx():self._maintenance(wid,drained,reason,actor)
        if not drained:self._notify_worker(wid)
        return {"worker":wid,"drained":drained}
    def _maintenance(self,wid,drained,reason,actor,rollout_verified=False):
        if not drained and not rollout_verified and self._rollout_target(wid):raise BrokerError("guarded rollout must complete before resume")
        peer=self.db.execute("SELECT * FROM peers WHERE id=?",(wid,)).fetchone()
        if not drained and peer and peer["state"]=="quarantined":raise BrokerError("quarantined lease requires separate manual remediation")
        previous=self.db.execute("SELECT drained FROM maintenance WHERE worker=?",(wid,)).fetchone()
        if bool(previous and previous["drained"])!=drained:
            self.db.execute("INSERT INTO maintenance VALUES(?,?) ON CONFLICT(worker) DO UPDATE SET drained=excluded.drained",(wid,int(drained)))
            self.db.execute("INSERT INTO ops_events VALUES(?,?,?,?,?,?)",(str(uuid.uuid4()),self._now(),wid,"drain" if drained else "resume",reason.strip(),actor))
    def node_maintenance(self,node,drained,reason,actor="admin"):
        names=[wid for wid,w in self.workers.items() if w.node==node]
        if not names or type(drained) is not bool or not isinstance(reason,str) or not 1<=len(reason.strip())<=256:raise BrokerError("invalid node maintenance")
        with self.tx():
            for wid in names:self._maintenance(wid,drained,reason,actor)
        if not drained:
            for profile in {profile for wid in names for profile in self._worker_profiles(wid)}:self._notify(profile)
        return {"node":node,"workers":len(names),"drained":drained}
    def model_audit(self,job_id,action,actor):
        if not isinstance(job_id,str) or len(job_id)!=32 or not job_id.isalnum() or action not in {f"model_{op}_{state}" for op in ("plan","install","list","verify","publish","fetch","repository_catalog","cache_catalog") for state in ("requested","succeeded","failed")}:
            raise BrokerError("invalid model audit event")
        with self.tx():
            self.db.execute("INSERT INTO ops_events VALUES(?,?,?,?,?,?)",(str(uuid.uuid4()),self._now(),job_id,action,"local model artifact management; no rollout",actor))
    def diagnostic_export_audit(self,digest,actor):
        if not isinstance(digest,str) or not re.fullmatch(r"[0-9a-f]{64}",digest):
            raise BrokerError("invalid diagnostic export digest")
        with self.tx():
            self.db.execute("INSERT INTO ops_events VALUES(?,?,?,?,?,?)",(str(uuid.uuid4()),self._now(),"cluster","diagnostic_export",digest,actor))
    def events(self):
        with self.tx():return [dict(r) for r in self.db.execute("SELECT * FROM ops_events ORDER BY ts DESC,id DESC LIMIT 100")]
    def payload(self,b):
        layout=self.slice_layouts.get(b["worker"]);jobs=[]
        for r in self.db.execute("SELECT * FROM jobs WHERE lease=? ORDER BY vfinish,created,id",(b["id"],)):
            job={"id":r["id"],"payload":json.loads(r["payload"])}
            if layout:
                part=layout.by_tenant(r["tenant"])
                if part is None or not self._slice_fit(b["worker"],r["tenant"],r["bytes"],r["units"],r["profile"]):raise BrokerError("lease slice owner/model mismatch")
                job.update(slice_id=part.id,slice_layout_sha256=layout.digest)
                if layout.heterogeneous:job["model_profile"]=part.profile
            jobs.append(job)
        return {"lease":b["id"],"jobs":jobs}
    def _route(self,wid,first,cap):
        """Bounded pull-based recommendation, preserves existing fair queue order."""
        p=self.workers[wid];now=self._now()
        deadline=first["completion_deadline"];remaining=None if deadline is None else deadline-now
        peers,capacities=self._snapshot()
        by_key={}
        for r in self.db.execute("SELECT device_key,seconds FROM perf_samples WHERE profile=? AND shape=? AND batch_size=1 AND measured>=?",(p.profile,first["shape"],now-perf.MAX_AGE)):
            by_key.setdefault(r["device_key"],[]).append(r["seconds"])
        candidates={}
        for oid,other in peers.items():
            op=self.workers[oid];c=capacities[oid]
            if other["state"]!="ready" or op.profile!=p.profile or op.trust_domain!=p.trust_domain or op.backend!=p.backend or first["bytes"]>c["capacity_bytes"] or not self._slice_fit(oid,first["tenant"],first["bytes"],first["units"]):continue
            k=perf.key(op,c["telemetry"]);e=perf.estimate(by_key.get(k,[]),op.rate_yuan_hour)
            if e:candidates[oid]=e
        best,reason=perf.choose(candidates,remaining)
        own=candidates.get(wid)
        # Unknown current card may explore; don't force a potentially cold/uncalibrated card to wait.
        if not own:return {"recommended":None,"reason":"cold_or_uncalibrated","prediction":None,"remaining":remaining,"defer":False}
        if best==wid:return {"recommended":best,"reason":reason,"prediction":own,"remaining":remaining,"defer":False}
        # Never hold a job indefinitely for another worker. Leave at least a small
        # safety margin vs the best estimated execution time; deadline is a soft target.
        slack=None if remaining is None else remaining-candidates[best]["p90_s"]
        defer=now-first["created"]<2 and (slack is None or slack>.35)
        return {"recommended":best,"reason":reason if defer else "bounded_fallback","prediction":own,"remaining":remaining,"defer":defer}
    def _kv_defer(self,wid,rows,own_capacity,has_larger_fit,may_batch_all):
        """Prefer low pressure among same model/profile and trust domain, briefly.
        Queue/occupancy, bounded demand and configured quotas; no prompt inspection.
        """
        p=self.workers[wid];now=self._now();first=rows[0]
        if not p.kv_capacity_bytes or now-first["created"]>=2 or len(rows)>16 or not may_batch_all():return False
        if first["completion_deadline"] is not None and first["completion_deadline"]-now<=2:return False
        own=own_capacity["kv_cache"]
        if not own:return False
        def pressure(cache):return (cache.get("waiting",0),cache.get("running",0),cache["used_fraction"])
        demand=sum(r["bytes"] for r in rows)
        peers,capacities=self._snapshot()
        for oid,other in peers.items():
            op=self.workers[oid];c=capacities[oid]
            if oid==wid or other["state"]!="ready" or op.backend!="vllm" or op.profile!=p.profile or op.trust_domain!=p.trust_domain or not op.kv_capacity_bytes or op.engine_revision!=p.engine_revision or first["bytes"]>c["capacity_bytes"] or not c["kv_cache"]:continue
            # Missing queue metrics cannot be treated as zero pressure.
            cache=c["kv_cache"]
            if ("waiting" in cache)!=("waiting" in own) or ("running" in cache)!=("running" in own):continue
            a,b=pressure(cache),pressure(own)
            if a[:2]<b[:2] or (a[:2]==b[:2] and a[2]+.05<b[2]):
                # Only idle if one less-pressured worker can absorb the entire
                # bounded fair candidate set in a single lease. Under sustained
                # backlog, release this worker to contribute safe capacity.
                if len(rows)<=min(op.batch_size,16) and demand<=c["capacity_bytes"] and not has_larger_fit(c["capacity_bytes"]):
                    return True
        return False
    def _recent_batch_intervals(self,wid,session,now):
        # Short observed lease interval, not model execution time. Use only
        # completed, wholly successful leases from this exact Worker session.
        samples=[]
        for b in self.db.execute("SELECT id,started FROM batches WHERE worker=? AND session=? AND state='done' AND started>=? ORDER BY started DESC,id DESC LIMIT 3",(wid,session,now-60)):
            agg=self.db.execute("SELECT COUNT(*) n,SUM(CASE WHEN status='succeeded' THEN 1 ELSE 0 END) ok,MAX(ended) ended FROM jobs WHERE lease=?",(b["id"],)).fetchone()
            ended=agg["ended"]
            if not agg["n"] or agg["ok"]!=agg["n"] or ended is None or not 0<ended-b["started"]<=60 or ended>now:return []
            samples.append((float(ended),float(ended-b["started"])))
        return samples

    def _tail_defer(self,wid,peer,capacity,tail_rows,can_batch):
        """Opt-in, bounded, measurement-based drain of a small queue tail.

        Never postpones an idle/cold Worker: the window is anchored to an
        observed successful completion in its current session, not to poll
        IDs or wall clock epochs, and cannot be renewed by heartbeat/polling.
        """
        p=self.workers[wid];now=self._now();own_cache=capacity["kv_cache"]
        if not p.tail_drain or not own_cache:return False
        own=self._recent_batch_intervals(wid,peer["session"],now)
        if len(own)<2 or not 0<=now-own[0][0]<3:return False
        own_short=min(x[1] for x in own)
        peers,capacities=self._snapshot()
        for oid,other in peers.items():
            op=self.workers[oid];c=capacities[oid];cache=c["kv_cache"]
            if oid==wid or other["state"]!="ready" or op.backend!="vllm" or op.profile!=p.profile or op.trust_domain!=p.trust_domain or op.engine_revision!=p.engine_revision or not op.kv_capacity_bytes or not cache:continue
            if cache["used_fraction"]+.05>=own_cache["used_fraction"]:continue
            if any((k in cache)!=(k in own_cache) or cache.get(k,0)>own_cache.get(k,0) for k in ("waiting","running")):continue
            prev=self._recent_batch_intervals(oid,other["session"],now)
            if len(prev)<2 or not 0<=now-prev[0][0]<2:continue
            peer_long=max(x[1] for x in prev)
            # Check every capacity-compatible candidate, including larger jobs
            # that only the peer could fit. Limit prevents hot-path scans.
            rows=tail_rows(max(capacity["capacity_bytes"],c["capacity_bytes"]))
            if not rows or len(rows)>24 or any(self.tenants[r["tenant"]].routing_mode!="fair" or now-r["created"]<2 for r in rows):continue
            groups=[];group=[];used=0;limit=min(op.batch_size,16);cap=c["capacity_bytes"]
            for r in rows:
                if r["bytes"]>cap or not can_batch([r]):break
                if group and (len(group)>=limit or used+r["bytes"]>cap or not can_batch(group+[r])):
                    groups.append(group);group=[];used=0
                group.append(r);used+=r["bytes"]
            else:
                if group:groups.append(group)
                predicted=len(groups)*peer_long
                if 1<=len(groups)<=3 and predicted+.25<own_short and all(
                    r["created"]+self.tenants[r["tenant"]].wait_seconds-now>predicted+.25
                    and (r["completion_deadline"] is None or r["completion_deadline"]-now>predicted+.25) for r in rows):
                    return True
        return False

    def performance(self):
        with self.tx():
            now=self._now();groups={}
            for r in self.db.execute("SELECT * FROM perf_samples WHERE measured>=? ORDER BY measured DESC LIMIT 10000",(now-perf.MAX_AGE,)):
                k=(r["device_key"],r["profile"],r["shape"],r["batch_size"]);groups.setdefault(k,[]).append(r["seconds"])
            return [{"device":json.loads(k[0]),"profile":k[1],"shape":k[2],"batch_size":k[3],"samples":len(v),"estimate":perf.estimate(v,0)} for k,v in groups.items()]
    def decisions(self):
        with self.tx():return [dict(r) for r in self.db.execute("SELECT * FROM route_decisions ORDER BY ts DESC,lease DESC LIMIT 100")]
    def claim(self,wid,session,poll):
        if not isinstance(poll,str) or not 1<=len(poll)<=128:raise BrokerError("poll id required")
        p=self.workers[wid]
        with self.tx():
            peer=self.peer(wid,session);self.db.execute("UPDATE peers SET seen=? WHERE id=?",(self._now(),wid))
            repeat=self.db.execute("SELECT * FROM batches WHERE worker=? AND session=? AND poll=?",(wid,session,poll)).fetchone()
            if repeat:
                if repeat["state"]!="active":raise BrokerError("poll finalized")
                return self.payload(repeat)
            if peer["active"]:raise BrokerError("one active batch per worker")
            capacity=self._capacity(wid,peer);cap=capacity["capacity_bytes"]
            if not cap:return {"lease":None,"jobs":[]}
            active={r["tenant"]:(r["n"],r["units"]) for r in self.db.execute("SELECT tenant,COUNT(*) n,COALESCE(SUM(units),0) units FROM jobs WHERE status='running' GROUP BY tenant")}
            running={k:v[0] for k,v in active.items()};running_units={k:v[1] for k,v in active.items()}
            org_running={r["organization"]:r["n"] for r in self.db.execute("SELECT organization,COUNT(*) n FROM jobs WHERE status='running' GROUP BY organization")}
            layout=self.slice_layouts.get(wid);profiles=self._worker_profiles(wid)
            eligible=[t for t,policy in self.tenants.items() if (policy.routing_mode!="cost_sla" or self.compliance.feature("cost_sla",self._now())) and any(profile in policy.profiles and self._slice_fit(wid,t,0,0,profile) for profile in profiles) and p.trust_domain==policy.trust_domain and running.get(t,0)<policy.max_running and (not policy.organization or org_running.get(policy.organization,0)<self.organizations[policy.organization].max_running)]
            if p.backend=="vllm" and wid in self.slice_layouts:
                status=(capacity["telemetry"] or {}).get("software_slice_status",{})
                eligible=[t for t in eligible if status.get(self.slice_layouts[wid].by_tenant(t).id,{}).get("state")!="blocked"]
            if not eligible:return {"lease":None,"jobs":[]}
            # Only bounded fair candidates; fetch payloads separately once jobs are selected.
            # Filter unit-ineligible jobs in SQL before LIMIT; otherwise a flooded
            # tenant could hide other tenants behind the bounded candidate window.
            marks=",".join("?" for _ in eligible)
            limits=[(t,max(0,self.tenants[t].max_running_units-running_units.get(t,0))) for t in eligible if self.tenants[t].max_running_units]
            slice_bytes=[];slice_filter=""
            if layout:
                existing_limits=dict(limits)
                limits=[(t,min(existing_limits.get(t,layout.by_tenant(t).max_units),layout.by_tenant(t).max_units)) for t in eligible]
                slice_bytes=[(t,layout.by_tenant(t).request_bytes) for t in eligible]
                slice_filter=" AND bytes<=CASE tenant "+" ".join("WHEN ? THEN ?" for _ in slice_bytes)+" ELSE 0 END"
            unit_filter=(" AND units<=CASE tenant "+" ".join("WHEN ? THEN ?" for _ in limits)+" ELSE 9223372036854775807 END") if limits else ""
            if layout and layout.heterogeneous:
                # Each owned model receives its own bounded fair window, so a
                # primary-model flood cannot hide secondary-model requests.
                # Begin with a durable per-worker rotation cursor, then take
                # one head per eligible slice before any second head. The
                # cursor is one bounded value in a reserved virtual-time
                # ledger namespace per worker; it shares the lease transaction
                # across Hub replicas and preserves the static DR metadata.
                limits_by_tenant=dict(limits)
                cursor_key="__slice_turn__:"+hashlib.sha256(wid.encode()).hexdigest()
                cursor=self.db.execute("SELECT value FROM vt WHERE profile=?",(cursor_key,)).fetchone()
                parts=list(layout.slices)
                if cursor:
                    point=(int(cursor[0])+1)%len(parts)
                    parts=parts[point:]+parts[:point]
                windows=[]
                for part in parts:
                    t=part.tenant
                    if t not in eligible:continue
                    window=self.db.execute("SELECT id,profile,tenant,shape,bytes,units,vfinish,created,completion_deadline FROM jobs WHERE profile=? AND tenant=? AND status='queued' AND bytes<=? AND units<=? ORDER BY vfinish,created,id LIMIT ?",(part.profile,t,min(cap,part.request_bytes),limits_by_tenant[t],part.max_jobs)).fetchall()
                    if window:windows.append(window)
                rows=[window[i] for i in range(max(map(len,windows),default=0)) for window in windows if i<len(window)]
            else:
                rows=self.db.execute("SELECT id,profile,tenant,shape,bytes,units,vfinish,created,completion_deadline FROM jobs WHERE profile=? AND status='queued' AND bytes<=? AND tenant IN ("+marks+")"+unit_filter+slice_filter+" ORDER BY vfinish,created,id LIMIT 512",(p.profile,cap,*eligible,*(v for pair in limits for v in pair),*(v for pair in slice_bytes for v in pair))).fetchall()
            if not rows:return {"lease":None,"jobs":[]}
            first=rows[0];economic=self.tenants[first["tenant"]].routing_mode=="cost_sla"
            # For a calibrated cost/SLA job use a precisely profiled batch of one.
            # Other jobs keep prior microbatching. No cross-tenant mix into economic single requests.
            if economic and not self.compliance.feature("cost_sla",self._now()):return {"lease":None,"jobs":[]}
            decision=self._route(wid,first,cap) if economic and p.backend in ("cuda","vllm") else None
            if decision and decision["defer"]:return {"lease":None,"jobs":[]}
            # The better peer may have a backlog of requests this worker cannot
            # fit. A narrow capacity-filtered view must not cause needless idle
            # deferral while that peer has exclusive larger work waiting.
            def has_larger_fit(peer_cap):
                if peer_cap<=cap:return False
                return self.db.execute("SELECT 1 FROM jobs WHERE profile=? AND status='queued' AND bytes>? AND bytes<=? AND tenant IN ("+marks+")"+unit_filter+" LIMIT 1",(p.profile,cap,peer_cap,*eligible,*(v for pair in limits for v in pair))).fetchone() is not None
            def can_batch(candidates):
                counts={};units={};orgs={}
                for row in candidates:
                    tenant=row["tenant"];policy=self.tenants[tenant]
                    if policy.routing_mode=="cost_sla":return False
                    counts[tenant]=counts.get(tenant,0)+1;units[tenant]=units.get(tenant,0)+row["units"]
                    if running.get(tenant,0)+counts[tenant]>policy.max_running or (policy.max_running_units and running_units.get(tenant,0)+units[tenant]>policy.max_running_units):return False
                    org=policy.organization
                    if org:
                        orgs[org]=orgs.get(org,0)+1
                        if org_running.get(org,0)+orgs[org]>self.organizations[org].max_running:return False
                return True
            def tail_rows(peer_cap):
                return self.db.execute("SELECT id,tenant,shape,bytes,units,vfinish,created,completion_deadline FROM jobs WHERE profile=? AND status='queued' AND bytes<=? AND tenant IN ("+marks+")"+unit_filter+" ORDER BY vfinish,created,id LIMIT 25",(p.profile,peer_cap,*eligible,*(v for pair in limits for v in pair))).fetchall()
            if not economic and len(rows)<=24 and self._tail_defer(wid,peer,capacity,tail_rows,can_batch):return {"lease":None,"jobs":[]}
            if not economic and self._kv_defer(wid,rows,capacity,has_larger_fit,lambda:can_batch(rows)):return {"lease":None,"jobs":[]}
            if not economic and p.backend=="cuda" and not layout and self.compliance.feature("best_fit",self._now()):
                # Protect larger GPU capacity by preferring a ready smaller suitable GPU
                # only among same profile/backend, with fresh telemetry and a live session.
                # Avoid permanent wait: reserve for up to 2 s after submit.
                first=rows[0]
                if self._now()-first["created"]<2:
                    peers,capacities=self._snapshot()
                    for oid,other in peers.items():
                        if other["state"]!="ready" or oid==wid or self.workers[oid].profile!=p.profile or self.workers[oid].trust_domain!=p.trust_domain or self.workers[oid].backend!="cuda" or not self._slice_fit(oid,first["tenant"],first["bytes"],first["units"]):continue
                        oc=capacities[oid]["capacity_bytes"]
                        if first["bytes"]<=oc<cap:return {"lease":None,"jobs":[]}
            if not rows:return {"lease":None,"jobs":[]}
            chosen=[];used=0;shape=rows[0]["shape"];mixed=bool((p.kv_capacity_bytes or layout) and not economic);slice_usage={}
            for r in rows:
                if (not economic and self.tenants[r["tenant"]].routing_mode=="cost_sla") or (not mixed and r["shape"]!=shape) or used+r["bytes"]>cap or running.get(r["tenant"],0)>=self.tenants[r["tenant"]].max_running:continue
                limit=self.tenants[r["tenant"]].max_running_units
                if limit and running_units.get(r["tenant"],0)+r["units"]>limit:continue
                org=self.tenants[r["tenant"]].organization
                if org and org_running.get(org,0)>=self.organizations[org].max_running:continue
                if layout:
                    part=layout.by_tenant(r["tenant"]);previous=slice_usage.get(part.id,(0,0,0,None))
                    reserved=(previous[0]+r["bytes"],previous[1]+r["units"],previous[2]+1,r["shape"])
                    if reserved[0]>part.request_bytes or reserved[1]>part.max_units or reserved[2]>part.max_jobs or (p.backend!="vllm" and previous[3] is not None and previous[3]!=r["shape"]):continue
                    slice_usage[part.id]=reserved
                chosen.append(r);used+=r["bytes"];running[r["tenant"]]=running.get(r["tenant"],0)+1;running_units[r["tenant"]]=running_units.get(r["tenant"],0)+r["units"]
                if org:org_running[org]=org_running.get(org,0)+1
                if len(chosen)>=(1 if economic else min(p.batch_size,16) if mixed else p.batch_size):break
            if not chosen:return {"lease":None,"jobs":[]}
            if layout and layout.heterogeneous:
                served=list(dict.fromkeys(layout.by_tenant(j["tenant"]).id for j in chosen))
                point=next(i for i,part in enumerate(layout.slices) if part.id==served[-1])
                self.db.execute("INSERT INTO vt VALUES(?,?) ON CONFLICT(profile) DO UPDATE SET value=excluded.value",(cursor_key,point))
            lease=str(uuid.uuid4());now=self._now()
            self.db.execute("INSERT INTO batches VALUES(?,?,?,?,?,?,?,NULL)",(lease,wid,session,poll,"active",now,now+self.max_run))
            context=perf.key(p,capacity["telemetry"])
            if context and not (layout and layout.heterogeneous) and all(j["profile"]==p.profile and j["shape"]==shape for j in chosen):self.db.execute("INSERT INTO batch_perf_context VALUES(?,?,?,?,?)",(lease,context,p.profile,shape,len(chosen)))
            if economic:
                d=decision or {"recommended":None,"reason":"profile_not_supported","prediction":None,"remaining":None}
                pred=d["prediction"] or {}
                self.db.execute("INSERT INTO route_decisions VALUES(?,?,?,?,?,?,?,?,?,?)",(lease,now,first["tenant"],p.profile,wid,d["recommended"],d["reason"],pred.get("p90_s"),pred.get("cost_yuan"),d["remaining"]))
            for j in chosen:self.db.execute("UPDATE jobs SET status='running',worker=?,lease=?,started=?,attempts=attempts+1 WHERE id=?",(wid,lease,now,j["id"]))
            for profile in {j["profile"] for j in chosen}:
                self.db.execute("INSERT INTO vt VALUES(?,?) ON CONFLICT(profile) DO UPDATE SET value=MAX(vt.value,excluded.value)",(profile,max(j["vfinish"] for j in chosen if j["profile"]==profile)))
            self.db.execute("UPDATE peers SET state='busy',active=? WHERE id=?",(lease,wid))
            return self.payload(self.db.execute("SELECT * FROM batches WHERE id=?",(lease,)).fetchone())
    def append_event(self,wid,session,lease,job,seq,text):
        if wid not in self.workers or self.workers[wid].backend!="vllm" or type(seq) is not int or not 1<=seq<=2048 or not isinstance(text,str) or not 1<=len(text.encode("utf-8"))<=8192:raise BrokerError("invalid stream event")
        with self.tx():
            b=self.db.execute("SELECT * FROM batches WHERE id=?",(lease,)).fetchone()
            if not b or b["session"]!=session or b["worker"]!=wid or b["state"]!="active":raise BrokerError("fenced stream lease")
            self.peer(wid,session)
            j=self.db.execute("SELECT status,payload,lease FROM jobs WHERE id=?",(job,)).fetchone()
            if not j or j["lease"]!=lease or j["status"]!="running" or not json.loads(j["payload"]).get("stream"):raise BrokerError("stream job not assigned")
            old=self.db.execute("SELECT content,lease FROM job_events WHERE job=? AND seq=?",(job,seq)).fetchone()
            if old:
                if old["content"]!=text or old["lease"]!=lease:raise BrokerError("conflicting stream event")
                return {"accepted":True,"duplicate":True}
            last,size=self.db.execute("SELECT COALESCE(MAX(seq),0),COALESCE(SUM(bytes),0) FROM job_events WHERE job=?",(job,)).fetchone()
            n=len(text.encode("utf-8"))
            if seq!=last+1 or size+n>256*1024:raise BrokerError("out of sequence or stream too large")
            self.db.execute("INSERT INTO job_events VALUES(?,?,?,?,?)",(job,lease,seq,text,n))
            return {"accepted":True,"duplicate":False}
    def stream_events(self,t,job,after=0):
        if type(after) is not int or not 0<=after<=2048:raise BrokerError("invalid event offset")
        with self.tx():
            j=self.db.execute("SELECT status,completion_deadline,ended,result_expires FROM jobs WHERE id=? AND tenant=?",(job,t)).fetchone()
            if not j:return None
            events=[dict(x) for x in self.db.execute("SELECT seq,content FROM job_events WHERE job=? AND seq>? ORDER BY seq LIMIT 65",(job,after))]
            return {"status":j["status"],"events":events[:64],"more":len(events)>64,"expired":j["result_expires"] is not None and j["result_expires"]<=self._now()}
    def _record_llm(self,j,wid,result,elapsed,now):
        if self.workers[wid].backend!="vllm" or not isinstance(result,dict):return
        usage=result.get("usage");timing=result.get("timing")
        if not isinstance(usage,dict) or not isinstance(timing,dict):return
        inp,out=usage.get("prompt_tokens"),usage.get("completion_tokens")
        if type(inp) is not int or not 1<=inp<=16384 or type(out) is not int or not 0<=out<=json.loads(j["payload"]).get("max_tokens",0):return
        wall,ttft=timing.get("wall_s"),timing.get("ttft_s")
        if type(wall) not in (float,int) or not math.isfinite(wall) or wall<=0:return
        wall=min(wall,elapsed)
        if wall<=0:return
        if type(ttft) not in (float,int) or not math.isfinite(ttft) or not 0<=ttft<=wall:ttft=None
        self.db.execute("INSERT INTO llm_stats VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(job) DO NOTHING",(j["id"],j["tenant"],j["profile"],wid,inp,out,wall,ttft,now))
    def llm_metrics(self):
        with self.tx():
            rows=self.db.execute("SELECT * FROM llm_stats WHERE measured>=? ORDER BY measured DESC LIMIT 10000",(self._now()-7*86400,)).fetchall()
            groups={}
            for r in rows:groups.setdefault((r["profile"],r["worker"]),[]).append(r)
            out=[]
            for (profile,worker),rs in groups.items():
                first=sorted(r["ttft"] for r in rs if r["ttft"] is not None);wall=sum(r["wall"] for r in rs);tokens=sum(r["completion_tokens"] for r in rs)
                out.append({"profile":profile,"worker":worker,"requests":len(rs),"prompt_tokens":sum(r["prompt_tokens"] for r in rs),"completion_tokens":tokens,"per_request_aggregate_tokens_per_s":tokens/wall if wall else None,"ttft_p90_s":first[math.ceil(.9*len(first))-1] if first else None,"ttft_samples":len(first)})
            return out
    def finish(self,wid,session,lease,outcomes,elapsed):
        if type(elapsed) not in (int,float) or not math.isfinite(elapsed) or elapsed<0 or not isinstance(outcomes,list):raise BrokerError("invalid execution receipt")
        payload=canon(outcomes)
        if len(payload)>8*1024*1024:raise BrokerError("result too large")
        digest=hashlib.sha256((str(elapsed)+":"+payload).encode()).hexdigest()
        staged={}
        if self.blob_store:
            # Short authenticated preflight. Object I/O is outside DB/advisory lock.
            with self.tx():
                pre=self.db.execute("SELECT * FROM batches WHERE id=?",(lease,)).fetchone()
                if not pre or pre["worker"]!=wid or pre["session"]!=session:raise BrokerError("lease identity mismatch")
                if pre["state"]=="done":
                    if pre["digest"]!=digest:raise BrokerError("conflicting completion")
                    return {"accepted":True,"duplicate":True}
                self.peer(wid,session)
                if pre["state"]!="active":raise BrokerError("stale fenced lease")
                ids={r["id"] for r in self.db.execute("SELECT id FROM jobs WHERE lease=?",(lease,))}
                if any(not isinstance(o,dict) or not isinstance(o.get("id"),str) or o.get("status") not in ("succeeded","failed") for o in outcomes) or len(outcomes)!=len(ids) or {o["id"] for o in outcomes}!=ids:raise BrokerError("results must match assignment")
            for o in outcomes:
                if o["status"]=="succeeded":staged[o["id"]]=self.blob_store.put(o["id"],canon(o.get("result")).encode())
        with self.tx():
            b=self.db.execute("SELECT * FROM batches WHERE id=?",(lease,)).fetchone()
            if not b or b["worker"]!=wid or b["session"]!=session:raise BrokerError("lease identity mismatch")
            if b["state"]=="done":
                if b["digest"]!=digest:raise BrokerError("conflicting completion")
                return {"accepted":True,"duplicate":True}
            self.peer(wid,session)
            if b["state"]!="active":raise BrokerError("stale fenced lease")
            rows=self.db.execute("SELECT * FROM jobs WHERE lease=?",(lease,)).fetchall()
            if any(not isinstance(o,dict) or not isinstance(o.get("id"),str) or o.get("status") not in ("succeeded","failed") for o in outcomes):raise BrokerError("invalid outcomes")
            keyed={o["id"]:o for o in outcomes}
            if len(keyed)!=len(outcomes) or set(keyed)!={r["id"] for r in rows}:raise BrokerError("results must match assignment")
            now=self._now();elapsed=min(float(elapsed),max(0,now-b["started"]))
            units=sum(j["units"] for j in rows);rate=self.workers[wid].rate_yuan_hour
            for j in rows:
                o=keyed[j["id"]];status=o["status"];sec=elapsed*j["units"]/units;result=canon(o.get("result")) if status=="succeeded" and not self.blob_store else None
                if status=="succeeded":self._record_llm(j,wid,o.get("result"),elapsed,now)
                else:self.db.execute("DELETE FROM job_events WHERE job=?",(j["id"],))
                self.db.execute("UPDATE jobs SET status=?,ended=?,result=?,error=?,payload='',seconds=?,cost=?,result_expires=?,cost_known=?,result_ref=? WHERE id=?",(status,now,result,None if status=="succeeded" else "worker execution failed",sec,sec*rate/3600,now+self.tenants[j["tenant"]].result_retention_seconds if status=="succeeded" else None,int(rate>0 or self.workers[wid].backend=="cpu"),canon(staged[j["id"]]) if j["id"] in staged else None,j["id"]))
            context=self.db.execute("SELECT * FROM batch_perf_context WHERE lease=?",(lease,)).fetchone()
            if context and elapsed>0 and all(o["status"]=="succeeded" for o in outcomes) and (self.workers[wid].backend!="vllm" or all(self.db.execute("SELECT 1 FROM llm_stats WHERE job=?",(o["id"],)).fetchone() for o in outcomes)):
                self.db.execute("INSERT INTO perf_samples VALUES(?,?,?,?,?,?,?) ON CONFLICT(lease) DO NOTHING",(lease,context["device_key"],context["profile"],context["shape"],context["batch_size"],now,elapsed))
                args=(context["device_key"],context["profile"],context["shape"],context["batch_size"])
                self.db.execute("DELETE FROM perf_samples WHERE device_key=? AND profile=? AND shape=? AND batch_size=? AND lease NOT IN (SELECT lease FROM perf_samples WHERE device_key=? AND profile=? AND shape=? AND batch_size=? ORDER BY measured DESC,lease DESC LIMIT 32)",(*args,*args))
            self.db.execute("DELETE FROM batch_perf_context WHERE lease=?",(lease,))
            self.db.execute("UPDATE batches SET state='done',digest=? WHERE id=?",(digest,lease))
            self.db.execute("UPDATE peers SET state='ready',active=NULL,seen=? WHERE id=?",(now,wid))
        self._notify_worker(wid)
        return {"accepted":True,"duplicate":False}
    def get(self,t,jid):
        with self.tx():
            r=self.db.execute("SELECT id,profile,status,created,started,ended,units,bytes,result,error,seconds,cost,cost_known,attempts,lost_attempts,completion_deadline,result_ref FROM jobs WHERE id=? AND tenant=?",(jid,t)).fetchone()
            if not r:return None
            x=dict(r);ref=x.pop("result_ref")
        x["completion_target_met"]=None if x["completion_deadline"] is None or x["ended"] is None else x["status"]=="succeeded" and x["ended"]<=x["completion_deadline"]
        x["result_expired"]=x["status"]=="succeeded" and x["result"] is None and ref is None
        if ref:
            if not self.blob_store:raise StorageUnavailable("external result store not configured")
            x["result"]=json.loads(self.blob_store.get(json.loads(ref)))
        else:x["result"]=json.loads(x["result"]) if x["result"] is not None else None
        return x
    def cancel(self,t,jid):
        with self.tx():
            r=self.db.execute("SELECT status FROM jobs WHERE id=? AND tenant=?",(jid,t)).fetchone()
            if not r:return False
            if r["status"]=="cancelled":return True
            if r["status"]!="queued":raise BrokerError("only queued jobs can cancel")
            self.db.execute("UPDATE jobs SET status='cancelled',ended=?,payload='' WHERE id=?",(self._now(),jid));return True
    def _usage(self,t):
        day=int(self._now()//86400)
        rows=self.db.execute("SELECT status,COUNT(*) n,COALESCE(SUM(units),0) units,COALESCE(SUM(seconds),0) seconds,COALESCE(SUM(cost),0) cost_yuan,COALESCE(SUM(lost_attempts),0) unknown_attempts FROM jobs WHERE tenant=? AND day=? GROUP BY status",(t,day)).fetchall()
        w=[r[0] for r in self.db.execute("SELECT started-created FROM jobs WHERE tenant=? AND day=? AND started IS NOT NULL ORDER BY started-created",(t,day))]
        total,met=self.db.execute("SELECT COUNT(*),COALESCE(SUM(CASE WHEN status='succeeded' AND ended<=completion_deadline THEN 1 ELSE 0 END),0) FROM jobs WHERE tenant=? AND day=? AND completion_deadline IS NOT NULL AND ended IS NOT NULL AND status!='cancelled'",(t,day)).fetchone()
        unpriced=self.db.execute("SELECT COUNT(*) FROM jobs WHERE tenant=? AND day=? AND status IN ('succeeded','failed') AND cost_known=0",(t,day)).fetchone()[0]
        token_row=self.db.execute("SELECT COUNT(*),COALESCE(SUM(prompt_tokens),0),COALESCE(SUM(completion_tokens),0) FROM llm_stats WHERE tenant=? AND measured>=?",(t,day*86400)).fetchone()
        # PostgreSQL SUM(BIGINT) returns Decimal, while SQLite returns int.
        # These unit/token/attempt aggregates are mathematically integral: preserve
        # exact integer precision in the JSON contract, never cast them to float.
        today=[]
        for row in rows:
            r=dict(row)
            for key in ("n","units","unknown_attempts"):r[key]=int(r[key])
            today.append(r)
        return {"tenant":t,"llm_usage":{"requests":int(token_row[0]),"prompt_tokens":int(token_row[1]),"completion_tokens":int(token_row[2])},"unpriced_completed":int(unpriced),"today":today,"p95_queue_seconds":w[math.ceil(.95*len(w))-1] if w else None,"quota":self.tenants[t].__dict__,"completion_targets":{"terminal":int(total),"met":int(met)},"metering":"attributed worker wall time; normalized units, not physical SM time; unpriced jobs excluded from known cost"}
    def usage(self,t):
        with self.tx():return self._usage(t)
    def _queues(self):
        now=self._now()
        rows=self.db.execute("SELECT profile,COUNT(*) n,MIN(created) oldest FROM jobs WHERE status='queued' GROUP BY profile").fetchall()
        return [{"profile":r["profile"],"queued":r["n"],"oldest_wait_s":max(0,now-r["oldest"])} for r in rows]
    def record_monitor(self):
        with self.tx():
            now=self._now();bucket=int(now//60)
            if self.db.execute("SELECT 1 FROM monitor_samples WHERE node='__cluster__' AND bucket=?",(bucket,)).fetchone():return False
            peer,cap=self._snapshot();groups={"__cluster__":list(self.workers)}
            for w,p in self.workers.items():groups.setdefault(p.node,[]).append(w)
            queued=self.db.execute("SELECT COUNT(*) FROM jobs WHERE status='queued'").fetchone()[0]
            running=self.db.execute("SELECT COUNT(*) FROM jobs WHERE status='running'").fetchone()[0]
            for node,names in groups.items():
                states=[peer[w]["state"] if w in peer else "unregistered" for w in names]
                tele=[cap[w]["telemetry"] for w,state in zip(names,states) if state in ("ready","busy") and cap[w]["telemetry"] and cap[w]["telemetry_age_s"]<=self.timeout]
                values=(node,bucket,now,len(names),sum(v in ("ready","busy") for v in states),sum(cap[w]["capacity_bytes"]>0 for w in names),states.count("quarantined"),sum(cap[w]["drained"] for w in names),len(tele),sum(v["total_mib"] for v in tele) if tele else None,sum(v["free_mib"] for v in tele) if tele else None,sum(v["util_pct"] for v in tele)/len(tele) if tele else None,max(v["temperature_c"] for v in tele) if tele else None,queued if node=="__cluster__" else None,running if node=="__cluster__" else states.count("busy"))
                self.db.execute("INSERT INTO monitor_samples VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(node,bucket) DO NOTHING",values)
            self.db.execute("DELETE FROM monitor_samples WHERE bucket<?",(bucket-7*1440,))
            return True
    def monitor_history(self,node,hours):
        if node!="__cluster__" and node not in {w.node for w in self.workers.values()}:raise BrokerError("unknown monitor node")
        if type(hours) is not int or hours not in (1,6,24,168):raise BrokerError("invalid time range")
        with self.tx():
            rows=self.db.execute("SELECT * FROM monitor_samples WHERE node=? AND bucket>=? ORDER BY bucket",(node,int(self._now()//60)-60*hours)).fetchall()
            return [dict(r) for r in rows]
    def _org_summary(self):
        out=[]
        for name,o in self.organizations.items():
            active=self.db.execute("SELECT COUNT(*),COALESCE(SUM(CASE WHEN status='running' THEN 1 ELSE 0 END),0),COALESCE(SUM(bytes),0) FROM jobs WHERE organization=? AND status IN ('queued','running')",(name,)).fetchone()
            out.append({"organization":name,"active":int(active[0]),"running":int(active[1]),"bytes":int(active[2]),"quota":asdict(o)})
        return out
    def _storage_summary(self):
        inline,external=self.db.execute("SELECT COALESCE(SUM(CASE WHEN result IS NOT NULL THEN 1 ELSE 0 END),0),COALESCE(SUM(CASE WHEN result_ref IS NOT NULL THEN 1 ELSE 0 END),0) FROM jobs WHERE status='succeeded'").fetchone()
        return {"backend":self.blob_store.identity.split(":",1)[0] if self.blob_store else "inline","inline_results":int(inline),"external_refs":int(external),"backup_auto_verified":False}
    def worker_completions(self):
        # Operational-only counts for acceptance tests on an isolated ledger; not
        # physical GPU utilization and not exposed to tenant tokens.
        with self.tx():
            day=int(self._now()//86400)
            rows=self.db.execute("SELECT worker,COUNT(*) n FROM jobs WHERE day=? AND status='succeeded' AND worker IS NOT NULL GROUP BY worker",(day,)).fetchall()
            return {"day":day,"completed":{r["worker"]:r["n"] for r in rows}}
    def summary(self):
        with self.tx():
            peer_rows,capacities=self._snapshot()
            peers={k:dict(r) for k,r in peer_rows.items()}
            return {"workers":[{"id":k,"node":w.node,"physical_id":peers.get(k,{}).get("physical_id") or ("unassigned" if w.physical_id=="auto" else w.physical_id),"backend":w.backend,"profile":w.profile,**({"profiles":list(self._worker_profiles(k))} if k in self.slice_layouts and self.slice_layouts[k].heterogeneous else {}),"trust_domain":w.trust_domain,"rack":w.rack,"power_domain":w.power_domain,"state":peers.get(k,{}).get("state","unregistered"),"seen":peers.get(k,{}).get("seen"),"rate_yuan_hour":w.rate_yuan_hour,**({"software_slice_layout":self.slice_layouts[k].raw(),"software_slice_layout_sha256":self.slice_layouts[k].digest,"hardware_slice":False} if k in self.slice_layouts else {}),**capacities[k]} for k,w in self.workers.items()],"tenants":[self._usage(t) for t in self.tenants],"queues":self._queues(),"organizations":self._org_summary(),"storage":self._storage_summary(),"compliance":self.compliance.status(self._now()),"control_plane":{"local_claim_checks":self.local_claim_checks,"local_empty_checks":self.local_empty_checks,"per_gateway":True,"cross_replica_poll_s":1.5,"database":self.db.stats() if getattr(self.db,"is_postgres",False) else {"mode":"sqlite"}},"hardware_isolation":False}
    def metrics(self):
        # Shared ledger gauges are not additive across Hubs. Snapshot is fenced
        # in the same transaction as scheduling; no job or tenant identifiers.
        with self.tx():
            now=self._now()
            rows={r["status"]:r for r in self.db.execute(
                "SELECT status,COUNT(*) n,MIN(created) oldest FROM jobs WHERE status IN ('queued','running') GROUP BY status")}
            peers,capacity=self._snapshot()
            peers={key:dict(value) for key,value in peers.items()}
            faults={r["severity"]:r["n"] for r in self.db.execute(
                "SELECT severity,COUNT(*) n FROM hardware_faults WHERE status='open' GROUP BY severity")}
            # Bounded recent window. This is a gauge, not a monotonic counter.
            recent={r["status"]:r["n"] for r in self.db.execute(
                "SELECT status,COUNT(*) n FROM jobs WHERE status IN ('lost','failed','expired') AND ended>=? GROUP BY status",(now-900,))}
            overdue=self.db.execute("SELECT COUNT(*) FROM jobs WHERE status IN ('queued','running') AND completion_deadline IS NOT NULL AND completion_deadline>0 AND completion_deadline<=?",(now,)).fetchone()[0]
            queued=rows.get("queued")
            with self.signal:checks,empty=self.local_claim_checks,self.local_empty_checks
            gauges={
                "queued_jobs":queued["n"] if queued else 0,
                "running_jobs":rows["running"]["n"] if "running" in rows else 0,
                "oldest_queued_seconds":max(0,now-queued["oldest"]) if queued else 0,
                "configured_workers":len(self.workers),
                "online_workers":sum(peers.get(w,{}).get("state") in ("ready","busy") for w in self.workers),
                "available_workers":sum(c["capacity_bytes"]>0 for c in capacity.values()),
                "quarantined_workers":sum(peers.get(w,{}).get("state")=="quarantined" for w in self.workers),
                "drained_workers":sum(c["drained"] for c in capacity.values()),
                "critical_faults":faults.get("critical",0),
                "warning_faults":faults.get("warning",0),
                "lost_jobs_last_15m":recent.get("lost",0),
                "failed_jobs_last_15m":recent.get("failed",0),
                "expired_jobs_last_15m":recent.get("expired",0),
                "overdue_active_jobs":overdue,
            }
            counters={"claim_checks":checks,"empty_claim_checks":empty}
            if getattr(self.db,"is_postgres",False):
                db=self.db.stats()
                for name in ("connect_attempts","new_connections","reused_connections","discarded_connections","transactions","begin_failures","ambiguous_commits"):
                    counters["pg_"+name]=db[name]
            lines=[]
            for name,value in gauges.items():
                metric="gpu_fabric_"+name
                lines.extend([f"# TYPE {metric} gauge",f"{metric} {value}"])
            for name,value in counters.items():
                metric="gpu_fabric_"+name+"_total"
                lines.extend([f"# TYPE {metric} counter",f"{metric} {value}"])
            return "\n".join(lines)+"\n"
    def close(self):
        with self.lock:
            self.db.close()
            if self.file:fcntl.flock(self.file.fileno(),fcntl.LOCK_UN);self.file.close()
